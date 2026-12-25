//! Sharding over SQLite databases: routing by the model's key, one-shard
//! transactions, lookup tables, and walking every shard.

#![cfg(feature = "sqlite")]

use std::collections::HashMap;

use stormbreaker::driver::sqlite::SqliteDb;
use stormbreaker::migrate::{self, AutoOptions};
use stormbreaker::prelude::*;
use stormbreaker::shard::{Bound, Jump, Key, Set, ShardKeyed, Table};
use stormbreaker::{sql, Error};

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "orders")]
struct Order {
    #[storm(primary_key)]
    id: i64,
    #[storm(shard_key)]
    tenant: String,
    total: i64,
}

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "plans")]
struct Plan {
    #[storm(primary_key)]
    id: i64,
    name: String,
}

fn shards(n: usize) -> Vec<SqliteDb> {
    (0..n)
        .map(|_| {
            let db = SqliteDb::memory().unwrap();
            migrate::auto(&db, &[Order::TABLE, Plan::TABLE], AutoOptions::default()).unwrap();
            db
        })
        .collect()
}

fn order(id: i64, tenant: &str, total: i64) -> Order {
    Order {
        id,
        tenant: tenant.into(),
        total,
    }
}

#[test]
fn rows_land_on_their_key_shard_and_reads_follow() {
    let set = Set::new(Jump(4), shards(4)).unwrap();
    assert_eq!(Order::SHARD_COLUMN, "tenant");
    let tenants = ["acme", "globex", "initech", "umbrella", "hooli", "stark"];
    let mut id = 0;
    for t in tenants {
        for total in [10, 20] {
            id += 1;
            let mut o = order(id, t, total);
            o.insert(&set.for_row(&o).unwrap()).unwrap();
        }
    }
    // Each tenant's rows are on its shard, and only there.
    for t in tenants {
        let home = set.locate(&Key::from(t)).unwrap();
        set.each(|sid, db| {
            let n = Order::query().filter(Order::TENANT.eq(t)).count(&db)?;
            assert_eq!(n, if sid == home { 2 } else { 0 }, "{t} on shard {sid}");
            Ok(())
        })
        .unwrap();
        let db = set.for_key(&Key::from(t)).unwrap();
        assert_eq!(db.shard(), home);
        let sum: i64 = Order::query()
            .filter(Order::TENANT.eq(t))
            .pluck(&db, Order::TOTAL)
            .unwrap()
            .iter()
            .sum();
        assert_eq!(sum, 30);
    }
    // Summing per-shard counts is sound.
    let mut total = 0;
    set.each(|_, db| {
        total += Order::query().count(&db)?;
        Ok(())
    })
    .unwrap();
    assert_eq!(total, 12);

    // CRUD by key routes too.
    let db = set.for_key(&Key::from("acme")).unwrap();
    let mut first = Order::find(&db, 1i64).unwrap().unwrap();
    first.total = 99;
    assert_eq!(first.update(&db).unwrap(), 1);
    assert_eq!(Order::get(&db, 1i64).unwrap().total, 99);

    // Raw SQL takes the bound executor, and a sharded model's rows need one.
    let rows: Vec<Order> = sql!("SELECT id, tenant, total FROM orders ORDER BY id")
        .models(&db)
        .unwrap();
    assert!(!rows.is_empty());
    for o in &rows {
        assert_eq!(set.locate(&Key::from(o.tenant.as_str())).unwrap(), db.shard());
    }

    // An unsharded model runs on a plain executor and on a bound one.
    let plain = set.for_id(0).unwrap().inner();
    Plan {
        id: 1,
        name: "pro".into(),
    }
    .insert(plain)
    .unwrap();
    assert_eq!(Plan::query().count(&set.for_id(0).unwrap()).unwrap(), 1);
}

#[test]
fn a_transaction_is_one_shard() {
    let set = Set::new(Jump(2), shards(2)).unwrap();
    let key = Key::from("acme");
    set.transaction(&key, |tx| {
        assert_eq!(tx.shard(), set.locate(&key).unwrap());
        order(1, "acme", 5).insert(tx)?;
        Ok(())
    })
    .unwrap();
    let r: stormbreaker::Result<()> = set.transaction(&key, |tx| {
        order(2, "acme", 5).insert(tx)?;
        Err(Error::NotFound)
    });
    assert!(r.is_err());
    let db = set.for_key(&key).unwrap();
    assert_eq!(Order::query().count(&db).unwrap(), 1);
}

#[test]
fn a_lookup_table_places_tenants_by_name() {
    let loc = Table::new(
        2,
        HashMap::from([(Key::from("big"), 1), (Key::from("small"), 0), (Key::from("tiny"), 0)]),
    )
    .unwrap();
    let set = Set::new(loc, shards(2)).unwrap();
    assert_eq!(set.for_key(&Key::from("big")).unwrap().shard(), 1);
    assert_eq!(set.for_row(&order(1, "tiny", 1)).unwrap().shard(), 0);
    // A typo is an error, not an empty result on some shard.
    assert!(matches!(set.for_key(&Key::from("bgi")), Err(Error::NoShard(_))));
    assert!(matches!(Set::new(Jump(3), shards(2)), Err(Error::NoShard(_))));
}

#[test]
fn pin_asserts_a_shard_by_hand() {
    let db = SqliteDb::memory().unwrap();
    migrate::auto(&db, &[Order::TABLE], AutoOptions::default()).unwrap();
    let one = Bound::pin(0, &db);
    order(1, "acme", 1).insert(&one).unwrap();
    assert_eq!(Order::query().count(&one).unwrap(), 1);
}
