//! Phase 3c on SQLite.

#![cfg(feature = "sqlite")]

#[path = "phase3c_common.rs"]
mod common;

use common::*;
use stormbreaker::driver::sqlite::SqliteDb;
use stormbreaker::prelude::*;
use stormbreaker::Aggregate;

#[test]
fn phase3c_behaviour() {
    let db = SqliteDb::memory().unwrap();
    shared(&db);
}

#[test]
fn grouped_and_union_sql() {
    let (sql, args) = Item::query()
        .filter(Item::PRICE.gt(1))
        .group_by(Item::KIND)
        .having(Aggregate::count().ge(2))
        .limit(3)
        .to_sql::<Postgres>()
        .unwrap();
    assert_eq!(
        sql,
        "SELECT \"kind\", COUNT(*) FROM \"items\" WHERE (\"price\" > $1 AND \"deleted_at\" IS NULL) \
         GROUP BY \"kind\" HAVING COUNT(*) >= $2 ORDER BY \"kind\" LIMIT $3"
    );
    assert_eq!(args.len(), 3);
    let (sql, args) = Item::query()
        .filter(Item::PRICE.gt(1))
        .limit(2)
        .union_all(Item::query().filter(Item::PRICE.lt(9)))
        .limit(4)
        .to_sql::<Postgres>()
        .unwrap();
    assert!(sql.starts_with("SELECT * FROM (SELECT "), "{sql}");
    assert!(
        sql.contains("LIMIT $2) AS \"u0\" UNION ALL SELECT * FROM (SELECT "),
        "{sql}"
    );
    assert!(sql.contains("\"price\" < $3"), "{sql}");
    assert!(sql.ends_with(") AS \"u1\" LIMIT $4"), "{sql}");
    assert_eq!(args.len(), 4);
}
