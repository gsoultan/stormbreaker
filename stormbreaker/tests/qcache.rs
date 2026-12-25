//! The query cache, ported from storm's qcache tests: on SQLite with an
//! in-memory store, and on Redis when STORMBREAKER_REDIS_URL is set.

#![cfg(feature = "sqlite")]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use stormbreaker::driver::sqlite::SqliteDb;
use stormbreaker::hooks::{Hooked, Outcome, Statement, StatementHooks};
use stormbreaker::migrate::{self, AutoOptions};
use stormbreaker::prelude::*;
use stormbreaker::qcache::{Cache, CacheError, MemoryStore, Options, Stats, Store, StoreError};

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "products")]
struct Product {
    #[storm(primary_key, auto_increment)]
    id: i64,
    tenant: String,
    name: String,
    note: Option<String>,
    price: rust_decimal::Decimal,
}

/// Counts the statements that reach the database.
#[derive(Default)]
struct Count(AtomicU64);

impl StatementHooks for Count {
    fn after(&self, _s: &Statement<'_>, _o: &Outcome) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

type Db = Hooked<SqliteDb>;

fn setup() -> (Db, Arc<Count>) {
    let count = Arc::new(Count::default());
    let raw = SqliteDb::memory().unwrap();
    migrate::auto(&raw, &[Product::TABLE], AutoOptions::default()).unwrap();
    for (t, n) in [("a", "pen"), ("a", "ink"), ("b", "pad")] {
        Product {
            id: 0,
            tenant: t.into(),
            name: n.into(),
            note: None,
            price: "1.50".parse().unwrap(),
        }
        .insert(&raw)
        .unwrap();
    }
    (Hooked::new(raw, count.clone()), count)
}

fn sent(c: &Count) -> u64 {
    c.0.load(Ordering::Relaxed)
}

const MIN: Duration = Duration::from_secs(60);

fn errors_to(log: &Arc<Mutex<Vec<String>>>) -> Option<stormbreaker::qcache::OnError> {
    let log = log.clone();
    Some(Arc::new(move |e: &CacheError| log.lock().unwrap().push(e.to_string())))
}

fn of_tenant(t: &str) -> stormbreaker::Select<Product> {
    Product::query()
        .filter(Product::TENANT.eq(t))
        .order_by(Product::ID.asc())
}

#[test]
fn unmarked_reads_never_touch_the_store() {
    let (db, count) = setup();
    let store = Arc::new(MemoryStore::new());
    let c = Cache::new(db, store.clone(), Options::default());
    of_tenant("a").all(&c).unwrap();
    of_tenant("a").all(&c).unwrap();
    assert_eq!(sent(&count), 2);
    assert!(store.is_empty());
    assert_eq!(c.stats(), Stats::default());
}

#[test]
fn miss_then_hit_replays_rows_exactly() {
    let (db, count) = setup();
    let c = Cache::new(db, MemoryStore::new(), Options::default());
    let read = c.read(MIN).scope("t1");
    let first = of_tenant("a").all(&read).unwrap();
    let again = of_tenant("a").all(&read).unwrap();
    assert_eq!(first, again);
    assert_eq!(first.len(), 2);
    assert_eq!(first[0].note, None);
    assert_eq!(first[0].price.to_string(), "1.50");
    assert_eq!(sent(&count), 1);
    // An empty result is cached too.
    assert!(of_tenant("zz").all(&read).unwrap().is_empty());
    assert!(of_tenant("zz").all(&read).unwrap().is_empty());
    assert_eq!(sent(&count), 2);
    let s = c.stats();
    assert_eq!((s.hits, s.misses, s.stores), (2, 2, 2));
}

#[test]
fn the_key_holds_scope_sql_and_arguments() {
    let (db, count) = setup();
    let c = Cache::new(db, MemoryStore::new(), Options::default());
    of_tenant("a").all(&c.read(MIN).scope("t1")).unwrap();
    of_tenant("a").all(&c.read(MIN).scope("t2")).unwrap(); // another scope
    of_tenant("b").all(&c.read(MIN).scope("t1")).unwrap(); // another argument
    of_tenant("a").count(&c.read(MIN).scope("t1")).unwrap(); // another statement
    assert_eq!(sent(&count), 4);
    of_tenant("a").all(&c.read(MIN).scope("t2")).unwrap();
    assert_eq!(sent(&count), 4);
}

#[test]
fn no_scope_is_refused_unless_unscoped() {
    let (db, count) = setup();
    let log = Arc::new(Mutex::new(Vec::new()));
    let c = Cache::new(
        db,
        MemoryStore::new(),
        Options {
            on_error: errors_to(&log),
            ..Options::default()
        },
    );
    of_tenant("a").all(&c.read(MIN)).unwrap();
    of_tenant("a").all(&c.read(MIN)).unwrap();
    assert_eq!(sent(&count), 2);
    assert_eq!(c.stats().bypassed, 2);
    assert!(log.lock().unwrap()[0].contains("no scope"));

    let (db, count) = setup();
    let c = Cache::new(
        db,
        MemoryStore::new(),
        Options {
            unscoped: true,
            ..Options::default()
        },
    );
    of_tenant("a").all(&c.read(MIN)).unwrap();
    of_tenant("a").all(&c.read(MIN)).unwrap();
    assert_eq!(sent(&count), 1);
}

#[test]
fn keys_carry_the_prefix() {
    let (db, _) = setup();
    let store = Arc::new(Recording::default());
    let c = Cache::new(
        db,
        store.clone(),
        Options {
            prefix: "app1:".into(),
            ..Options::default()
        },
    );
    of_tenant("a").all(&c.read(MIN).scope("s").tags(["products"])).unwrap();
    c.invalidate(["products"]).unwrap();
    let keys = store.keys.lock().unwrap();
    assert!(!keys.is_empty());
    assert!(keys.iter().all(|k| k.starts_with("app1:")), "{keys:?}");
    assert!(keys.iter().any(|k| k == "app1:t:products"));
}

#[test]
fn an_oversized_result_is_returned_and_not_stored() {
    let (db, count) = setup();
    let store = Arc::new(MemoryStore::new());
    let c = Cache::new(
        db,
        store.clone(),
        Options {
            max_bytes: 16,
            ..Options::default()
        },
    );
    let read = c.read(MIN).scope("s");
    assert_eq!(of_tenant("a").all(&read).unwrap().len(), 2);
    assert_eq!(of_tenant("a").all(&read).unwrap().len(), 2);
    assert_eq!(sent(&count), 2);
    assert!(store.is_empty());
}

#[test]
fn the_ttl_is_capped_and_honoured() {
    let (db, count) = setup();
    let store = Arc::new(Recording::default());
    let c = Cache::new(
        db,
        store.clone(),
        Options {
            max_ttl: Duration::from_millis(200),
            ..Options::default()
        },
    );
    let read = c.read(Duration::from_secs(3600)).scope("s");
    of_tenant("a").all(&read).unwrap();
    assert_eq!(*store.ttls.lock().unwrap(), [Duration::from_millis(200)]);
    of_tenant("a").all(&read).unwrap();
    assert_eq!(sent(&count), 1);
    std::thread::sleep(Duration::from_millis(250));
    of_tenant("a").all(&read).unwrap();
    assert_eq!(sent(&count), 2);
}

#[test]
fn invalidate_makes_tagged_entries_unreachable_in_every_scope() {
    let (db, count) = setup();
    let c = Cache::new(db, MemoryStore::new(), Options::default());
    let r1 = c.read(MIN).scope("t1").tags(["products"]);
    let r2 = c.read(MIN).scope("t2").tags(["products", "prices"]);
    let other = c.read(MIN).scope("t1").tags(["orders"]);
    of_tenant("a").all(&r1).unwrap();
    of_tenant("a").all(&r2).unwrap();
    of_tenant("b").all(&other).unwrap();
    assert_eq!(sent(&count), 3);

    // A write through the cache passes through, and its rows show after
    // the invalidation.
    let mut p = Product {
        id: 0,
        tenant: "a".into(),
        name: "new".into(),
        note: Some("n".into()),
        price: "2".parse().unwrap(),
    };
    p.insert(&c).unwrap();
    assert_eq!(of_tenant("a").all(&r1).unwrap().len(), 2); // stale until invalidated
    c.invalidate(["prices"]).unwrap();
    assert_eq!(of_tenant("a").all(&r1).unwrap().len(), 2); // other tag
    assert_eq!(of_tenant("a").all(&r2).unwrap().len(), 3);
    c.invalidate(["products"]).unwrap();
    assert_eq!(of_tenant("a").all(&r1).unwrap().len(), 3);
    of_tenant("b").all(&other).unwrap();
    assert_eq!(sent(&count), 4 + 2); // the insert, then two misses
}

/// A store that fails every call.
struct Down;

impl Store for Down {
    fn get(&self, _: &str) -> Result<Option<Vec<u8>>, StoreError> {
        Err("down".into())
    }
    fn mget(&self, _: &[String]) -> Result<Vec<Option<Vec<u8>>>, StoreError> {
        Err("down".into())
    }
    fn set(&self, _: &str, _: &[u8], _: Duration) -> Result<(), StoreError> {
        Err("down".into())
    }
}

#[test]
fn a_failing_store_never_fails_a_read() {
    let (db, count) = setup();
    let log = Arc::new(Mutex::new(Vec::new()));
    let c = Cache::new(
        db,
        Down,
        Options {
            on_error: errors_to(&log),
            ..Options::default()
        },
    );
    assert_eq!(of_tenant("a").all(&c.read(MIN).scope("s")).unwrap().len(), 2);
    assert_eq!(
        of_tenant("a")
            .all(&c.read(MIN).scope("s").tags(["products"]))
            .unwrap()
            .len(),
        2
    );
    assert_eq!(sent(&count), 2);
    assert_eq!(c.stats().errors, 3); // get, set, then the tag lookup
                                     // An invalidation that fails says so.
    assert!(c.invalidate(["products"]).is_err());
}

/// A store whose MGET answers the wrong number of values.
struct Miscounts(MemoryStore);

impl Store for Miscounts {
    fn get(&self, k: &str) -> Result<Option<Vec<u8>>, StoreError> {
        self.0.get(k)
    }
    fn mget(&self, _: &[String]) -> Result<Vec<Option<Vec<u8>>>, StoreError> {
        Ok(Vec::new())
    }
    fn set(&self, k: &str, v: &[u8], t: Duration) -> Result<(), StoreError> {
        self.0.set(k, v, t)
    }
}

#[test]
fn a_store_that_miscounts_generations_is_bypassed() {
    let (db, count) = setup();
    let c = Cache::new(db, Miscounts(MemoryStore::new()), Options::default());
    let read = c.read(MIN).scope("s").tags(["products"]);
    of_tenant("a").all(&read).unwrap();
    of_tenant("a").all(&read).unwrap();
    assert_eq!(sent(&count), 2);
    assert_eq!(c.stats().bypassed, 2);
}

#[test]
fn a_corrupt_entry_is_a_miss() {
    let (db, count) = setup();
    let store = Arc::new(Recording::default());
    let c = Cache::new(db, store.clone(), Options::default());
    let read = c.read(MIN).scope("s");
    of_tenant("a").all(&read).unwrap();
    let key = store.keys.lock().unwrap()[0].clone();
    store.inner.set(&key, b"garbage", MIN).unwrap();
    assert_eq!(of_tenant("a").all(&read).unwrap().len(), 2);
    assert_eq!(sent(&count), 2);
    assert_eq!(c.stats().errors, 1);
}

#[test]
fn writes_and_transactions_pass_through() {
    let (db, count) = setup();
    let store = Arc::new(MemoryStore::new());
    let c = Cache::new(db, store.clone(), Options::default());
    let read = c.read(MIN).scope("s");
    Product::query()
        .filter(Product::NAME.eq("pen"))
        .update(&read, vec![Product::NOTE.set(Some("x".to_string()))])
        .unwrap();
    let tx = c.begin().unwrap();
    of_tenant("a").all(&tx).unwrap();
    tx.commit().unwrap();
    assert_eq!(sent(&count), 2);
    assert!(store.is_empty());
}

/// Records the keys and TTLs set, over a memory store.
#[derive(Default)]
struct Recording {
    inner: MemoryStore,
    keys: Mutex<Vec<String>>,
    ttls: Mutex<Vec<Duration>>,
}

impl Store for Recording {
    fn get(&self, k: &str) -> Result<Option<Vec<u8>>, StoreError> {
        self.inner.get(k)
    }
    fn mget(&self, k: &[String]) -> Result<Vec<Option<Vec<u8>>>, StoreError> {
        self.inner.mget(k)
    }
    fn set(&self, k: &str, v: &[u8], t: Duration) -> Result<(), StoreError> {
        self.keys.lock().unwrap().push(k.to_string());
        if k.contains(":q:") {
            self.ttls.lock().unwrap().push(t);
        }
        self.inner.set(k, v, t)
    }
}

#[cfg(feature = "redis")]
#[test]
fn on_redis() {
    use stormbreaker::qcache::RedisStore;
    let Ok(url) = std::env::var("STORMBREAKER_REDIS_URL") else {
        eprintln!("STORMBREAKER_REDIS_URL not set; skipping");
        return;
    };
    let (db, count) = setup();
    let prefix = format!("sbtest:{}:", uuid::Uuid::new_v4());
    let c = Cache::new(
        db,
        RedisStore::connect(&url).unwrap(),
        Options {
            prefix,
            ..Options::default()
        },
    );
    let read = c.read(MIN).scope("t1").tags(["products"]);
    let first = of_tenant("a").all(&read).unwrap();
    assert_eq!(of_tenant("a").all(&read).unwrap(), first);
    assert_eq!(sent(&count), 1);
    c.invalidate(["products"]).unwrap();
    of_tenant("a").all(&read).unwrap();
    assert_eq!(sent(&count), 2);
    assert_eq!(c.stats().errors, 0);
}
