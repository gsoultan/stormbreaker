//! TaloraDB as a back end. Runs everywhere: the store is a folder.

#![cfg(feature = "talora")]

use chrono::{DateTime, Duration, TimeZone, Utc};
use stormbreaker::prelude::*;
use stormbreaker::talora::TaloraDb;
use stormbreaker::{Error, Select};

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "audit_events")]
struct Event {
    #[storm(primary_key)]
    id: String,
    time: DateTime<Utc>,
    actor: String,
    action: String,
    #[storm(default = "''::text")]
    target: String,
    team_id: Option<String>,
}

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "readings")]
#[storm(hooks)]
struct Reading {
    #[storm(primary_key)]
    id: uuid::Uuid,
    at: DateTime<Utc>,
    small: i16,
    count: i32,
    total: i64,
    ratio: f32,
    value: f64,
    ok: bool,
    seen: Option<DateTime<Utc>>,
    extra: serde_json::Value,
    note: Option<String>,
    #[storm(skip)]
    found: bool,
}

impl Hooks for Reading {
    fn before_create<E: Executor + ?Sized>(&mut self, _db: &E) -> stormbreaker::Result<()> {
        self.note = self.note.take().map(|n| n.trim().to_owned());
        Ok(())
    }

    fn after_find<E: Executor + ?Sized>(&mut self, _db: &E) -> stormbreaker::Result<()> {
        self.found = true;
        Ok(())
    }
}

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "no_time")]
struct NoTime {
    #[storm(primary_key)]
    id: String,
    when: Option<DateTime<Utc>>,
}

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "blobs")]
struct Blob {
    #[storm(primary_key)]
    id: String,
    at: DateTime<Utc>,
    data: Vec<u8>,
}

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "counters")]
struct Counter {
    #[storm(primary_key, auto_increment)]
    id: i64,
    at: DateTime<Utc>,
}

struct Dir(std::path::PathBuf);

impl Dir {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!("stormbreaker-talora-{}", uuid::Uuid::new_v4()));
        Dir(p)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn at(secs: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(1_766_000_000 + secs, 0).single().expect("a time")
}

fn event(id: &str, secs: i64, action: &str, team: Option<&str>) -> Event {
    Event {
        id: id.into(),
        time: at(secs),
        actor: "ada".into(),
        action: action.into(),
        target: format!("t-{id}"),
        team_id: team.map(str::to_owned),
    }
}

fn ids(rows: &[Event]) -> Vec<&str> {
    rows.iter().map(|e| e.id.as_str()).collect()
}

fn seeded(dir: &Dir) -> TaloraDb {
    let db = TaloraDb::open(&dir.0).expect("open");
    db.migrate(&[Event::TABLE, Reading::TABLE]).expect("migrate");
    let mut rows = vec![
        event("a", 1, "user.add", Some("t1")),
        event("b", 2, "user.remove", None),
        event("c", 3, "worker.add", Some("t1")),
        // Two at the same time: the id orders them.
        event("e", 4, "worker.token", Some("t2")),
        event("d", 4, "worker.remove", Some("t1")),
        event("f", 5, "model.train", Some("t2")),
    ];
    db.insert_many(&mut rows).expect("insert");
    db
}

#[test]
fn reads_back_newest_first_with_ties_in_order() {
    let dir = Dir::new();
    let db = seeded(&dir);
    let all = db.all(&Event::query()).expect("all");
    assert_eq!(all.len(), 6);
    assert_eq!(all[0], event("a", 1, "user.add", Some("t1")));

    let q = Event::query().order_by(Event::TIME.desc()).order_by(Event::ID.desc());
    assert_eq!(ids(&db.all(&q).expect("newest")), ["f", "e", "d", "c", "b", "a"]);
    // The limit ends at a tie: both rows of that time are weighed.
    assert_eq!(ids(&db.all(&q.clone().limit(3)).expect("limit")), ["f", "e", "d"]);
    assert_eq!(ids(&db.all(&q.clone().limit(2).offset(1)).expect("offset")), ["e", "d"]);
    let q = Event::query().order_by(Event::TIME.desc()).order_by(Event::ID.asc());
    assert_eq!(ids(&db.all(&q.limit(3)).expect("asc ties")), ["f", "d", "e"]);
    assert!(db.all(&Event::query().limit(0)).expect("none").is_empty());
}

#[test]
fn filters_by_fields_and_time() {
    let dir = Dir::new();
    let db = seeded(&dir);
    let run = |q: Select<Event>| {
        let mut v = db.all(&q).expect("query");
        v.sort_by(|a, b| a.id.cmp(&b.id));
        v.into_iter().map(|e| e.id).collect::<Vec<_>>()
    };
    assert_eq!(
        run(Event::query().filter(Event::TEAM_ID.eq(Some("t1".to_owned())))),
        ["a", "c", "d"]
    );
    // <> leaves out the NULL, as SQL's does.
    assert_eq!(
        run(Event::query().filter(Event::TEAM_ID.ne(Some("t1".to_owned())))),
        ["e", "f"]
    );
    assert_eq!(run(Event::query().filter(Event::TEAM_ID.is_null())), ["b"]);
    assert_eq!(run(Event::query().filter(Event::TEAM_ID.is_not_null())).len(), 5);
    assert_eq!(
        run(Event::query().filter(Event::ACTION.like("worker.%"))),
        ["c", "d", "e"]
    );
    assert_eq!(run(Event::query().filter(Event::ACTION.like("user.add"))), ["a"]);
    assert_eq!(
        run(Event::query().filter(Event::ID.is_in(["b", "f", "zz"]))),
        ["b", "f"]
    );
    assert_eq!(
        run(Event::query().filter(Event::TEAM_ID.not_in([Some("t1".to_owned())]))),
        ["e", "f"]
    );
    assert!(run(Event::query().filter(Event::ID.is_in(Vec::<String>::new()))).is_empty());
    assert_eq!(
        run(Event::query().filter(Event::ACTION.eq("user.add").or(Event::ACTION.eq("model.train")))),
        ["a", "f"]
    );
    // The time narrows the range the scan reads.
    assert_eq!(
        run(Event::query()
            .filter(Event::TIME.ge(at(3)))
            .filter(Event::TIME.lt(at(5)))),
        ["c", "d", "e"]
    );
    assert_eq!(
        run(Event::query().filter(Event::TIME.between(at(2), at(3)))),
        ["b", "c"]
    );
    assert_eq!(run(Event::query().filter(Event::TIME.eq(at(4)))), ["d", "e"]);
    assert!(run(Event::query()
        .filter(Event::TIME.gt(at(5)))
        .filter(Event::TIME.lt(at(1))))
    .is_empty());
    assert_eq!(
        run(Event::query()
            .filter(Event::TIME.ge(at(2)))
            .filter(Event::TEAM_ID.eq(Some("t1".to_owned())))
            .filter(Event::ACTION.like("worker.%"))),
        ["c", "d"]
    );
}

#[test]
fn counts_finds_and_gets() {
    let dir = Dir::new();
    let db = seeded(&dir);
    assert_eq!(db.count(&Event::query()).expect("count"), 6);
    assert_eq!(
        db.count(&Event::query().filter(Event::ACTION.like("worker.%")))
            .expect("count"),
        3
    );
    assert_eq!(db.count(&Event::query().limit(2)).expect("count"), 2);
    assert!(db.exists(&Event::query().filter(Event::ID.eq("c"))).expect("exists"));
    assert!(!db.exists(&Event::query().filter(Event::ID.eq("zz"))).expect("exists"));
    assert_eq!(
        db.find::<Event, _>("d".to_owned()).expect("find").map(|e| e.action),
        Some("worker.remove".into())
    );
    assert!(db.find::<Event, _>("zz".to_owned()).expect("find").is_none());
    assert!(matches!(db.get::<Event, _>("zz".to_owned()), Err(Error::NotFound)));
    let first = db.first(&Event::query().order_by(Event::TIME.desc())).expect("first");
    assert_eq!(first.map(|e| e.id), Some("f".into()));
}

#[test]
fn keeps_every_field_type_and_runs_hooks() {
    let dir = Dir::new();
    let db = TaloraDb::open(&dir.0).expect("open");
    let mut r = Reading {
        id: uuid::Uuid::from_u128(7),
        at: at(10) + Duration::nanoseconds(123),
        small: -3,
        count: 40_000,
        total: i64::MAX,
        ratio: 0.25,
        value: -1.5e300,
        ok: true,
        seen: Some(at(-5)),
        extra: serde_json::json!({"a": [1, 2]}),
        note: Some("  hi  ".into()),
        found: false,
    };
    db.insert(&mut r).expect("insert");
    assert_eq!(r.note.as_deref(), Some("hi"));
    let mut empty = Reading {
        id: uuid::Uuid::from_u128(8),
        seen: None,
        note: None,
        ..r.clone()
    };
    db.insert(&mut empty).expect("insert");

    let back = db.get::<Reading, _>(uuid::Uuid::from_u128(7)).expect("get");
    assert!(back.found);
    assert_eq!(Reading { found: false, ..back }, r);
    let back = db.get::<Reading, _>(uuid::Uuid::from_u128(8)).expect("get");
    assert_eq!((back.seen, back.note), (None, None));
    let n = db.count(
        &Reading::query()
            .filter(Reading::TOTAL.gt(0))
            .filter(Reading::OK.eq(true)),
    );
    assert_eq!(n.expect("count"), 2);
}

#[test]
fn deletes_by_time_only() {
    let dir = Dir::new();
    let db = TaloraDb::open(&dir.0).expect("open");
    let old = Utc.with_ymd_and_hms(2020, 1, 1, 0, 0, 0).single().expect("a time");
    let mut rows: Vec<Event> = (0..10)
        .map(|i| Event {
            time: old + Duration::seconds(i),
            ..event(&format!("o{i}"), 0, "user.add", None)
        })
        .collect();
    db.insert_many(&mut rows).expect("insert old");
    db.flush().expect("flush");
    let mut rows: Vec<Event> = (0..10).map(|i| event(&format!("n{i}"), i, "user.add", None)).collect();
    db.insert_many(&mut rows).expect("insert new");
    db.flush().expect("flush");

    let cut = Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0).single().expect("a time");
    let gone = db.delete(&Event::query().filter(Event::TIME.lt(cut))).expect("delete");
    assert_eq!(gone, 10);
    assert_eq!(db.count(&Event::query()).expect("count"), 10);
    assert!(db
        .all(&Event::query())
        .expect("all")
        .iter()
        .all(|e| e.id.starts_with('n')));

    assert!(matches!(
        db.delete(&Event::query().filter(Event::ID.eq("n1"))),
        Err(Error::Unsupported(_))
    ));
    assert!(matches!(db.delete(&Event::query()), Err(Error::Unsupported(_))));
    let set = vec![Event::ACTION.set("x")];
    assert!(matches!(
        db.update(&Event::query().filter(Event::ID.eq("n1")), set),
        Err(Error::Unsupported(_))
    ));
    assert_eq!(db.delete_all(&Event::query()).expect("delete all"), 10);
    assert_eq!(db.count(&Event::query()).expect("count"), 0);
}

#[test]
fn reads_beside_the_writer() {
    let dir = Dir::new();
    let db = seeded(&dir);
    db.flush().expect("flush");
    let reader = TaloraDb::read_only(&dir.0).expect("reader");
    assert!(reader.is_read_only());
    assert_eq!(reader.count(&Event::query()).expect("count"), 6);
    let mut more = event("g", 6, "user.add", None);
    db.insert(&mut more).expect("insert");
    db.flush().expect("flush");
    assert_eq!(reader.count(&Event::query()).expect("count"), 7);
    assert!(matches!(reader.insert(&mut more), Err(Error::Unsupported(_))));
    // One writer at a time.
    assert!(matches!(TaloraDb::open(&dir.0), Err(Error::Driver(_))));
    db.close().expect("close");
    let again = TaloraDb::open(&dir.0).expect("reopen");
    assert_eq!(again.count(&Event::query()).expect("count"), 7);
    assert!(again.disk_bytes() > 0);
}

#[test]
fn refuses_what_it_cannot_keep() {
    let dir = Dir::new();
    let db = TaloraDb::open(&dir.0).expect("open");
    assert!(matches!(db.migrate(&[NoTime::TABLE]), Err(Error::Unsupported(_))));
    assert!(matches!(db.migrate(&[Blob::TABLE]), Err(Error::Unsupported(_))));
    let mut c = Counter { id: 0, at: at(0) };
    assert!(matches!(db.insert(&mut c), Err(Error::Unsupported(_))));
    let before = Utc.with_ymd_and_hms(1960, 1, 1, 0, 0, 0).single().expect("a time");
    let mut e = Event {
        time: before,
        ..event("x", 0, "a", None)
    };
    assert!(matches!(db.insert(&mut e), Err(Error::Unsupported(_))));

    let refused = |q: Select<Event>| matches!(db.all(&q), Err(Error::Unsupported(_)));
    assert!(refused(Event::query().order_by(Event::ID.desc())));
    assert!(refused(Event::query().filter(Event::ACTION.like("%add"))));
    assert!(refused(Event::query().filter(Event::ACTION.like("us_r.%"))));
    assert!(refused(Event::query().filter(Event::ACTION.eq("a").not())));
    assert!(refused(
        Event::query().filter(Event::TIME.lt(at(1)).or(Event::ID.eq("a")))
    ));
    assert!(refused(Event::query().for_update()));
}
