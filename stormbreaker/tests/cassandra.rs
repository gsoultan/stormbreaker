//! Cassandra and ScyllaDB as a back end. Runs when STORMBREAKER_CASSANDRA_URL
//! is set, such as `cassandra://127.0.0.1:9042/sb`; the keyspace must exist.

#![cfg(feature = "cassandra")]

use stormbreaker::cql::CqlDb;
use stormbreaker::prelude::*;
use stormbreaker::schema::TableDef;
use stormbreaker::{ConstraintKind, Error};

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "members")]
#[storm(hooks)]
struct Member {
    #[storm(primary_key)]
    id: uuid::Uuid,
    #[storm(unique, max_len = 100)]
    email: String,
    name: Option<String>,
    #[storm(unique)]
    handle: Option<String>,
    age: i32,
    visits: i64,
    score: f64,
    balance: rust_decimal::Decimal,
    tags: Vec<String>,
    profile: serde_json::Value,
    joined: chrono::DateTime<chrono::Utc>,
    #[storm(soft_delete)]
    deleted_at: Option<chrono::DateTime<chrono::Utc>>,
    #[storm(skip)]
    found: bool,
}

impl Hooks for Member {
    fn before_create<E: Executor + ?Sized>(&mut self, _db: &E) -> stormbreaker::Result<()> {
        self.email = self.email.to_lowercase();
        Ok(())
    }

    fn after_find<E: Executor + ?Sized>(&mut self, _db: &E) -> stormbreaker::Result<()> {
        self.found = true;
        Ok(())
    }
}

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "counters")]
struct Counter {
    #[storm(primary_key, auto_increment)]
    id: i64,
}

const MODELS: &[&TableDef] = &[Member::TABLE];

fn member(n: u128, email: &str, age: i32) -> Member {
    Member {
        id: uuid::Uuid::from_u128(n),
        email: email.into(),
        name: None,
        handle: None,
        age,
        visits: 0,
        score: 0.5,
        balance: "10.50".parse().unwrap(),
        tags: vec!["a".into()],
        profile: serde_json::json!({"lang": "en", "n": [1, 2]}),
        // Milliseconds: BSON's precision.
        joined: chrono::DateTime::from_timestamp_millis(1_700_000_000_123).unwrap(),
        deleted_at: None,
        found: false,
    }
}

fn names(v: Vec<Member>) -> Vec<String> {
    v.into_iter().map(|m| m.email).collect()
}

fn connect() -> Option<CqlDb> {
    let url = std::env::var("STORMBREAKER_CASSANDRA_URL").ok()?;
    let db = CqlDb::connect(&url).expect("connect");
    db.drop(MODELS).unwrap();
    db.migrate(MODELS).unwrap();
    db.migrate(MODELS).unwrap(); // again: a no-op
    Some(db)
}

#[test]
fn cassandra_behaviour() {
    let Some(db) = connect() else {
        eprintln!("STORMBREAKER_CASSANDRA_URL not set; skipping");
        return;
    };

    // Inserts and reads round-trip every type; hooks run.
    let mut a = member(1, "Ann@X", 30);
    a.name = Some("Ann".into());
    a.handle = Some("ann".into());
    db.insert(&mut a).unwrap();
    assert_eq!(a.email, "ann@x");
    let mut more = vec![member(2, "bob@x", 25), member(3, "cy@x", 41), member(4, "di@x", 35)];
    more[1].tags = vec!["a".into(), "b".into()];
    db.insert_many(&mut more).unwrap();
    let got: Member = db.get(a.id).unwrap();
    assert!(got.found);
    assert_eq!(Member { found: false, ..got }, a);
    assert!(db.find::<Member, _>(uuid::Uuid::from_u128(99)).unwrap().is_none());
    assert!(matches!(
        db.get::<Member, _>(uuid::Uuid::from_u128(99)),
        Err(Error::NotFound)
    ));

    // Filters, order, paging, counts.
    let by_age = Member::query().order_by(Member::AGE.desc());
    assert_eq!(names(db.all(&by_age).unwrap()), ["cy@x", "di@x", "ann@x", "bob@x"]);
    assert_eq!(
        names(db.all(&by_age.clone().limit(2).offset(1)).unwrap()),
        ["di@x", "ann@x"]
    );
    assert_eq!(db.count(&by_age.clone().limit(2).offset(3)).unwrap(), 1);
    let q = Member::query().filter(Member::AGE.ge(30).and(Member::AGE.lt(40)));
    assert_eq!(db.count(&q).unwrap(), 2);
    assert!(db.exists(&q).unwrap());
    assert_eq!(db.first(&by_age).unwrap().unwrap().email, "cy@x");
    let or = Member::query()
        .filter(Member::EMAIL.eq("bob@x").or(Member::AGE.is_in([41, 99])))
        .order_by(Member::EMAIL.asc());
    assert_eq!(names(db.all(&or).unwrap()), ["bob@x", "cy@x"]);
    assert_eq!(
        db.count(&Member::query().filter(Member::EMAIL.like("%i@_"))).unwrap(),
        1
    );
    assert_eq!(
        db.count(&Member::query().filter(Member::EMAIL.like("a.n%"))).unwrap(),
        0
    );
    assert_eq!(
        db.count(&Member::query().filter(Member::TAGS.contains("b"))).unwrap(),
        1
    );
    // SQL's NULL answers: ne and not_in leave NULLs out; is_null finds them.
    assert_eq!(
        db.count(&Member::query().filter(Member::NAME.ne(Some("zed".to_string()))))
            .unwrap(),
        1
    );
    assert_eq!(
        db.count(&Member::query().filter(Member::NAME.not_in([Some("zed".to_string())])))
            .unwrap(),
        1
    );
    assert_eq!(db.count(&Member::query().filter(Member::NAME.is_null())).unwrap(), 3);
    // NOT keeps SQL's UNKNOWN: a NULL name is neither "zed" nor not "zed".
    assert_eq!(
        db.count(&Member::query().filter(Member::NAME.eq(Some("zed".to_string())).not()))
            .unwrap(),
        1
    );
    assert_eq!(db.count(&Member::query().filter(Member::AGE.eq(30).not())).unwrap(), 3);
    assert_eq!(db.pluck(&by_age.clone().limit(2), Member::AGE).unwrap(), [41, 35]);
    assert_eq!(
        db.project(
            &Member::query().filter(Member::ID.eq(a.id)),
            (Member::EMAIL, Member::BALANCE)
        )
        .unwrap(),
        [("ann@x".to_string(), "10.50".parse().unwrap())]
    );

    // Updates.
    let n = db
        .update(
            &Member::query().filter(Member::AGE.gt(30)),
            vec![Member::VISITS.set(7i64)],
        )
        .unwrap();
    assert_eq!(n, 2);
    assert!(matches!(
        db.update(&Member::query(), vec![Member::VISITS.set(0i64)]),
        Err(Error::Unsupported(_))
    ));
    let mut b = more[0].clone();
    b.score = 9.25;
    b.name = Some("Bob".into());
    assert_eq!(db.update_row(&mut b).unwrap(), 1);
    b.age = 26;
    b.score = 0.0;
    assert_eq!(db.update_columns(&mut b, &[Member::AGE.any()]).unwrap(), 1);
    let b2: Member = db.get(b.id).unwrap();
    assert_eq!((b2.age, b2.score, b2.name.as_deref()), (26, 9.25, Some("Bob")));

    // Unique indexes: a duplicate is a typed error with the index's name;
    // NULLs do not collide.
    match db.insert(&mut member(10, "ANN@x", 1)) {
        Err(Error::Constraint(c)) => {
            assert_eq!(c.kind, ConstraintKind::Unique);
            assert_eq!(c.constraint.as_deref(), Some("members_email_key"));
        }
        other => panic!("expected a unique violation, got {other:?}"),
    }
    let mut dup = member(11, "e@x", 1);
    dup.handle = Some("ann".into());
    assert!(matches!(db.insert(&mut dup), Err(Error::Constraint(_))));
    // The model's rules are kept: max_len, and unique values on update.
    let mut long = member(12, &"x".repeat(101), 1);
    match db.insert(&mut long) {
        Err(Error::Constraint(c)) => assert_eq!(c.kind, ConstraintKind::Check),
        other => panic!("expected a validation failure, got {other:?}"),
    }
    let mut steal = b.clone();
    steal.email = "ann@x".into();
    assert!(matches!(db.update_row(&mut steal), Err(Error::Constraint(_))));
    assert!(matches!(
        db.update(
            &Member::query().filter(Member::ID.eq(b.id)),
            vec![Member::EMAIL.set("cy@x")]
        ),
        Err(Error::Constraint(_))
    ));
    let mut twins = vec![member(30, "t@x", 1), member(31, "t@x", 1)];
    assert!(matches!(db.insert_many(&mut twins), Err(Error::Constraint(_))));
    db.force_delete_row(&twins[0]).unwrap();
    // A row that is not there is not created by an update.
    let mut ghost = member(40, "ghost@x", 1);
    assert_eq!(db.update_row(&mut ghost).unwrap(), 0);
    assert!(db.find::<Member, _>(ghost.id).unwrap().is_none());

    // Soft delete: stamped, hidden, restorable; the address is free again.
    let d = more[2].clone();
    assert_eq!(db.delete_row(&d).unwrap(), 1);
    assert!(db.find::<Member, _>(d.id).unwrap().is_none());
    assert_eq!(db.count(&Member::query().with_deleted()).unwrap(), 4);
    let gone = db.all(&Member::query().only_deleted()).unwrap();
    assert!(gone[0].deleted_at.is_some());
    let mut again = member(13, "di@x", 1);
    db.insert(&mut again).unwrap();
    db.force_delete_row(&again).unwrap();
    assert_eq!(db.restore_row(&d).unwrap(), 1);
    assert!(db.find::<Member, _>(d.id).unwrap().is_some());
    assert_eq!(db.delete(&Member::query().filter(Member::AGE.lt(30))).unwrap(), 1);
    assert_eq!(db.restore(&Member::query().filter(Member::AGE.lt(30))).unwrap(), 1);
    assert!(matches!(db.delete(&Member::query()), Err(Error::Unsupported(_))));

    // What Cassandra cannot do is refused, not guessed.
    assert!(matches!(db.migrate(&[Counter::TABLE]), Err(Error::Unsupported(_))));

    // Order and paging over a filter the server cannot answer.
    let older = Member::query()
        .filter(Member::AGE.gt(25).and(Member::EMAIL.like("%@x")))
        .order_by(Member::AGE.asc())
        .limit(2);
    assert_eq!(names(db.all(&older).unwrap()), ["bob@x", "ann@x"]);

    db.drop(MODELS).unwrap();
}
