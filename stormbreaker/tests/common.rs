//! Models shared by the SQLite and PostgreSQL phase 2 tests. Included with
//! `#[path]`, so each test binary compiles its own copy.

#![allow(dead_code)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use stormbreaker::hooks::{Kind, Outcome, Statement, StatementHooks};
use stormbreaker::prelude::*;
use stormbreaker::Executor;

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "kinds")]
pub struct Kinds {
    #[storm(primary_key)]
    pub id: uuid::Uuid,
    pub at: chrono::DateTime<chrono::Utc>,
    pub local: chrono::NaiveDateTime,
    pub day: chrono::NaiveDate,
    pub doc: serde_json::Value,
    pub price: rust_decimal::Decimal,
    pub maybe_at: Option<chrono::DateTime<chrono::Utc>>,
    pub maybe_price: Option<rust_decimal::Decimal>,
}

pub fn kinds() -> Kinds {
    use chrono::TimeZone;
    Kinds {
        id: uuid::Uuid::from_u128(0x1234_5678_9abc_def0_1234_5678_9abc_def0),
        at: chrono::Utc.with_ymd_and_hms(2026, 12, 21, 5, 30, 0).unwrap() + chrono::Duration::microseconds(250),
        local: chrono::NaiveDate::from_ymd_opt(2026, 1, 2)
            .unwrap()
            .and_hms_opt(3, 4, 5)
            .unwrap(),
        day: chrono::NaiveDate::from_ymd_opt(1999, 12, 31).unwrap(),
        doc: serde_json::json!({"a": [1, 2, {"b": null}], "s": "x"}),
        price: "1234.5600".parse().unwrap(),
        maybe_at: None,
        maybe_price: Some("-0.01".parse().unwrap()),
    }
}

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "authors")]
pub struct Author {
    #[storm(primary_key, auto_increment)]
    pub id: i64,
    #[storm(unique, max_len = 100)]
    pub email: String,
    pub name: String,
    #[storm(soft_delete)]
    pub deleted_at: Option<chrono::DateTime<chrono::Utc>>,
}

pub fn author(email: &str) -> Author {
    Author {
        id: 0,
        email: email.into(),
        name: "n".into(),
        deleted_at: None,
    }
}

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "books")]
#[storm(hooks)]
pub struct Book {
    #[storm(primary_key, auto_increment)]
    pub id: i64,
    #[storm(references = "authors(id)", on_delete = "cascade", index)]
    pub author_id: i64,
    pub title: String,
    #[storm(skip)]
    pub found: bool,
}

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "audit")]
pub struct Audit {
    #[storm(primary_key, auto_increment)]
    pub id: i64,
    pub what: String,
}

impl Hooks for Book {
    async fn before_create<E: Executor + ?Sized>(&mut self, _db: &E) -> stormbreaker::Result<()> {
        if self.title.is_empty() {
            return Err(stormbreaker::Error::Unsupported("a book needs a title".into()));
        }
        self.title = self.title.trim().to_string();
        Ok(())
    }

    async fn after_create<E: Executor + ?Sized>(&mut self, db: &E) -> stormbreaker::Result<()> {
        // Writes through the caller's executor: inside its transaction.
        Audit {
            id: 0,
            what: format!("book {}", self.id),
        }
        .insert(db)
        .await
    }

    async fn after_find<E: Executor + ?Sized>(&mut self, _db: &E) -> stormbreaker::Result<()> {
        self.found = true;
        Ok(())
    }
}

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "jobs")]
pub struct Job {
    #[storm(primary_key, auto_increment)]
    pub id: i64,
    pub state: String,
}

pub const MODELS: &[&stormbreaker::schema::TableDef] =
    &[Kinds::TABLE, Author::TABLE, Book::TABLE, Audit::TABLE, Job::TABLE];

/// Counts statements, and refuses writes while `read_only` is set.
#[derive(Default)]
pub struct Counter {
    pub queries: AtomicUsize,
    pub executes: AtomicUsize,
    pub read_only: std::sync::atomic::AtomicBool,
}

impl StatementHooks for Counter {
    fn before(&self, s: &Statement<'_>) -> stormbreaker::Result<()> {
        if self.read_only.load(Ordering::SeqCst) && !s.sql.starts_with("SELECT") {
            return Err(stormbreaker::Error::Unsupported("read-only".into()));
        }
        Ok(())
    }
    fn after(&self, s: &Statement<'_>, _o: &Outcome) {
        match s.kind {
            Kind::Query => self.queries.fetch_add(1, Ordering::SeqCst),
            Kind::Execute => self.executes.fetch_add(1, Ordering::SeqCst),
        };
    }
}

pub fn counter() -> Arc<Counter> {
    Arc::new(Counter::default())
}

/// The phase 2 behaviour every runtime engine shares. `db` must be migrated
/// to MODELS and empty.
pub async fn shared<DB: Database>(db: &DB) {
    use stormbreaker::{ConstraintKind, Error, OnConflict};

    // Every new column type round-trips.
    let mut k = kinds();
    k.insert(db).await.unwrap();
    assert_eq!(Kinds::get(db, k.id).await.unwrap(), k);
    assert_eq!(
        Kinds::query()
            .filter(Kinds::DAY.lt(chrono::NaiveDate::from_ymd_opt(2000, 1, 1).unwrap()))
            .count(db)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        Kinds::query()
            .filter(Kinds::AT.gt(k.at - chrono::Duration::seconds(1)))
            .count(db)
            .await
            .unwrap(),
        1
    );

    // Upsert.
    let mut a = author("a@x");
    assert!(a.upsert(db, OnConflict::columns([Author::EMAIL.any()])).await.unwrap());
    let mut again = author("a@x");
    again.name = "renamed".into();
    assert!(
        !again
            .upsert(db, OnConflict::columns([Author::EMAIL.any()]))
            .await
            .unwrap(),
        "do nothing"
    );
    assert_eq!(Author::get(db, a.id).await.unwrap().name, "n");
    assert!(again
        .upsert(
            db,
            OnConflict::columns([Author::EMAIL.any()]).update([Author::NAME.any()])
        )
        .await
        .unwrap());
    assert_eq!(again.id, a.id, "the conflicting row's key comes back");
    assert_eq!(Author::get(db, a.id).await.unwrap().name, "renamed");
    assert!(
        matches!(
            author("z").upsert(db, OnConflict::columns([Author::NAME.any()])).await,
            Err(Error::Unsupported(_))
        ),
        "a non-unique column is not a conflict target"
    );

    // Bulk insert, keys written back in order.
    let mut many: Vec<Author> = (0..5).map(|i| author(&format!("m{i}@x"))).collect();
    Author::insert_many(&mut many, db).await.unwrap();
    for m in &many {
        assert_eq!(Author::get(db, m.id).await.unwrap().email, m.email);
    }

    // Lifecycle hooks, in the caller's transaction.
    let tx = db.begin().await.unwrap();
    let mut b = Book {
        id: 0,
        author_id: a.id,
        title: "  Dune ".into(),
        found: false,
    };
    b.insert(&tx).await.unwrap();
    assert_eq!(b.title, "Dune");
    assert_eq!(Audit::query().count(&tx).await.unwrap(), 1);
    tx.rollback().await.unwrap();
    assert_eq!(
        Audit::query().count(db).await.unwrap(),
        0,
        "the hook's write rolled back with the insert"
    );
    assert!(Book {
        id: 0,
        author_id: a.id,
        title: String::new(),
        found: false
    }
    .insert(db)
    .await
    .is_err());
    assert_eq!(
        Book::query().count(db).await.unwrap(),
        0,
        "before_create stopped the write"
    );
    let mut b = Book {
        id: 0,
        author_id: a.id,
        title: "Emma".into(),
        found: false,
    };
    b.insert(db).await.unwrap();
    assert!(Book::get(db, b.id).await.unwrap().found, "after_find ran");
    assert!(Book::query().all(db).await.unwrap().iter().all(|b| b.found));

    // Foreign keys are enforced and cascade.
    match (Book {
        id: 0,
        author_id: 999_999,
        title: "x".into(),
        found: false,
    })
    .insert(db)
    .await
    {
        Err(Error::Constraint(e)) => assert_eq!(e.kind, ConstraintKind::ForeignKey),
        other => panic!("expected a foreign key violation, got {other:?}"),
    }

    // Soft delete.
    let mut s = author("soft@x");
    s.insert(db).await.unwrap();
    assert_eq!(s.delete(db).await.unwrap(), 1);
    assert!(
        Author::find(db, s.id).await.unwrap().is_none(),
        "a deleted row is not found"
    );
    assert_eq!(
        Author::query()
            .filter(Author::EMAIL.eq("soft@x"))
            .count(db)
            .await
            .unwrap(),
        0
    );
    let gone = Author::query().only_deleted().all(db).await.unwrap();
    assert_eq!(gone.len(), 1);
    assert!(gone[0].deleted_at.is_some());
    // The unique index covers live rows only, so the email is free again.
    let mut s2 = author("soft@x");
    s2.insert(db).await.unwrap();
    assert_eq!(
        Author::query()
            .with_deleted()
            .filter(Author::EMAIL.eq("soft@x"))
            .count(db)
            .await
            .unwrap(),
        2
    );
    s2.force_delete(db).await.unwrap();
    assert_eq!(s.restore(db).await.unwrap(), 1);
    assert!(Author::find(db, s.id).await.unwrap().is_some());
    // A set-based delete is soft too; force_delete is not.
    assert_eq!(
        Author::query()
            .filter(Author::EMAIL.like("m%"))
            .delete(db)
            .await
            .unwrap(),
        5
    );
    assert_eq!(
        Author::query()
            .with_deleted()
            .filter(Author::EMAIL.like("m%"))
            .count(db)
            .await
            .unwrap(),
        5
    );
    assert_eq!(
        Author::query()
            .with_deleted()
            .filter(Author::EMAIL.like("m%"))
            .force_delete(db)
            .await
            .unwrap(),
        5
    );
    // Cascade: removing an author removes their books.
    assert_eq!(a.force_delete(db).await.unwrap(), 1);
    assert_eq!(Book::query().count(db).await.unwrap(), 0);
}
