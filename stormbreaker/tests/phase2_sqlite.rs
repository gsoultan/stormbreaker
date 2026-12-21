//! Phase 2 on SQLite: types, hooks, upsert, soft delete, foreign keys.

#![cfg(feature = "sqlite")]

#[path = "common.rs"]
mod common;

use std::sync::atomic::Ordering;

use common::*;
use stormbreaker::driver::sqlite::SqliteDb;
use stormbreaker::hooks::Hooked;
use stormbreaker::migrate::{self, AutoOptions};
use stormbreaker::prelude::*;

async fn db() -> SqliteDb {
    let db = SqliteDb::memory().await.unwrap();
    migrate::auto(&db, MODELS, AutoOptions::default()).await.unwrap();
    db
}

#[tokio::test]
async fn phase2_behaviour() {
    let db = db().await;
    let plan = migrate::plan(&db, MODELS, &AutoOptions::default()).await.unwrap();
    assert!(
        plan.is_empty(),
        "partial indexes and foreign keys read back as declared:\n{}",
        plan.sql()
    );
    shared(&db).await;
}

#[tokio::test]
async fn statement_hooks_see_everything_and_can_refuse() {
    let c = counter();
    let db = Hooked::new(db().await, c.clone());
    author("h@x").insert(&db).await.unwrap();
    Author::query().count(&db).await.unwrap();
    assert_eq!(
        c.queries.load(Ordering::SeqCst),
        2,
        "insert ... RETURNING and the count"
    );

    let tx = db.begin().await.unwrap();
    Author::query()
        .filter(Author::EMAIL.eq("h@x"))
        .delete(&tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        c.executes.load(Ordering::SeqCst),
        1,
        "statements in a transaction are seen"
    );

    c.read_only.store(true, Ordering::SeqCst);
    assert!(author("ro@x").insert(&db).await.is_err());
    c.read_only.store(false, Ordering::SeqCst);
    assert_eq!(
        Author::query()
            .filter(Author::EMAIL.eq("ro@x"))
            .count(&db)
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn row_locks_are_refused_on_sqlite() {
    let db = db().await;
    let err = Job::query().for_update().skip_locked().all(&db).await.unwrap_err();
    assert!(matches!(err, stormbreaker::Error::Unsupported(_)), "{err}");
}

#[tokio::test]
async fn adding_a_foreign_key_rebuilds_and_keeps_rows() {
    mod before {
        use stormbreaker::prelude::*;
        #[derive(Model)]
        #[storm(table = "books")]
        pub struct Book {
            #[storm(primary_key, auto_increment)]
            pub id: i64,
            pub author_id: i64,
            pub title: String,
        }
    }
    let db = SqliteDb::memory().await.unwrap();
    migrate::auto(&db, &[Author::TABLE, before::Book::TABLE], AutoOptions::default())
        .await
        .unwrap();
    let mut a = author("fk@x");
    a.insert(&db).await.unwrap();
    before::Book {
        id: 0,
        author_id: a.id,
        title: "kept".into(),
    }
    .insert(&db)
    .await
    .unwrap();

    let plan = migrate::auto(&db, &[Author::TABLE, Book::TABLE, Audit::TABLE], AutoOptions::default())
        .await
        .unwrap();
    assert!(
        plan.changes.iter().any(|c| c.kind == migrate::ChangeKind::RebuildTable),
        "{}",
        plan.sql()
    );
    assert_eq!(Book::query().all(&db).await.unwrap()[0].title, "kept");
    assert!(migrate::plan(
        &db,
        &[Author::TABLE, Book::TABLE, Audit::TABLE],
        &AutoOptions::default().declared_only()
    )
    .await
    .unwrap()
    .is_empty());
}
