//! Phase 3 on SQLite.

#![cfg(feature = "sqlite")]

#[path = "phase3_common.rs"]
mod common;

use common::*;
use stormbreaker::driver::sqlite::SqliteDb;
use stormbreaker::migrate::{self, AutoOptions, ChangeKind};
use stormbreaker::prelude::*;

#[test]
fn phase3_behaviour() {
    let db = SqliteDb::memory().unwrap();
    migrate::auto(&db, MODELS, AutoOptions::default()).unwrap();
    shared(&db);
}

#[test]
fn full_text_is_an_fts5_table_kept_by_triggers() {
    let db = SqliteDb::memory().unwrap();
    let plan = migrate::auto(&db, MODELS, AutoOptions::default()).unwrap();
    let sql = plan.sql();
    assert!(
        sql.contains("CREATE VIRTUAL TABLE \"players_bio_fts\" USING fts5(\"bio\", content='players')"),
        "{sql}"
    );
    assert!(sql.contains("AFTER UPDATE ON \"players\""), "{sql}");
    // The FTS5 table and its shadow tables are not model tables, so a plan
    // that knows only the models does not offer to drop them.
    let again = migrate::plan(&db, MODELS, &AutoOptions::default()).unwrap();
    assert!(again.is_empty(), "{}", again.sql());
}

#[test]
fn changing_a_check_rebuilds_the_table() {
    let db = SqliteDb::memory().unwrap();
    migrate::auto(&db, MODELS, AutoOptions::default()).unwrap();
    let plan = migrate::plan(&db, &[v2::Team::TABLE, Player::TABLE], &AutoOptions::default()).unwrap();
    assert_eq!(plan.changes.len(), 1, "{}", plan.sql());
    assert_eq!(plan.changes[0].kind, ChangeKind::RebuildTable);
    assert!(plan.changes[0].destructive);
}
