//! Composite keys, ordered, partial and typed indexes and generated
//! columns on SQLite.

#![cfg(feature = "sqlite")]

#[path = "phase5_common.rs"]
mod common;

use stormbreaker::driver::sqlite::SqliteDb;
use stormbreaker::prelude::*;

#[test]
fn keys_indexes_and_generated_columns() {
    let db = SqliteDb::memory().unwrap();
    common::shared(&db);
    common::regenerate(&db);
}

#[test]
fn ddl_per_dialect() {
    use stormbreaker::dialect::Dialect;
    let t = common::Membership::TABLE.to_table();
    let ix = t
        .indexes
        .iter()
        .find(|i| i.name == "ix_memberships_team_joined")
        .unwrap();
    assert_eq!(
        Postgres::create_index("memberships", ix),
        "CREATE INDEX \"ix_memberships_team_joined\" ON \"memberships\" (\"team_id\", \"joined\" DESC, \"user_id\" DESC)"
    );
    let notes = common::Note::TABLE.to_table();
    let brin = notes.indexes.iter().find(|i| i.name == "ix_notes_at").unwrap();
    assert_eq!(
        Postgres::create_index("notes", brin),
        "CREATE INDEX \"ix_notes_at\" ON \"notes\" USING brin (\"at\")"
    );
    assert_eq!(
        MySql::create_index("notes", brin),
        "CREATE INDEX `ix_notes_at` ON `notes` (`at`)"
    );
}
