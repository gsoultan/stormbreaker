//! Array columns on SQLite.

#![cfg(feature = "sqlite")]

#[path = "phase4_common.rs"]
mod common;

use stormbreaker::driver::sqlite::SqliteDb;
use stormbreaker::prelude::*;

#[test]
fn arrays() {
    common::shared(&SqliteDb::memory().unwrap());
}

#[test]
fn contains_sql_per_dialect() {
    use common::Doc;
    let q = Doc::query().filter(Doc::TAGS.contains("x"));
    let (pg, _) = q.to_sql::<Postgres>().unwrap();
    assert!(pg.ends_with("WHERE $1 = ANY (\"tags\")"), "{pg}");
    let (my, my_args) = q.to_sql::<MySql>().unwrap();
    assert!(my.ends_with("WHERE JSON_CONTAINS(`tags`, ?)"), "{my}");
    assert_eq!(my_args, [stormbreaker::Value::Text("\"x\"".into())]);
    let (lite, _) = q.to_sql::<Sqlite>().unwrap();
    assert!(
        lite.ends_with("WHERE EXISTS (SELECT 1 FROM json_each(\"tags\") WHERE value = ?1)"),
        "{lite}"
    );
}
