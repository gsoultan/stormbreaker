//! Composite keys, ordered, partial and typed indexes and generated columns on PostgreSQL. Runs when STORMBREAKER_PG_URL is set; creates and
//! drops its own database beside the one the URL names.

#![cfg(feature = "postgres")]

#[path = "phase5_common.rs"]
mod common;

use common::*;
use stormbreaker::driver::postgres::PgDb;
use stormbreaker::prelude::*;

fn fresh(name: &str) -> Option<PgDb> {
    let url = std::env::var("STORMBREAKER_PG_URL").ok()?;
    let admin = PgDb::connect(&url).expect("connect");
    admin
        .execute(&format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"), &[])
        .unwrap();
    admin.execute(&format!("CREATE DATABASE {name}"), &[]).unwrap();
    admin.close();
    let base = url.rsplit_once('/').map(|(b, _)| b).unwrap_or(&url);
    Some(PgDb::connect(&format!("{base}/{name}")).expect("connect"))
}

#[test]
fn keys_indexes_and_generated_columns() {
    let Some(db) = fresh("stormbreaker_phase5") else {
        eprintln!("STORMBREAKER_PG_URL not set; skipping");
        return;
    };
    shared(&db);
    regenerate(&db);
}

/// A search column as mimir-server keeps one: a generated `tsvector` behind a
/// GIN index.
#[derive(Model, Debug, Clone, PartialEq)]
#[storm(
    table = "passages",
    index(name = "ix_passages_search", columns("search"), using = "gin")
)]
struct Passage {
    #[storm(primary_key, auto_increment)]
    id: i64,
    text: String,
    #[storm(generated = "to_tsvector('english'::regconfig, text)")]
    search: stormbreaker::TsVector,
}

#[test]
fn generated_tsvector_with_a_gin_index() {
    use stormbreaker::migrate::{self, AutoOptions};
    let Some(db) = fresh("stormbreaker_phase5_tsvector") else {
        eprintln!("STORMBREAKER_PG_URL not set; skipping");
        return;
    };
    migrate::auto(&db, &[Passage::TABLE], AutoOptions::default()).unwrap();
    let again = migrate::plan(&db, &[Passage::TABLE], &AutoOptions::default()).unwrap();
    assert!(again.is_empty(), "{}", again.sql());
    let mut p = Passage {
        id: 0,
        text: "The cats were running".into(),
        search: stormbreaker::TsVector::default(),
    };
    p.insert(&db).unwrap();
    let got = Passage::query().first(&db).unwrap().unwrap();
    assert_eq!(got.search.0, "'cat':2 'run':4");
}
