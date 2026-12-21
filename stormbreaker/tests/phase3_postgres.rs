//! Phase 3 on PostgreSQL. Runs when STORMBREAKER_PG_URL is set; creates and
//! drops its own database beside the one the URL names.

#![cfg(feature = "postgres")]

#[path = "phase3_common.rs"]
mod common;

use common::*;
use stormbreaker::driver::postgres::PgDb;
use stormbreaker::migrate::{self, AutoOptions, ChangeKind};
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
fn phase3_behaviour() {
    let Some(db) = fresh("stormbreaker_phase3") else {
        eprintln!("STORMBREAKER_PG_URL not set; skipping");
        return;
    };
    let plan = migrate::auto(&db, MODELS, AutoOptions::default()).unwrap();
    let sql = plan.sql();
    assert!(sql.contains("USING GIN (to_tsvector('simple', \"bio\"))"), "{sql}");
    assert!(
        sql.contains("CONSTRAINT \"teams_size_check\" CHECK (size >= 0)"),
        "{sql}"
    );
    shared(&db);
}

#[test]
fn defaults_and_checks_alter_in_place() {
    let Some(db) = fresh("stormbreaker_phase3_alter") else {
        return;
    };
    migrate::auto(&db, MODELS, AutoOptions::default()).unwrap();
    let plan = migrate::plan(&db, &[v2::Team::TABLE, Player::TABLE], &AutoOptions::default()).unwrap();
    let kinds: Vec<_> = plan.changes.iter().map(|c| (c.kind, c.destructive)).collect();
    assert_eq!(
        kinds,
        [(ChangeKind::DropCheck, true), (ChangeKind::AlterColumn, false)],
        "{}",
        plan.sql()
    );
    assert!(
        plan.sql().contains("ALTER COLUMN \"size\" SET DEFAULT 1"),
        "{}",
        plan.sql()
    );
}
