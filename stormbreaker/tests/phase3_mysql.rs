//! Phase 3 on MySQL. Runs when STORMBREAKER_MYSQL_URL is set; creates and
//! drops its own database beside the one the URL names.

#![cfg(feature = "mysql")]

#[path = "phase3_common.rs"]
mod common;

use common::*;
use stormbreaker::driver::mysql::MySqlDb;
use stormbreaker::migrate::{self, AutoOptions, ChangeKind};
use stormbreaker::prelude::*;

fn fresh(name: &str) -> Option<MySqlDb> {
    let url = std::env::var("STORMBREAKER_MYSQL_URL").ok()?;
    let admin = MySqlDb::connect(&url).expect("connect");
    admin.execute(&format!("DROP DATABASE IF EXISTS {name}"), &[]).unwrap();
    admin.execute(&format!("CREATE DATABASE {name}"), &[]).unwrap();
    admin.close();
    // Keep the URL's options (after `?`) on the new database's URL.
    let (path, opts) = url.split_once('?').map_or((url.as_str(), ""), |(p, o)| (p, o));
    let base = path.rsplit_once('/').map(|(b, _)| b).unwrap_or(path);
    let sep = if opts.is_empty() { "" } else { "?" };
    Some(MySqlDb::connect(&format!("{base}/{name}{sep}{opts}")).expect("connect"))
}

#[test]
fn phase3_behaviour() {
    let Some(db) = fresh("stormbreaker_phase3") else {
        eprintln!("STORMBREAKER_MYSQL_URL not set; skipping");
        return;
    };
    let plan = migrate::auto(&db, MODELS, AutoOptions::default()).unwrap();
    let sql = plan.sql();
    assert!(
        sql.contains("CREATE FULLTEXT INDEX `players_bio_fts` ON `players` (`bio`)"),
        "{sql}"
    );
    assert!(sql.contains("CONSTRAINT `teams_size_check` CHECK (size >= 0)"), "{sql}");
    let again = migrate::plan(&db, MODELS, &AutoOptions::default()).unwrap();
    assert!(again.is_empty(), "reads back as declared:\n{}", again.sql());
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
        plan.sql().contains("ALTER COLUMN `size` SET DEFAULT 1"),
        "{}",
        plan.sql()
    );
}
