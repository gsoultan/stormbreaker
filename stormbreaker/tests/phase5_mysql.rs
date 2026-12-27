//! Composite keys, ordered, partial and typed indexes and generated columns on MySQL. Runs when STORMBREAKER_MYSQL_URL is set; creates and
//! drops its own database beside the one the URL names.

#![cfg(feature = "mysql")]

#[path = "phase5_common.rs"]
mod common;

use common::*;
use stormbreaker::driver::mysql::MySqlDb;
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
fn keys_indexes_and_generated_columns() {
    let Some(db) = fresh("stormbreaker_phase5") else {
        eprintln!("STORMBREAKER_MYSQL_URL not set; skipping");
        return;
    };
    shared(&db);
    regenerate(&db);
}
