//! The async API on PostgreSQL. Runs when STORMBREAKER_PG_URL is set;
//! creates and drops its own database beside the one the URL names.

#![cfg(all(feature = "postgres", feature = "kinetio"))]

#[path = "async_common.rs"]
mod common;

use stormbreaker::driver::postgres::{AsyncPgDb, PgDb};
use stormbreaker::migrate::{self, AutoOptions};
use stormbreaker::prelude::*;

/// A fresh database with the models migrated (blocking, as at start-up),
/// and its URL.
fn fresh(name: &str) -> Option<String> {
    let url = std::env::var("STORMBREAKER_PG_URL").ok()?;
    let admin = PgDb::connect(&url).expect("connect");
    admin
        .execute(&format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"), &[])
        .unwrap();
    admin.execute(&format!("CREATE DATABASE {name}"), &[]).unwrap();
    admin.close();
    let base = url.rsplit_once('/').map(|(b, _)| b).unwrap_or(&url);
    let url = format!("{base}/{name}");
    let db = PgDb::connect(&url).expect("connect");
    migrate::auto(&db, common::MODELS, AutoOptions::default()).unwrap();
    db.close();
    Some(url)
}

#[test]
fn async_behaviour() {
    let Some(url) = fresh("stormbreaker_async") else {
        eprintln!("STORMBREAKER_PG_URL not set; skipping");
        return;
    };
    kinetio::block_on(async move {
        let db = AsyncPgDb::connect(&url).await.expect("connect");
        common::shared(&db).await;
        db.close();
    });
}
