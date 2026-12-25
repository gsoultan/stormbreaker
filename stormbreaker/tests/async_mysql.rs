//! The async API on MySQL and MariaDB. Runs when STORMBREAKER_MYSQL_URL is set;
//! creates and drops its own database beside the one the URL names.

#![cfg(all(feature = "mysql", feature = "kinetio"))]

#[path = "async_common.rs"]
mod common;

use stormbreaker::driver::mysql::{AsyncMySqlDb, MySqlDb};
use stormbreaker::migrate::{self, AutoOptions};
use stormbreaker::prelude::*;

/// A fresh database with the models migrated (blocking, as at start-up),
/// and its URL.
fn fresh(name: &str) -> Option<String> {
    let url = std::env::var("STORMBREAKER_MYSQL_URL").ok()?;
    let admin = MySqlDb::connect(&url).expect("connect");
    admin.execute(&format!("DROP DATABASE IF EXISTS {name}"), &[]).unwrap();
    admin.execute(&format!("CREATE DATABASE {name}"), &[]).unwrap();
    admin.close();
    // Keep the URL's options (after `?`) on the new database's URL.
    let (path, opts) = url.split_once('?').map_or((url.as_str(), ""), |(p, o)| (p, o));
    let base = path.rsplit_once('/').map(|(b, _)| b).unwrap_or(path);
    let sep = if opts.is_empty() { "" } else { "?" };
    let url = format!("{base}/{name}{sep}{opts}");
    let db = MySqlDb::connect(&url).expect("connect");
    migrate::auto(&db, common::MODELS, AutoOptions::default()).unwrap();
    db.close();
    Some(url)
}

#[test]
fn async_behaviour() {
    let Some(url) = fresh("stormbreaker_async") else {
        eprintln!("STORMBREAKER_MYSQL_URL not set; skipping");
        return;
    };
    kinetio::block_on(async move {
        let db = AsyncMySqlDb::connect(&url).await.expect("connect");
        common::shared(&db).await;
        db.close();
    });
}
