//! Phase 3b on PostgreSQL. Runs when STORMBREAKER_PG_URL is set; creates and
//! drops its own database beside the one the URL names.

#![cfg(feature = "postgres")]

#[path = "phase3b_common.rs"]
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
fn phase3b_behaviour() {
    let Some(db) = fresh("stormbreaker_phase3b") else {
        eprintln!("STORMBREAKER_PG_URL not set; skipping");
        return;
    };
    shared(&db);
    // copy_from inside a transaction is undone by its rollback.
    let tx = db.begin().unwrap();
    City::copy_from(
        &[City {
            id: 0,
            name: "Temp".into(),
        }],
        &tx,
    )
    .unwrap();
    assert_eq!(City::query().filter(City::NAME.eq("Temp")).count(&tx).unwrap(), 1);
    tx.rollback().unwrap();
    assert_eq!(City::query().filter(City::NAME.eq("Temp")).count(&db).unwrap(), 0);
}
