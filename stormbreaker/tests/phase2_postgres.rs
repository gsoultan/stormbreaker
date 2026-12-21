//! Phase 2 on PostgreSQL. Runs when STORMBREAKER_PG_URL is set; creates and
//! drops its own database beside the one the URL names.

#![cfg(feature = "postgres")]

#[path = "common.rs"]
mod common;

use common::*;
use stormbreaker::driver::postgres::PgDb;
use stormbreaker::migrate::{self, AutoOptions};
use stormbreaker::prelude::*;

async fn fresh(name: &str) -> Option<PgDb> {
    let url = std::env::var("STORMBREAKER_PG_URL").ok()?;
    let admin = PgDb::connect(&url).await.expect("connect");
    admin
        .execute(&format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"), &[])
        .await
        .unwrap();
    admin.execute(&format!("CREATE DATABASE {name}"), &[]).await.unwrap();
    admin.close().await;
    let base = url.rsplit_once('/').map(|(b, _)| b).unwrap_or(&url);
    Some(PgDb::connect(&format!("{base}/{name}")).await.expect("connect"))
}

#[tokio::test]
async fn phase2_behaviour() {
    let Some(db) = fresh("stormbreaker_phase2").await else {
        eprintln!("STORMBREAKER_PG_URL not set; skipping");
        return;
    };
    let plan = migrate::auto(&db, MODELS, AutoOptions::default()).await.unwrap();
    assert!(plan.sql().contains("WHERE deleted_at IS NULL"), "{}", plan.sql());
    let again = migrate::plan(&db, MODELS, &AutoOptions::default()).await.unwrap();
    assert!(
        again.is_empty(),
        "partial indexes and foreign keys read back as declared:\n{}",
        again.sql()
    );
    shared(&db).await;
}

#[tokio::test]
async fn skip_locked_claims_each_job_once() {
    let Some(db) = fresh("stormbreaker_locks").await else {
        return;
    };
    migrate::auto(&db, MODELS, AutoOptions::default()).await.unwrap();
    let mut jobs: Vec<Job> = (0..4)
        .map(|_| Job {
            id: 0,
            state: "ready".into(),
        })
        .collect();
    Job::insert_many(&mut jobs, &db).await.unwrap();

    let claim = || {
        Job::query()
            .filter(Job::STATE.eq("ready"))
            .order_by(Job::ID.asc())
            .limit(2)
            .for_update()
            .skip_locked()
    };
    let t1 = db.begin().await.unwrap();
    let t2 = db.begin().await.unwrap();
    let a = claim().all(&t1).await.unwrap();
    let b = claim().all(&t2).await.unwrap();
    assert_eq!(a.len(), 2);
    assert_eq!(b.len(), 2);
    assert!(
        a.iter().all(|x| b.iter().all(|y| x.id != y.id)),
        "the second worker skipped the first one's rows"
    );

    // NOWAIT fails at once on a held row instead of queueing behind it.
    let t3 = db.begin().await.unwrap();
    let held = Job::query()
        .filter(Job::ID.eq(a[0].id))
        .for_update()
        .no_wait()
        .all(&t3)
        .await;
    assert!(held.is_err(), "row is locked by t1");
    t3.rollback().await.unwrap();
    t1.commit().await.unwrap();
    t2.commit().await.unwrap();
}
