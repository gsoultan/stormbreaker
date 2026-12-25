//! Phase 2 on MySQL. Runs when STORMBREAKER_MYSQL_URL is set; creates and
//! drops its own database beside the one the URL names.

#![cfg(feature = "mysql")]

#[path = "common.rs"]
mod common;

use common::*;
use stormbreaker::driver::mysql::MySqlDb;
use stormbreaker::migrate::{self, AutoOptions};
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
fn phase2_behaviour() {
    let Some(db) = fresh("stormbreaker_phase2") else {
        eprintln!("STORMBREAKER_MYSQL_URL not set; skipping");
        return;
    };
    let plan = migrate::auto(&db, MODELS, AutoOptions::default()).unwrap();
    // No partial indexes on MySQL: the unique index covers deleted rows too.
    assert!(!plan.sql().contains("WHERE"), "{}", plan.sql());
    let again = migrate::plan(&db, MODELS, &AutoOptions::default()).unwrap();
    assert!(
        again.is_empty(),
        "indexes and foreign keys read back as declared:\n{}",
        again.sql()
    );
    shared(&db);
}

#[test]
fn skip_locked_claims_each_job_once() {
    let Some(db) = fresh("stormbreaker_locks") else {
        return;
    };
    migrate::auto(&db, MODELS, AutoOptions::default()).unwrap();
    let mut jobs: Vec<Job> = (0..4)
        .map(|_| Job {
            id: 0,
            state: "ready".into(),
        })
        .collect();
    Job::insert_many(&mut jobs, &db).unwrap();

    let claim = || {
        Job::query()
            .filter(Job::STATE.eq("ready"))
            .order_by(Job::ID.asc())
            .limit(2)
            .for_update()
            .skip_locked()
    };
    let t1 = db.begin().unwrap();
    let t2 = db.begin().unwrap();
    let a = claim().all(&t1).unwrap();
    let b = claim().all(&t2).unwrap();
    assert_eq!(a.len(), 2);
    assert_eq!(b.len(), 2);
    assert!(
        a.iter().all(|x| b.iter().all(|y| x.id != y.id)),
        "the second worker skipped the first one's rows"
    );

    // NOWAIT fails at once on a held row instead of queueing behind it.
    let t3 = db.begin().unwrap();
    let held = Job::query().filter(Job::ID.eq(a[0].id)).for_update().no_wait().all(&t3);
    assert!(held.is_err(), "row is locked by t1");
    t3.rollback().unwrap();
    t1.commit().unwrap();
    t2.commit().unwrap();
}
