//! Phase 3b on SQLite.

#![cfg(feature = "sqlite")]

#[path = "phase3b_common.rs"]
mod common;

use common::*;
use stormbreaker::driver::sqlite::SqliteDb;
use stormbreaker::prelude::*;

#[test]
fn phase3b_behaviour() {
    let db = SqliteDb::memory().unwrap();
    shared(&db);
}

#[test]
fn join_sql_aliases_both_tables() {
    let (sql, args) = Person::query()
        .filter(Person::AGE.gt(1))
        .join((Person::CITY_ID, City::ID))
        .filter_other(City::NAME.eq("Oslo"))
        .to_sql::<Sqlite>()
        .unwrap();
    assert_eq!(
        sql,
        "SELECT \"t0\".\"id\", \"t0\".\"name\", \"t0\".\"age\", \"t0\".\"city_id\", \"t0\".\"about\", \
         \"t1\".\"id\", \"t1\".\"name\" FROM \"people\" AS \"t0\" JOIN \"cities\" AS \"t1\" \
         ON \"t0\".\"city_id\" = \"t1\".\"id\" AND \"t1\".\"name\" = ?1 WHERE \"t0\".\"age\" > ?2"
    );
    assert_eq!(args.len(), 2);
}
