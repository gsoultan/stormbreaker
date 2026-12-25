//! End to end on MySQL or MariaDB. Runs when STORMBREAKER_MYSQL_URL is set,
//! e.g. `mysql://sb:sb@localhost/sb`; it creates and drops its own database
//! beside the one the URL names.

#![cfg(feature = "mysql")]

use stormbreaker::driver::mysql::MySqlDb;
use stormbreaker::migrate::{self, AutoOptions, ChangeKind};
use stormbreaker::prelude::*;
use stormbreaker::{ConstraintKind, Error};

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "users")]
#[storm(index(name = "users_age_name", columns("age", "name")))]
struct User {
    #[storm(primary_key, auto_increment)]
    id: i64,
    #[storm(unique, max_len = 255)]
    email: String,
    name: Option<String>,
    age: i32,
    rank: i16,
    active: bool,
    score: f64,
    ratio: f32,
    avatar: Option<Vec<u8>>,
}

mod v1 {
    use super::*;
    #[derive(Model, Debug)]
    #[storm(table = "people")]
    pub struct Person {
        #[storm(primary_key, auto_increment)]
        pub id: i32,
        pub name: String,
        pub nickname: Option<String>,
        pub age: i32,
    }
}

mod v2 {
    use super::*;
    #[derive(Model, Debug)]
    #[storm(table = "people")]
    pub struct Person {
        #[storm(primary_key, auto_increment)]
        pub id: i32,
        #[storm(renamed_from = "name")]
        pub full_name: String,
        pub age: i64,
        #[storm(default = "'none'")]
        pub email: String,
    }
}

fn connect() -> Option<MySqlDb> {
    let url = std::env::var("STORMBREAKER_MYSQL_URL").ok()?;
    let admin = MySqlDb::connect(&url).expect("connect");
    admin.execute("DROP DATABASE IF EXISTS stormbreaker_e2e", &[]).unwrap();
    admin.execute("CREATE DATABASE stormbreaker_e2e", &[]).unwrap();
    admin.close();
    let (path, opts) = url.split_once('?').map_or((url.as_str(), ""), |(p, o)| (p, o));
    let base = path.rsplit_once('/').map(|(b, _)| b).unwrap_or(path);
    let sep = if opts.is_empty() { "" } else { "?" };
    Some(MySqlDb::connect(&format!("{base}/stormbreaker_e2e{sep}{opts}")).expect("connect"))
}

// One test, so the steps share the database in order.
#[test]
fn mysql_end_to_end() {
    let Some(db) = connect() else {
        eprintln!("STORMBREAKER_MYSQL_URL not set; skipping");
        return;
    };

    // Schema from nothing, then nothing more to do.
    migrate::auto(&db, &[User::TABLE], AutoOptions::default()).unwrap();
    let again = migrate::plan(&db, &[User::TABLE], &AutoOptions::default()).unwrap();
    assert!(again.is_empty(), "{}", again.sql());

    // CRUD with every mapped type, NULLs included.
    let mut a = User {
        id: 0,
        email: "a@x".into(),
        name: None,
        age: 30,
        rank: 2,
        active: true,
        score: 2.5,
        ratio: 0.5,
        avatar: Some(vec![0, 255]),
    };
    a.insert(&db).unwrap();
    assert!(a.id > 0);
    assert_eq!(User::get(&db, a.id).unwrap(), a);
    a.name = Some("Ada".into());
    a.avatar = None;
    a.update(&db).unwrap();
    assert_eq!(User::get(&db, a.id).unwrap(), a);

    let mut b = a.clone();
    b.email = "b@x".into();
    b.age = 40;
    b.insert(&db).unwrap();
    let q = User::query()
        .filter(User::AGE.ge(35).or(User::NAME.eq(None)))
        .order_by(User::ID.asc());
    assert_eq!(q.all(&db).unwrap(), vec![b.clone()]);
    assert_eq!(
        User::query().filter(User::ID.is_in([a.id, b.id])).count(&db).unwrap(),
        2
    );

    match b.clone().insert(&db) {
        Err(Error::Constraint(e)) => {
            assert_eq!(e.kind, ConstraintKind::Unique);
            assert_eq!(e.constraint.as_deref(), Some("users_email_key"));
        }
        other => panic!("expected a unique violation, got {other:?}"),
    }

    // Transactions.
    let tx = db.begin().unwrap();
    User::query().filter(User::ID.eq(b.id)).delete(&tx).unwrap();
    tx.rollback().unwrap();
    assert!(User::find(&db, b.id).unwrap().is_some());

    // Migrations: rename + widen + add with default is safe; dropping is not.
    migrate::auto(&db, &[User::TABLE, v1::Person::TABLE], AutoOptions::default()).unwrap();
    v1::Person {
        id: 0,
        name: "Ada".into(),
        nickname: None,
        age: 36,
    }
    .insert(&db)
    .unwrap();

    let err = migrate::auto(&db, &[User::TABLE, v2::Person::TABLE], AutoOptions::default()).unwrap_err();
    let Error::Destructive(e) = err else {
        panic!("expected a refusal")
    };
    assert_eq!(e.refused.len(), 1, "{e}");
    assert_eq!(e.refused[0].kind, ChangeKind::DropColumn);
    assert_eq!(v1::Person::query().count(&db).unwrap(), 1, "nothing applied");

    let plan = migrate::auto(
        &db,
        &[User::TABLE, v2::Person::TABLE],
        AutoOptions::default().allow_destructive(),
    )
    .unwrap();
    let kinds: Vec<_> = plan.changes.iter().map(|c| c.kind).collect();
    assert_eq!(
        kinds,
        [
            ChangeKind::RenameColumn,
            ChangeKind::AddColumn,
            ChangeKind::AlterColumn,
            ChangeKind::DropColumn
        ]
    );
    let p = v2::Person::query().first(&db).unwrap().unwrap();
    assert_eq!((p.full_name.as_str(), p.age, p.email.as_str()), ("Ada", 36, "none"));
    let again = migrate::plan(&db, &[User::TABLE, v2::Person::TABLE], &AutoOptions::default()).unwrap();
    assert!(again.is_empty(), "{}", again.sql());

    // Concurrent migrators: the advisory lock serialises them, and the
    // ones that waited find nothing left to do.
    db.execute("DROP TABLE people", &[]).unwrap();
    let mut handles = Vec::new();
    for _ in 0..4 {
        let db = db.clone();
        handles.push(std::thread::spawn(move || {
            migrate::auto(&db, &[User::TABLE, v2::Person::TABLE], AutoOptions::default())
        }));
    }
    let mut applied = 0;
    for h in handles {
        let plan = h.join().unwrap().unwrap();
        if !plan.is_empty() {
            applied += 1;
        }
    }
    assert_eq!(applied, 1, "exactly one migrator created the table");
}
