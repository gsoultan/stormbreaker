//! End to end on an in-memory SQLite database.

#![cfg(feature = "sqlite")]

use stormbreaker::driver::sqlite::SqliteDb;
use stormbreaker::migrate::{self, AutoOptions, ChangeKind, Object};
use stormbreaker::prelude::*;
use stormbreaker::{ConstraintKind, Error};

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "users")]
struct User {
    #[storm(primary_key, auto_increment)]
    id: i64,
    #[storm(unique, max_len = 255)]
    email: String,
    name: Option<String>,
    age: i32,
    active: bool,
    score: f64,
    avatar: Option<Vec<u8>>,
}

fn user(email: &str, age: i32) -> User {
    User {
        id: 0,
        email: email.into(),
        name: None,
        age,
        active: true,
        score: 1.5,
        avatar: None,
    }
}

async fn db() -> SqliteDb {
    let db = SqliteDb::memory().await.unwrap();
    migrate::auto(&db, &[User::TABLE], AutoOptions::default())
        .await
        .unwrap();
    db
}

#[tokio::test]
async fn crud_round_trip() {
    let db = db().await;
    let mut a = user("a@example.com", 30);
    a.name = Some("Ada".into());
    a.avatar = Some(vec![1, 2, 3]);
    a.insert(&db).await.unwrap();
    assert!(a.id > 0, "generated key written back");

    let got = User::get(&db, a.id).await.unwrap();
    assert_eq!(got, a);

    a.age = 31;
    a.active = false;
    assert_eq!(a.update(&db).await.unwrap(), 1);
    assert_eq!(User::get(&db, a.id).await.unwrap(), a);

    assert_eq!(a.delete(&db).await.unwrap(), 1);
    assert!(User::find(&db, a.id).await.unwrap().is_none());
    assert!(matches!(User::get(&db, a.id).await, Err(Error::NotFound)));
}

#[tokio::test]
async fn queries() {
    let db = db().await;
    for (i, e) in ["a@x", "b@x", "c@x", "d@y"].iter().enumerate() {
        user(e, 20 + i as i32).insert(&db).await.unwrap();
    }
    let xs = User::query()
        .filter(User::EMAIL.like("%@x"))
        .order_by(User::AGE.desc())
        .all(&db)
        .await
        .unwrap();
    assert_eq!(
        xs.iter().map(|u| u.email.as_str()).collect::<Vec<_>>(),
        ["c@x", "b@x", "a@x"]
    );

    assert_eq!(
        User::query()
            .filter(User::AGE.between(21, 22))
            .count(&db)
            .await
            .unwrap(),
        2
    );
    assert_eq!(User::query().count(&db).await.unwrap(), 4);
    let page = User::query()
        .order_by(User::ID.asc())
        .limit(2)
        .offset(1)
        .all(&db)
        .await
        .unwrap();
    assert_eq!(
        page.iter().map(|u| u.email.as_str()).collect::<Vec<_>>(),
        ["b@x", "c@x"]
    );
    assert!(User::query()
        .filter(User::EMAIL.eq("nobody"))
        .first(&db)
        .await
        .unwrap()
        .is_none());
    assert!(User::query().filter(User::NAME.eq(None)).exists(&db).await.unwrap());

    let n = User::query()
        .filter(User::EMAIL.like("%@x"))
        .update(&db, vec![User::NAME.set(Some("x".to_string()))])
        .await
        .unwrap();
    assert_eq!(n, 3);
    assert_eq!(
        User::query().filter(User::NAME.is_not_null()).count(&db).await.unwrap(),
        3
    );

    assert!(
        matches!(User::query().delete(&db).await, Err(Error::Unsupported(_))),
        "no unfiltered delete"
    );
    assert_eq!(User::query().filter(User::AGE.ge(22)).delete(&db).await.unwrap(), 2);
    assert_eq!(User::query().delete_all(&db).await.unwrap(), 2);
}

#[tokio::test]
async fn unique_violation_is_a_constraint_error() {
    let db = db().await;
    user("dup@x", 1).insert(&db).await.unwrap();
    match user("dup@x", 2).insert(&db).await {
        Err(Error::Constraint(e)) => assert_eq!(e.kind, ConstraintKind::Unique),
        other => panic!("expected a unique violation, got {other:?}"),
    }
}

#[tokio::test]
async fn transactions_commit_and_roll_back() {
    let db = db().await;
    let tx = db.begin().await.unwrap();
    user("t1@x", 1).insert(&tx).await.unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(User::query().count(&db).await.unwrap(), 0);

    let tx = db.begin().await.unwrap();
    user("t2@x", 1).insert(&tx).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(User::query().count(&db).await.unwrap(), 1);
}

#[tokio::test]
async fn migrating_twice_is_a_no_op() {
    let db = db().await;
    let plan = migrate::plan(&db, &[User::TABLE], &AutoOptions::default())
        .await
        .unwrap();
    assert!(plan.is_empty(), "{}", plan.sql());
}

mod v1 {
    use super::*;
    #[derive(Model, Debug)]
    #[storm(table = "people")]
    pub struct Person {
        #[storm(primary_key, auto_increment)]
        pub id: i64,
        pub name: String,
        pub nickname: Option<String>,
        pub age: Option<String>,
    }
}

mod v2 {
    use super::*;
    /// v1 with `name` renamed, `nickname` dropped, `age` retyped, and an
    /// index and a column added.
    #[derive(Model, Debug)]
    #[storm(table = "people")]
    pub struct Person {
        #[storm(primary_key, auto_increment)]
        pub id: i64,
        #[storm(renamed_from = "name", index)]
        pub full_name: String,
        pub age: Option<i64>,
        pub email: Option<String>,
    }
}

mod v2_keep {
    use super::*;
    /// v2 without the destructive part: nothing dropped, nothing retyped.
    #[derive(Model, Debug)]
    #[storm(table = "people")]
    pub struct Person {
        #[storm(primary_key, auto_increment)]
        pub id: i64,
        #[storm(renamed_from = "name", index)]
        pub full_name: String,
        pub nickname: Option<String>,
        pub age: Option<String>,
        pub email: Option<String>,
    }
}

#[tokio::test]
async fn a_dropped_column_refuses_the_whole_plan() {
    let db = SqliteDb::memory().await.unwrap();
    migrate::auto(&db, &[v1::Person::TABLE], AutoOptions::default())
        .await
        .unwrap();
    let mut p = v1::Person {
        id: 0,
        name: "Ada".into(),
        nickname: Some("A".into()),
        age: Some("36".into()),
    };
    p.insert(&db).await.unwrap();

    let err = migrate::auto(&db, &[v2::Person::TABLE], AutoOptions::default())
        .await
        .unwrap_err();
    let Error::Destructive(e) = err else {
        panic!("expected a refusal, got {err}")
    };
    assert!(
        e.refused
            .iter()
            .any(|c| c.why.as_deref().unwrap_or("").contains("drops column people.nickname")),
        "{e}"
    );
    // Refused means nothing at all was applied, the rename included.
    let still_v1 = v1::Person::get(&db, p.id).await.unwrap();
    assert_eq!(still_v1.nickname.as_deref(), Some("A"));
}

#[tokio::test]
async fn safe_steps_apply_and_keep_data() {
    let db = SqliteDb::memory().await.unwrap();
    migrate::auto(&db, &[v1::Person::TABLE], AutoOptions::default())
        .await
        .unwrap();
    let mut p = v1::Person {
        id: 0,
        name: "Ada".into(),
        nickname: None,
        age: None,
    };
    p.insert(&db).await.unwrap();

    let plan = migrate::auto(&db, &[v2_keep::Person::TABLE], AutoOptions::default())
        .await
        .unwrap();
    let kinds: Vec<_> = plan.changes.iter().map(|c| c.kind).collect();
    assert_eq!(
        kinds,
        [ChangeKind::RenameColumn, ChangeKind::AddColumn, ChangeKind::CreateIndex]
    );
    assert_eq!(v2_keep::Person::get(&db, p.id).await.unwrap().full_name, "Ada");
    let again = migrate::plan(&db, &[v2_keep::Person::TABLE], &AutoOptions::default())
        .await
        .unwrap();
    assert!(again.is_empty(), "{}", again.sql());
}

#[tokio::test]
async fn an_allowed_rebuild_keeps_the_rows() {
    let db = SqliteDb::memory().await.unwrap();
    migrate::auto(&db, &[v1::Person::TABLE], AutoOptions::default())
        .await
        .unwrap();
    let mut p = v1::Person {
        id: 0,
        name: "Ada".into(),
        nickname: Some("A".into()),
        age: Some("36".into()),
    };
    p.insert(&db).await.unwrap();

    let plan = migrate::auto(&db, &[v2::Person::TABLE], AutoOptions::default().allow_destructive())
        .await
        .unwrap();
    assert_eq!(plan.changes.len(), 1);
    assert_eq!(plan.changes[0].kind, ChangeKind::RebuildTable);

    let got = v2::Person::get(&db, p.id).await.unwrap();
    assert_eq!(got.full_name, "Ada", "renamed column copied from its old name");
    assert_eq!(got.age, Some(36), "text '36' converted by SQLite's affinity");
    assert_eq!(got.email, None);
    // The index the model declares exists after the rebuild.
    let again = migrate::plan(&db, &[v2::Person::TABLE], &AutoOptions::default())
        .await
        .unwrap();
    assert!(again.is_empty(), "{}", again.sql());
    // The key sequence survived: the next insert does not reuse an id.
    let mut q = v2::Person {
        id: 0,
        full_name: "Bob".into(),
        age: None,
        email: None,
    };
    q.insert(&db).await.unwrap();
    assert!(q.id > p.id);
}

#[tokio::test]
async fn accept_lets_through_only_what_it_names() {
    let db = SqliteDb::memory().await.unwrap();
    migrate::auto(&db, &[v2::Person::TABLE], AutoOptions::default())
        .await
        .unwrap();
    // Drop the model's index only: accepted by object kind.
    mod no_index {
        use super::*;
        #[derive(Model)]
        #[storm(table = "people")]
        pub struct Person {
            #[storm(primary_key, auto_increment)]
            pub id: i64,
            pub full_name: String,
            pub age: Option<i64>,
            pub email: Option<String>,
        }
    }
    let err = migrate::auto(&db, &[no_index::Person::TABLE], AutoOptions::default())
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Destructive(_)));
    let plan = migrate::auto(
        &db,
        &[no_index::Person::TABLE],
        AutoOptions::default().accept(|c| c.object == Object::Index),
    )
    .await
    .unwrap();
    assert_eq!(plan.changes[0].kind, ChangeKind::DropIndex);
}

#[tokio::test]
async fn a_tightened_column_with_nulls_fails_and_rolls_back() {
    let db = SqliteDb::memory().await.unwrap();
    migrate::auto(&db, &[v1::Person::TABLE], AutoOptions::default())
        .await
        .unwrap();
    v1::Person {
        id: 0,
        name: "Ada".into(),
        nickname: None,
        age: None,
    }
    .insert(&db)
    .await
    .unwrap();
    mod strict {
        use super::*;
        #[derive(Model)]
        #[storm(table = "people")]
        pub struct Person {
            #[storm(primary_key, auto_increment)]
            pub id: i64,
            pub name: String,
            pub nickname: String,
            pub age: Option<String>,
        }
    }
    let err = migrate::auto(
        &db,
        &[strict::Person::TABLE],
        AutoOptions::default().allow_destructive(),
    )
    .await;
    assert!(err.is_err(), "copying a NULL into NOT NULL fails");
    // The failed rebuild left the table as it was.
    assert_eq!(v1::Person::query().count(&db).await.unwrap(), 1);
    assert!(migrate::plan(&db, &[v1::Person::TABLE], &AutoOptions::default())
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn undeclared_tables_need_permission_to_drop() {
    let db = db().await;
    let err = migrate::auto(&db, &[], AutoOptions::default()).await.unwrap_err();
    assert!(matches!(err, Error::Destructive(_)));
    assert!(migrate::auto(&db, &[], AutoOptions::default().declared_only())
        .await
        .unwrap()
        .is_empty());
}
