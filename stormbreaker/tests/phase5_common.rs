//! What mimir-server's schema needs from storm, on every engine: composite
//! primary keys, indexes in descending order, partial indexes, index
//! methods and generated columns.

#![allow(dead_code)]

use stormbreaker::migrate::{self, AutoOptions};
use stormbreaker::prelude::*;
use stormbreaker::schema::TableDef;

/// A composite key, an index with descending columns and a partial one.
#[derive(Model, Debug, Clone, PartialEq)]
#[storm(
    table = "memberships",
    index(
        name = "ix_memberships_team_joined",
        columns("team_id", "joined DESC", "user_id DESC")
    ),
    index(name = "ix_memberships_admins", columns("user_id"), predicate = "role > 1")
)]
pub struct Membership {
    #[storm(primary_key, max_len = 40)]
    pub team_id: String,
    #[storm(primary_key, max_len = 40)]
    pub user_id: String,
    pub role: i32,
    pub joined: i64,
}

/// A column the database computes, which writes leave out, and an index
/// with a method (BRIN on PostgreSQL; the default elsewhere). Each engine
/// prints a generated expression back its own way (MariaDB reads `length`
/// as `octet_length`), so the expression is one they all print alike.
#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "notes", index(name = "ix_notes_at", columns("at"), using = "brin"))]
pub struct Note {
    #[storm(primary_key, auto_increment)]
    pub id: i64,
    pub body: String,
    pub at: i64,
    #[storm(generated = "at * 2")]
    pub twice: Option<i64>,
}

pub const MODELS: &[&TableDef] = &[Membership::TABLE, Note::TABLE];

fn member(team: &str, user: &str, role: i32, joined: i64) -> Membership {
    Membership {
        team_id: team.into(),
        user_id: user.into(),
        role,
        joined,
    }
}

pub fn shared<DB: Database>(db: &DB)
where
    DB::Dialect: migrate::Introspect,
{
    migrate::auto(db, MODELS, AutoOptions::default()).unwrap();
    let again = migrate::plan(db, MODELS, &AutoOptions::default()).unwrap();
    assert!(again.is_empty(), "the schema reads back as declared:\n{}", again.sql());

    // A composite key: rows with one part in common are separate rows, and
    // the same key twice is refused.
    let mut a = member("t1", "u1", 2, 10);
    let mut b = member("t1", "u2", 1, 20);
    let mut c = member("t2", "u1", 1, 30);
    a.insert(db).unwrap();
    b.insert(db).unwrap();
    c.insert(db).unwrap();
    let mut dup = member("t1", "u1", 1, 40);
    let err = dup.insert(db).unwrap_err();
    assert!(
        matches!(err, stormbreaker::Error::Constraint(ref e) if e.kind == stormbreaker::ConstraintKind::Unique),
        "{err:?}"
    );
    let team1 = Membership::query()
        .filter(Membership::TEAM_ID.eq("t1"))
        .order_by(Membership::JOINED.desc())
        .all(db)
        .unwrap();
    assert_eq!(team1, vec![b.clone(), a.clone()]);
    // CRUD by key needs a one-column key; the rows are reached by query.
    assert!(matches!(a.update(db), Err(stormbreaker::Error::Unsupported(_))));
    assert!(matches!(a.delete(db), Err(stormbreaker::Error::Unsupported(_))));
    let n = Membership::query()
        .filter(Membership::TEAM_ID.eq("t1").and(Membership::USER_ID.eq("u2")))
        .update(db, vec![Membership::ROLE.set(3)])
        .unwrap();
    assert_eq!(n, 1);
    let admins = Membership::query()
        .filter(Membership::ROLE.gt(1))
        .order_by(Membership::JOINED.asc())
        .all(db)
        .unwrap();
    assert_eq!(admins.len(), 2);
    assert_eq!(admins[1].user_id, "u2");

    // A generated column: the insert leaves it out, the database fills it,
    // and an update recomputes it.
    let mut n1 = Note {
        id: 0,
        body: "hello".into(),
        at: 5,
        twice: Some(999),
    };
    n1.insert(db).unwrap();
    let got = Note::query().filter(Note::ID.eq(n1.id)).first(db).unwrap().unwrap();
    assert_eq!(got.twice, Some(10));
    let mut got = got;
    got.at = 6;
    got.twice = Some(1);
    got.update(db).unwrap();
    let got = Note::query().filter(Note::ID.eq(n1.id)).first(db).unwrap().unwrap();
    assert_eq!(got.twice, Some(12));
    let mut many = vec![
        Note {
            id: 0,
            body: "a".into(),
            at: 7,
            twice: None,
        },
        Note {
            id: 0,
            body: "b".into(),
            at: 8,
            twice: None,
        },
    ];
    Note::insert_many(&mut many, db).unwrap();
    let twice: Vec<Option<i64>> = Note::query()
        .order_by(Note::AT.asc())
        .all(db)
        .unwrap()
        .into_iter()
        .map(|n| n.twice)
        .collect();
    assert_eq!(twice, vec![Some(12), Some(14), Some(16)]);
}

fn opts() -> AutoOptions {
    AutoOptions {
        declared_only: true,
        ..AutoOptions::default()
    }
}

/// Changing what a generated column computes makes it again: its values are
/// derived, so nothing is lost. Turning it into a plain column is
/// destructive.
pub fn regenerate<DB: Database>(db: &DB)
where
    DB::Dialect: migrate::Introspect,
{
    #[derive(Model, Debug, Clone, PartialEq)]
    #[storm(table = "notes", index(name = "ix_notes_at", columns("at"), using = "brin"))]
    struct Changed {
        #[storm(primary_key, auto_increment)]
        id: i64,
        body: String,
        at: i64,
        #[storm(generated = "at * 3")]
        twice: Option<i64>,
    }
    let plan = migrate::plan(db, &[Changed::TABLE], &opts()).unwrap();
    assert!(!plan.is_empty());
    assert_eq!(plan.destructive().count(), 0, "{}", plan.sql());
    migrate::auto(db, &[Changed::TABLE], opts()).unwrap();
    let rows = Changed::query().order_by(Changed::AT.asc()).all(db).unwrap();
    assert_eq!(
        rows.iter().map(|r| r.twice).collect::<Vec<_>>(),
        vec![Some(18), Some(21), Some(24)]
    );
    let again = migrate::plan(db, &[Changed::TABLE], &opts()).unwrap();
    assert!(again.is_empty(), "{}", again.sql());

    #[derive(Model, Debug, Clone, PartialEq)]
    #[storm(table = "notes", index(name = "ix_notes_at", columns("at"), using = "brin"))]
    struct Plain {
        #[storm(primary_key, auto_increment)]
        id: i64,
        body: String,
        at: i64,
        twice: Option<i64>,
    }
    let plan = migrate::plan(db, &[Plain::TABLE], &opts()).unwrap();
    assert!(plan.destructive().count() > 0, "{}", plan.sql());
}
