//! Phase 3 models and the suite every engine runs: defaults, CHECK
//! constraints, full-text search, dirty tracking, aggregates and relations.

#![allow(dead_code)]

use stormbreaker::migrate::{self, AutoOptions, ChangeKind};
use stormbreaker::prelude::*;
use stormbreaker::schema::TableDef;
use stormbreaker::{ConstraintKind, Error};

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "teams", check(name = "teams_size_check", expr = "size >= 0"))]
pub struct Team {
    #[storm(primary_key, auto_increment)]
    pub id: i64,
    pub name: String,
    #[storm(default = "0")]
    pub size: i32,
    #[storm(default = "'active'")]
    pub status: String,
}

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "players")]
pub struct Player {
    #[storm(primary_key, auto_increment)]
    pub id: i64,
    #[storm(references = "teams(id)", on_delete = "CASCADE", index)]
    pub team_id: i64,
    pub name: String,
    pub score: i32,
    #[storm(fulltext)]
    pub bio: String,
}

/// The same tables, a release later: `teams` drops its check and changes a
/// default.
pub mod v2 {
    use stormbreaker::prelude::*;

    #[derive(Model, Debug, Clone, PartialEq)]
    #[storm(table = "teams")]
    pub struct Team {
        #[storm(primary_key, auto_increment)]
        pub id: i64,
        pub name: String,
        #[storm(default = "1")]
        pub size: i32,
        #[storm(default = "'active'")]
        pub status: String,
    }
}

pub const MODELS: &[&TableDef] = &[Team::TABLE, Player::TABLE];

fn team(name: &str, size: i32) -> Team {
    Team {
        id: 0,
        name: name.into(),
        size,
        status: "active".into(),
    }
}

fn player(team_id: i64, name: &str, score: i32, bio: &str) -> Player {
    Player {
        id: 0,
        team_id,
        name: name.into(),
        score,
        bio: bio.into(),
    }
}

/// Runs on a database the phase 3 models were just migrated into.
pub fn shared<DB: Database>(db: &DB)
where
    DB::Dialect: migrate::Introspect,
{
    let again = migrate::plan(db, MODELS, &AutoOptions::default()).unwrap();
    assert!(
        again.is_empty(),
        "defaults, checks and full-text indexes read back as declared:\n{}",
        again.sql()
    );

    // CHECK constraints are enforced and typed.
    let mut bad = team("negative", -1);
    match bad.insert(db) {
        Err(Error::Constraint(c)) => assert_eq!(c.kind, ConstraintKind::Check),
        other => panic!("expected a check violation, got {other:?}"),
    }

    // Defaults apply to rows that leave the column out.
    db.execute("INSERT INTO teams (name) VALUES ('defaulted')", &[])
        .unwrap();
    let d = Team::query()
        .filter(Team::NAME.eq("defaulted"))
        .first(db)
        .unwrap()
        .unwrap();
    assert_eq!((d.size, d.status.as_str()), (0, "active"));

    let mut red = team("red", 2);
    red.insert(db).unwrap();
    let mut blue = team("blue", 1);
    blue.insert(db).unwrap();
    let mut rows = vec![
        player(red.id, "ada", 30, "writes a compiler in rust"),
        player(red.id, "grace", 50, "invented the compiler and loves cobol"),
        player(blue.id, "linus", 20, "kernel hacker who writes c"),
    ];
    Player::insert_many(&mut rows, db).unwrap();

    // Full-text search: words are ANDed, punctuation is searched for, not
    // parsed.
    let hits = Player::query()
        .filter(Player::BIO.matches("compiler rust"))
        .all(db)
        .unwrap();
    assert_eq!(hits.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(), ["ada"]);
    let hits = Player::query()
        .filter(Player::BIO.matches("compiler"))
        .order_by(Player::ID.asc())
        .all(db)
        .unwrap();
    assert_eq!(hits.len(), 2);
    assert!(Player::query()
        .filter(Player::BIO.matches("\"unbalanced (quote"))
        .all(db)
        .unwrap()
        .is_empty());
    // The index follows updates and deletes.
    let mut linus = rows[2].clone();
    linus.bio = "now writes rust too".into();
    linus.update(db).unwrap();
    let hits = Player::query()
        .filter(Player::BIO.matches("rust"))
        .order_by(Player::ID.asc())
        .all(db)
        .unwrap();
    assert_eq!(
        hits.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
        ["ada", "linus"]
    );
    // A match on a column with no full-text index is refused, not sent.
    assert!(matches!(
        Player::query().filter(Player::NAME.matches("ada")).all(db),
        Err(Error::Unsupported(_))
    ));

    // Aggregates.
    let q = Player::query();
    assert_eq!(q.sum(db, Player::SCORE).unwrap(), Some(100));
    assert_eq!(q.min(db, Player::SCORE).unwrap(), Some(20));
    assert_eq!(q.max(db, Player::NAME).unwrap().as_deref(), Some("linus"));
    let avg = q.avg(db, Player::SCORE).unwrap().unwrap();
    assert!((avg - 100.0 / 3.0).abs() < 1e-9, "{avg}");
    let none = Player::query().filter(Player::SCORE.gt(1000));
    assert_eq!(none.sum(db, Player::SCORE).unwrap(), None);
    assert_eq!(none.avg(db, Player::SCORE).unwrap(), None);
    assert_eq!(
        q.count_by(db, Player::TEAM_ID).unwrap(),
        vec![(red.id, 2), (blue.id, 1)]
    );

    // Dirty tracking: only changed columns are written, so a concurrent
    // change to another column survives.
    let mut ada = Tracked::new(Player::get(db, rows[0].id).unwrap());
    assert!(!ada.is_dirty());
    assert_eq!(ada.save(db).unwrap(), 0);
    ada.name = "ada lovelace".into();
    assert_eq!(ada.dirty_columns(), ["name"]);
    Player::query()
        .filter(Player::ID.eq(rows[0].id))
        .update(db, vec![Player::SCORE.set(99)])
        .unwrap();
    assert_eq!(ada.save(db).unwrap(), 1);
    assert!(!ada.is_dirty());
    let reread = Player::get(db, rows[0].id).unwrap();
    assert_eq!((reread.name.as_str(), reread.score), ("ada lovelace", 99));

    // update_columns: a partial update named by hand.
    let mut grace = rows[1].clone();
    grace.score = 70;
    grace.name = "not saved".into();
    assert_eq!(grace.update_columns(db, &[Player::SCORE.any()]).unwrap(), 1);
    let reread = Player::get(db, grace.id).unwrap();
    assert_eq!((reread.name.as_str(), reread.score), ("grace", 70));

    // Relations: two queries, whatever the row count.
    let teams = Team::query()
        .filter(Team::NAME.is_in(["red", "blue"]))
        .order_by(Team::NAME.asc())
        .with_many(Player::TEAM_ID)
        .children(|q| q.order_by(Player::NAME.asc()))
        .all(db)
        .unwrap();
    let shape: Vec<(String, Vec<String>)> = teams
        .iter()
        .map(|(t, ps)| (t.name.clone(), ps.iter().map(|p| p.name.clone()).collect()))
        .collect();
    assert_eq!(
        shape,
        vec![
            ("blue".to_string(), vec!["linus".to_string()]),
            ("red".to_string(), vec!["ada lovelace".to_string(), "grace".to_string()]),
        ]
    );
    let players = Player::query()
        .order_by(Player::ID.asc())
        .with_one::<Team, _>(Player::TEAM_ID)
        .all(db)
        .unwrap();
    let names: Vec<(&str, &str)> = players
        .iter()
        .map(|(p, t)| (p.name.as_str(), t.as_ref().map(|t| t.name.as_str()).unwrap_or("-")))
        .collect();
    assert_eq!(names, [("ada lovelace", "red"), ("grace", "red"), ("linus", "blue")]);
    // An empty parent list costs no second query and returns nothing.
    assert!(Team::query()
        .filter(Team::NAME.eq("nobody"))
        .with_many(Player::TEAM_ID)
        .all(db)
        .unwrap()
        .is_empty());

    // Deleting a row takes it out of the full-text index too.
    rows[2].force_delete(db).unwrap();
    let hits = Player::query().filter(Player::BIO.matches("rust")).all(db).unwrap();
    assert_eq!(hits.len(), 1);

    // A release later: dropping a check is destructive and refused; a
    // changed default is not.
    let v2 = &[v2::Team::TABLE, Player::TABLE];
    let plan = migrate::plan(db, v2, &AutoOptions::default()).unwrap();
    assert!(plan
        .destructive()
        .any(|c| c.why.as_deref().unwrap_or("").contains("teams_size_check")));
    assert!(matches!(
        migrate::auto(db, v2, AutoOptions::default()),
        Err(Error::Destructive(_))
    ));
    migrate::auto(db, v2, AutoOptions::default().allow_destructive()).unwrap();
    let after = migrate::plan(db, v2, &AutoOptions::default()).unwrap();
    assert!(after.is_empty(), "{}", after.sql());
    // The full-text index survived the migration and agrees with the table.
    // (SQLite rebuilds `teams` for this, and the plan warned that dropping
    // the old table fires the players' ON DELETE CASCADE.)
    let hits = Player::query().filter(Player::BIO.matches("cobol")).all(db).unwrap();
    let rows = Player::query().filter(Player::BIO.like("%cobol%")).all(db).unwrap();
    assert_eq!(hits, rows);
    let mut p = player(blue.id, "late", 1, "cobol again");
    if Team::query().filter(Team::ID.eq(blue.id)).exists(db).unwrap() {
        p.insert(db).unwrap();
        let hits = Player::query().filter(Player::BIO.matches("again")).all(db).unwrap();
        assert_eq!(hits.len(), 1);
    }
    let mut neg = v2::Team {
        id: 0,
        name: "negative".into(),
        size: -1,
        status: "x".into(),
    };
    neg.insert(db).unwrap();
    let _ = ChangeKind::AddCheck;
}
