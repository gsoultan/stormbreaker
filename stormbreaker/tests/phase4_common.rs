//! Array columns, on every engine: native arrays on PostgreSQL, JSON
//! arrays on MySQL and SQLite.

#![allow(dead_code)]

use stormbreaker::migrate::{self, AutoOptions};
use stormbreaker::prelude::*;
use stormbreaker::schema::TableDef;

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "docs")]
pub struct Doc {
    #[storm(primary_key, auto_increment)]
    pub id: i64,
    pub name: String,
    pub tags: Vec<String>,
    pub scores: Vec<i32>,
    pub big: Vec<i64>,
    pub flags: Vec<bool>,
    pub weights: Vec<f64>,
    pub refs: Vec<uuid::Uuid>,
    pub maybe: Option<Vec<i16>>,
}

pub const MODELS: &[&TableDef] = &[Doc::TABLE];

fn doc(name: &str, tags: &[&str], scores: &[i32]) -> Doc {
    Doc {
        id: 0,
        name: name.into(),
        tags: tags.iter().map(|t| t.to_string()).collect(),
        scores: scores.to_vec(),
        big: vec![i64::MAX, -1],
        flags: vec![true, false],
        weights: vec![0.5, 2.25],
        refs: vec![uuid::Uuid::from_u128(7)],
        maybe: None,
    }
}

pub fn shared<DB: Database>(db: &DB)
where
    DB::Dialect: migrate::Introspect,
{
    migrate::auto(db, MODELS, AutoOptions::default()).unwrap();
    let again = migrate::plan(db, MODELS, &AutoOptions::default()).unwrap();
    assert!(
        again.is_empty(),
        "array columns read back as declared:\n{}",
        again.sql()
    );

    let mut a = doc("a", &["rust", "orm"], &[1, 2, 3]);
    let mut b = doc("b", &["go", "it's \"quoted\""], &[]);
    b.maybe = Some(vec![4, 5]);
    b.flags = vec![false];
    b.refs = vec![];
    a.insert(db).unwrap();
    b.insert(db).unwrap();

    // Round trips, empty arrays and NULL included.
    assert_eq!(Doc::get(db, a.id).unwrap(), a);
    assert_eq!(Doc::get(db, b.id).unwrap(), b);

    // Searches, each element type bound as its engine compares it.
    let names =
        |q: stormbreaker::Select<Doc>| -> Vec<String> { q.order_by(Doc::NAME.asc()).pluck(db, Doc::NAME).unwrap() };
    assert_eq!(names(Doc::query().filter(Doc::TAGS.contains("rust"))), ["a"]);
    assert_eq!(names(Doc::query().filter(Doc::TAGS.contains("it's \"quoted\""))), ["b"]);
    assert_eq!(names(Doc::query().filter(Doc::SCORES.contains(2))), ["a"]);
    assert_eq!(names(Doc::query().filter(Doc::BIG.contains(i64::MAX))), ["a", "b"]);
    assert_eq!(names(Doc::query().filter(Doc::FLAGS.contains(true))), ["a"]);
    assert_eq!(
        names(Doc::query().filter(Doc::REFS.contains(uuid::Uuid::from_u128(7)))),
        ["a"]
    );
    assert!(names(Doc::query().filter(Doc::SCORES.contains(9))).is_empty());
    assert_eq!(
        names(Doc::query().filter(Doc::TAGS.contains("go").or(Doc::SCORES.contains(1)))),
        ["a", "b"]
    );

    // Updates write whole arrays.
    Doc::query()
        .filter(Doc::NAME.eq("a"))
        .update(db, vec![Doc::TAGS.set(vec!["changed".to_string()])])
        .unwrap();
    assert_eq!(Doc::get(db, a.id).unwrap().tags, ["changed"]);
    let mut t = stormbreaker::Tracked::new(Doc::get(db, b.id).unwrap());
    t.maybe = None;
    t.save(db).unwrap();
    assert_eq!(Doc::get(db, b.id).unwrap().maybe, None);
}
