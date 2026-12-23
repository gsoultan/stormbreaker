//! Phase 3b models and the suite every engine runs: copy_from, joins,
//! projections and raw SQL.

#![allow(dead_code)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use stormbreaker::hooks::{Hooked, Kind, Outcome, Statement, StatementHooks};
use stormbreaker::migrate::{self, AutoOptions};
use stormbreaker::prelude::*;
use stormbreaker::schema::TableDef;
use stormbreaker::{sql, Error};

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "cities")]
pub struct City {
    #[storm(primary_key, auto_increment)]
    pub id: i64,
    pub name: String,
}

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "people")]
pub struct Person {
    #[storm(primary_key, auto_increment)]
    pub id: i64,
    pub name: String,
    pub age: i32,
    #[storm(references = "cities(id)")]
    pub city_id: Option<i64>,
    #[storm(fulltext)]
    pub about: String,
}

pub const MODELS: &[&TableDef] = &[City::TABLE, Person::TABLE];

#[derive(Default)]
struct Copies(AtomicUsize);

impl StatementHooks for Copies {
    fn after(&self, s: &Statement<'_>, _o: &Outcome) {
        if s.kind == Kind::Copy {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
}

fn person(name: &str, age: i32, city: Option<i64>, about: &str) -> Person {
    Person {
        id: 0,
        name: name.into(),
        age,
        city_id: city,
        about: about.into(),
    }
}

/// Runs on a fresh database.
pub fn shared<DB: Database + Clone>(db: &DB)
where
    DB::Dialect: migrate::Introspect,
{
    migrate::auto(db, MODELS, AutoOptions::default()).unwrap();

    // copy_from: one bulk load, seen by statement hooks as one Copy.
    let copies = Arc::new(Copies::default());
    let hooked = Hooked::new(db.clone(), copies.clone());
    let cities: Vec<City> = ["Oslo", "Lima", "Pune"]
        .iter()
        .map(|n| City {
            id: 0,
            name: n.to_string(),
        })
        .collect();
    assert_eq!(City::copy_from(&cities, &hooked).unwrap(), 3);
    assert_eq!(copies.0.load(Ordering::SeqCst), 1);
    let ids = City::query().order_by(City::NAME.asc()).pluck(db, City::ID).unwrap();
    let (lima, oslo, pune) = (ids[0], ids[1], ids[2]);
    let many: Vec<Person> = (0..2500)
        .map(|i| {
            person(
                &format!("p{i:04}"),
                i % 90,
                Some([oslo, lima][i as usize % 2]),
                "filler",
            )
        })
        .chain([
            person("ada", 36, Some(oslo), "writes compilers in rust"),
            person("nomad", 41, None, "no fixed city, writes rust"),
        ])
        .collect();
    assert_eq!(Person::copy_from(&many, db).unwrap(), 2502);
    assert_eq!(Person::query().count(db).unwrap(), 2502);
    // A NULL survives the copy.
    let nomad = Person::query()
        .filter(Person::NAME.eq("nomad"))
        .first(db)
        .unwrap()
        .unwrap();
    assert_eq!(nomad.city_id, None);
    // A row of the wrong width is refused before anything is sent.
    assert!(matches!(
        db.copy_from("cities", &["name"], &[vec![]]),
        Err(Error::Unsupported(_))
    ));

    // Projections.
    let names: Vec<String> = Person::query()
        .filter(Person::AGE.gt(35))
        .filter(Person::NAME.like("p%").not())
        .order_by(Person::NAME.asc())
        .pluck(db, Person::NAME)
        .unwrap();
    assert_eq!(names, ["ada", "nomad"]);
    let pairs: Vec<(String, i32, Option<i64>)> = Person::query()
        .filter(Person::NAME.is_in(["ada", "nomad"]))
        .order_by(Person::NAME.asc())
        .project(db, (Person::NAME, Person::AGE, Person::CITY_ID))
        .unwrap();
    assert_eq!(
        pairs,
        [("ada".to_string(), 36, Some(oslo)), ("nomad".to_string(), 41, None)]
    );

    // Inner join: filters on both sides, order on both, limit bound.
    let rows = Person::query()
        .filter(Person::AGE.ge(36))
        .filter(Person::ABOUT.matches("rust"))
        .join((Person::CITY_ID, City::ID))
        .filter_other(City::NAME.eq("Oslo"))
        .order_by_other(City::NAME.asc())
        .all(db)
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!((rows[0].0.name.as_str(), rows[0].1.name.as_str()), ("ada", "Oslo"));
    let first = Person::query()
        .order_by(Person::NAME.asc())
        .limit(1)
        .join((Person::CITY_ID, City::ID))
        .all(db)
        .unwrap();
    assert_eq!(first[0].0.name, "ada");

    // Left join keeps the person with no city, and a condition on the
    // other side narrows the match without dropping rows.
    let rows = Person::query()
        .filter(Person::NAME.is_in(["ada", "nomad"]))
        .order_by(Person::NAME.asc())
        .left_join((Person::CITY_ID, City::ID))
        .all(db)
        .unwrap();
    let shape: Vec<(&str, Option<&str>)> = rows
        .iter()
        .map(|(p, c)| (p.name.as_str(), c.as_ref().map(|c| c.name.as_str())))
        .collect();
    assert_eq!(shape, [("ada", Some("Oslo")), ("nomad", None)]);
    let rows = Person::query()
        .filter(Person::NAME.eq("ada"))
        .left_join((Person::CITY_ID, City::ID))
        .filter_other(City::NAME.eq("Lima"))
        .all(db)
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].1.is_none());

    // Raw SQL: values bound, placeholders written per dialect.
    let counts: Vec<(String, i64)> = sql!(
        "SELECT c.name, COUNT(p.id) FROM cities c LEFT JOIN people p ON p.city_id = c.id \
         WHERE c.name <> {} GROUP BY c.name HAVING COUNT(p.id) >= {} ORDER BY c.name",
        "Nowhere",
        0i64
    )
    .query_as(db)
    .unwrap();
    assert_eq!(
        counts,
        [
            ("Lima".to_string(), 1250),
            ("Oslo".to_string(), 1251),
            ("Pune".to_string(), 0)
        ]
    );
    let tricky = "Robert'); DROP TABLE people; --";
    let found: Vec<(i64,)> = sql!("SELECT COUNT(*) FROM people WHERE name = {}", tricky)
        .query_as(db)
        .unwrap();
    assert_eq!(found, [(0,)]);
    let pune_people = sql!(
        "SELECT id, name, age, city_id, about FROM people WHERE city_id = {}",
        pune
    )
    .models::<Person, _>(db)
    .unwrap();
    assert!(pune_people.is_empty());
    let n = sql!("UPDATE people SET age = age + {} WHERE name = {}", 1, "ada")
        .execute(db)
        .unwrap();
    assert_eq!(n, 1);
    assert!(matches!(
        sql!("SELECT 1, 2").query_as::<(i64,), _>(db),
        Err(Error::Unsupported(_))
    ));
}
