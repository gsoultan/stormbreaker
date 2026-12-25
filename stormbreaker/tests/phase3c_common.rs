//! Phase 3c models and the suite every engine runs: grouping with HAVING,
//! unions and many-to-many.

#![allow(dead_code)]

use stormbreaker::migrate::{self, AutoOptions};
use stormbreaker::prelude::*;
use stormbreaker::schema::TableDef;
use stormbreaker::Aggregate;

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "items")]
pub struct Item {
    #[storm(primary_key, auto_increment)]
    pub id: i64,
    pub name: String,
    pub kind: String,
    pub price: i32,
    pub weight: f64,
    #[storm(soft_delete)]
    pub deleted_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "labels")]
pub struct Label {
    #[storm(primary_key, auto_increment)]
    pub id: i64,
    pub name: String,
}

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "item_labels")]
#[storm(index(name = "item_labels_pair", columns("item_id", "label_id"), unique))]
pub struct ItemLabel {
    #[storm(primary_key, auto_increment)]
    pub id: i64,
    #[storm(references = "items(id)")]
    pub item_id: i64,
    #[storm(references = "labels(id)")]
    pub label_id: i64,
}

pub const MODELS: &[&TableDef] = &[Item::TABLE, Label::TABLE, ItemLabel::TABLE];

fn item(name: &str, kind: &str, price: i32, weight: f64) -> Item {
    Item {
        id: 0,
        name: name.into(),
        kind: kind.into(),
        price,
        weight,
        deleted_at: None,
    }
}

pub fn shared<DB: Database>(db: &DB)
where
    DB::Dialect: migrate::Introspect,
{
    migrate::auto(db, MODELS, AutoOptions::default()).unwrap();
    let mut items = vec![
        item("apple", "fruit", 3, 0.2),
        item("pear", "fruit", 4, 0.25),
        item("plum", "fruit", 2, 0.1),
        item("kale", "veg", 5, 0.3),
        item("leek", "veg", 6, 0.4),
        item("salt", "spice", 1, 0.05),
        item("ghost", "spice", 100, 1.0),
    ];
    Item::insert_many(&mut items, db).unwrap();
    // A soft-deleted row is left out of every group.
    Item::query().filter(Item::NAME.eq("ghost")).delete(db).unwrap();

    // Grouped aggregates, with and without HAVING.
    let counts = Item::query().group_by(Item::KIND).count(db).unwrap();
    assert_eq!(
        counts,
        [
            ("fruit".to_string(), 3),
            ("spice".to_string(), 1),
            ("veg".to_string(), 2)
        ]
    );
    let busy = Item::query()
        .group_by(Item::KIND)
        .having(Aggregate::count().ge(2))
        .having(Aggregate::sum(Item::PRICE).gt(8))
        .sum(db, Item::PRICE)
        .unwrap();
    assert_eq!(busy, [("fruit".to_string(), Some(9)), ("veg".to_string(), Some(11))]);
    let heavy = Item::query()
        .filter(Item::PRICE.lt(100))
        .group_by(Item::KIND)
        .having(Aggregate::avg(Item::WEIGHT).gt(0.2))
        .avg(db, Item::WEIGHT)
        .unwrap();
    assert_eq!(heavy.len(), 1);
    assert_eq!(heavy[0].0, "veg");
    assert!((heavy[0].1.unwrap() - 0.35).abs() < 1e-9);
    let top = Item::query()
        .group_by(Item::KIND)
        .having(Aggregate::max(Item::PRICE).ge(2))
        .limit(1)
        .max(db, Item::PRICE)
        .unwrap();
    assert_eq!(top, [("fruit".to_string(), Some(4))]);
    let cheapest = Item::query().group_by(Item::KIND).min(db, Item::PRICE).unwrap();
    assert_eq!(cheapest[1], ("spice".to_string(), Some(1)));

    // Unions: each side keeps its own filter, order and limit.
    let both = Item::query()
        .filter(Item::KIND.eq("veg"))
        .union(Item::query().filter(Item::PRICE.le(2)))
        .union(Item::query().filter(Item::NAME.eq("kale")))
        .order_by(Item::NAME.asc())
        .all(db)
        .unwrap();
    let names: Vec<&str> = both.iter().map(|i| i.name.as_str()).collect();
    assert_eq!(names, ["kale", "leek", "plum", "salt"]);
    let all = Item::query()
        .filter(Item::KIND.eq("veg"))
        .union_all(Item::query().filter(Item::NAME.eq("kale")))
        .count(db)
        .unwrap();
    assert_eq!(all, 3);
    let cheapest_each = Item::query()
        .filter(Item::KIND.eq("fruit"))
        .order_by(Item::PRICE.asc())
        .limit(1)
        .union_all(
            Item::query()
                .filter(Item::KIND.eq("veg"))
                .order_by(Item::PRICE.asc())
                .limit(1),
        )
        .order_by(Item::PRICE.desc())
        .limit(5)
        .offset(0)
        .all(db)
        .unwrap();
    let names: Vec<&str> = cheapest_each.iter().map(|i| i.name.as_str()).collect();
    assert_eq!(names, ["kale", "plum"]);

    // Many-to-many through item_labels.
    let mut labels = vec![
        Label {
            id: 0,
            name: "red".into(),
        },
        Label {
            id: 0,
            name: "green".into(),
        },
        Label {
            id: 0,
            name: "sale".into(),
        },
    ];
    Label::insert_many(&mut labels, db).unwrap();
    let id = |n: &str| items.iter().find(|i| i.name == n).unwrap().id;
    let (red, green, sale) = (labels[0].id, labels[1].id, labels[2].id);
    let mut links: Vec<ItemLabel> = [
        ("apple", red),
        ("apple", sale),
        ("plum", red),
        ("kale", green),
        ("kale", sale),
        ("leek", green),
    ]
    .iter()
    .map(|(n, l)| ItemLabel {
        id: 0,
        item_id: id(n),
        label_id: *l,
    })
    .collect();
    ItemLabel::insert_many(&mut links, db).unwrap();
    let tagged = Item::query()
        .filter(Item::KIND.ne("spice"))
        .order_by(Item::NAME.asc())
        .with_many_through(ItemLabel::ITEM_ID, ItemLabel::LABEL_ID, Label::ID)
        .children(|q| q.order_by(Label::NAME.asc()))
        .all(db)
        .unwrap();
    let shape: Vec<(&str, Vec<&str>)> = tagged
        .iter()
        .map(|(i, ls)| (i.name.as_str(), ls.iter().map(|l| l.name.as_str()).collect()))
        .collect();
    assert_eq!(
        shape,
        [
            ("apple", vec!["red", "sale"]),
            ("kale", vec!["green", "sale"]),
            ("leek", vec!["green"]),
            ("pear", vec![]),
            ("plum", vec!["red"]),
        ]
    );
    // And the other way, with the children narrowed.
    let by_label = Label::query()
        .order_by(Label::NAME.asc())
        .with_many_through(ItemLabel::LABEL_ID, ItemLabel::ITEM_ID, Item::ID)
        .children(|q| q.filter(Item::KIND.eq("fruit")).order_by(Item::NAME.asc()))
        .all(db)
        .unwrap();
    let shape: Vec<(&str, usize)> = by_label.iter().map(|(l, is)| (l.name.as_str(), is.len())).collect();
    assert_eq!(shape, [("green", 0), ("red", 2), ("sale", 1)]);
}
