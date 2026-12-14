//! The SQL each dialect is given, pinned as text.

use stormbreaker::prelude::*;

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "users")]
struct User {
    #[storm(primary_key, auto_increment)]
    id: i64,
    #[storm(unique, max_len = 255)]
    email: String,
    name: Option<String>,
    age: i32,
}

#[test]
fn table_definition_is_built_at_compile_time() {
    const T: &stormbreaker::schema::TableDef = User::TABLE;
    assert_eq!(T.name, "users");
    assert_eq!(T.columns.len(), 4);
    assert!(T.columns[0].primary_key && T.columns[0].auto_increment);
    assert_eq!(T.columns[1].ty, stormbreaker::schema::ColumnType::Varchar(255));
    assert!(T.columns[2].nullable);
    assert!(!T.columns[3].nullable);
}

#[test]
fn select_per_dialect() {
    let q = User::query()
        .filter(User::EMAIL.eq("a@b.c").or(User::AGE.gt(30)))
        .filter(User::NAME.is_not_null())
        .order_by(User::ID.desc())
        .limit(10)
        .offset(20);
    let (pg, args) = q.to_sql::<Postgres>();
    assert_eq!(
        pg,
        "SELECT \"id\", \"email\", \"name\", \"age\" FROM \"users\" WHERE ((\"email\" = $1 OR \"age\" > $2) AND \"name\" IS NOT NULL) ORDER BY \"id\" DESC LIMIT $3 OFFSET $4"
    );
    assert_eq!(args.len(), 4);
    let (my, _) = q.to_sql::<MySql>();
    assert_eq!(
        my,
        "SELECT `id`, `email`, `name`, `age` FROM `users` WHERE ((`email` = ? OR `age` > ?) AND `name` IS NOT NULL) ORDER BY `id` DESC LIMIT ? OFFSET ?"
    );
    let (lite, _) = User::query().offset(5).to_sql::<Sqlite>();
    assert_eq!(
        lite,
        "SELECT \"id\", \"email\", \"name\", \"age\" FROM \"users\" LIMIT -1 OFFSET ?1"
    );
}

#[test]
fn equality_with_none_is_is_null() {
    let (sql, args) = User::query().filter(User::NAME.eq(None)).to_sql::<Postgres>();
    assert!(sql.ends_with("WHERE \"name\" IS NULL"), "{sql}");
    assert!(args.is_empty());
    let (sql, args) = User::query()
        .filter(User::NAME.eq(Some("x".to_string())))
        .to_sql::<Postgres>();
    assert!(sql.ends_with("WHERE \"name\" = $1"), "{sql}");
    assert_eq!(args.len(), 1);
}

#[test]
fn in_lists_and_empty_lists() {
    let (sql, args) = User::query().filter(User::ID.is_in([1i64, 2, 3])).to_sql::<Postgres>();
    assert!(sql.ends_with("WHERE \"id\" IN ($1, $2, $3)"), "{sql}");
    assert_eq!(args.len(), 3);
    let (sql, _) = User::query()
        .filter(User::ID.is_in(Vec::<i64>::new()))
        .to_sql::<Postgres>();
    assert!(sql.ends_with("WHERE 1 = 0"), "{sql}");
    let (sql, _) = User::query()
        .filter(User::ID.not_in(Vec::<i64>::new()))
        .to_sql::<Postgres>();
    assert!(sql.ends_with("WHERE 1 = 1"), "{sql}");
}

#[test]
fn values_are_bound_never_spliced() {
    let evil = "x'; DROP TABLE users; --";
    let (sql, args) = User::query().filter(User::EMAIL.eq(evil)).to_sql::<Postgres>();
    assert!(!sql.contains("DROP"));
    assert_eq!(args, vec![stormbreaker::Value::Text(evil.into())]);
}

#[test]
fn one_shape_is_compiled_once() {
    #[derive(Model)]
    struct Shape {
        #[storm(primary_key)]
        id: i64,
    }
    let before = stormbreaker::cache::compiled_shapes_of::<Shape>();
    for n in 0..100i64 {
        let _ = Shape::query().filter(Shape::ID.eq(n)).to_sql::<Postgres>();
    }
    assert_eq!(stormbreaker::cache::compiled_shapes_of::<Shape>(), before + 1);
    // A different list length is a different statement text, so a new shape.
    let _ = Shape::query().filter(Shape::ID.is_in([1i64, 2])).to_sql::<Postgres>();
    let _ = Shape::query()
        .filter(Shape::ID.is_in([1i64, 2, 3]))
        .to_sql::<Postgres>();
    assert_eq!(stormbreaker::cache::compiled_shapes_of::<Shape>(), before + 3);
}
