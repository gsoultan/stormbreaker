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
    let (pg, args) = q.to_sql::<Postgres>().unwrap();
    assert_eq!(
        pg,
        "SELECT \"id\", \"email\", \"name\", \"age\" FROM \"users\" WHERE ((\"email\" = $1 OR \"age\" > $2) AND \"name\" IS NOT NULL) ORDER BY \"id\" DESC LIMIT $3 OFFSET $4"
    );
    assert_eq!(args.len(), 4);
    let (my, _) = q.to_sql::<MySql>().unwrap();
    assert_eq!(
        my,
        "SELECT `id`, `email`, `name`, `age` FROM `users` WHERE ((`email` = ? OR `age` > ?) AND `name` IS NOT NULL) ORDER BY `id` DESC LIMIT ? OFFSET ?"
    );
    let (lite, _) = User::query().offset(5).to_sql::<Sqlite>().unwrap();
    assert_eq!(
        lite,
        "SELECT \"id\", \"email\", \"name\", \"age\" FROM \"users\" LIMIT -1 OFFSET ?1"
    );
}

#[test]
fn equality_with_none_is_is_null() {
    let (sql, args) = User::query().filter(User::NAME.eq(None)).to_sql::<Postgres>().unwrap();
    assert!(sql.ends_with("WHERE \"name\" IS NULL"), "{sql}");
    assert!(args.is_empty());
    let (sql, args) = User::query()
        .filter(User::NAME.eq(Some("x".to_string())))
        .to_sql::<Postgres>()
        .unwrap();
    assert!(sql.ends_with("WHERE \"name\" = $1"), "{sql}");
    assert_eq!(args.len(), 1);
}

#[test]
fn in_lists_and_empty_lists() {
    let (sql, args) = User::query()
        .filter(User::ID.is_in([1i64, 2, 3]))
        .to_sql::<Postgres>()
        .unwrap();
    assert!(sql.ends_with("WHERE \"id\" IN ($1, $2, $3)"), "{sql}");
    assert_eq!(args.len(), 3);
    let (sql, _) = User::query()
        .filter(User::ID.is_in(Vec::<i64>::new()))
        .to_sql::<Postgres>()
        .unwrap();
    assert!(sql.ends_with("WHERE 1 = 0"), "{sql}");
    let (sql, _) = User::query()
        .filter(User::ID.not_in(Vec::<i64>::new()))
        .to_sql::<Postgres>()
        .unwrap();
    assert!(sql.ends_with("WHERE 1 = 1"), "{sql}");
}

#[test]
fn values_are_bound_never_spliced() {
    let evil = "x'; DROP TABLE users; --";
    let (sql, args) = User::query().filter(User::EMAIL.eq(evil)).to_sql::<Postgres>().unwrap();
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
        let _ = Shape::query().filter(Shape::ID.eq(n)).to_sql::<Postgres>().unwrap();
    }
    assert_eq!(stormbreaker::cache::compiled_shapes_of::<Shape>(), before + 1);
    // A different list length is a different statement text, so a new shape.
    let _ = Shape::query()
        .filter(Shape::ID.is_in([1i64, 2]))
        .to_sql::<Postgres>()
        .unwrap();
    let _ = Shape::query()
        .filter(Shape::ID.is_in([1i64, 2, 3]))
        .to_sql::<Postgres>()
        .unwrap();
    assert_eq!(stormbreaker::cache::compiled_shapes_of::<Shape>(), before + 3);
}

#[derive(Model)]
#[storm(table = "notes")]
struct Note {
    #[storm(primary_key, auto_increment)]
    id: i64,
    #[storm(unique)]
    slug: String,
    #[storm(soft_delete)]
    deleted_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[test]
fn soft_delete_reaches_every_read() {
    let (sql, _) = Note::query().filter(Note::SLUG.eq("a")).to_sql::<Postgres>().unwrap();
    assert!(
        sql.ends_with("WHERE (\"slug\" = $1 AND \"deleted_at\" IS NULL)"),
        "{sql}"
    );
    let (sql, _) = Note::query().with_deleted().to_sql::<Postgres>().unwrap();
    assert!(!sql.contains("WHERE"), "{sql}");
    let (sql, _) = Note::query().only_deleted().to_sql::<Postgres>().unwrap();
    assert!(sql.ends_with("WHERE \"deleted_at\" IS NOT NULL"), "{sql}");
    let t = Note::TABLE.to_table();
    assert_eq!(
        t.indexes[0].predicate.as_deref(),
        Some("deleted_at IS NULL"),
        "unique scoped to live rows"
    );
}

#[test]
fn locking_reads() {
    let (sql, _) = User::query()
        .filter(User::AGE.gt(1))
        .limit(5)
        .for_update()
        .skip_locked()
        .to_sql::<Postgres>()
        .unwrap();
    assert!(sql.ends_with("LIMIT $2 FOR UPDATE SKIP LOCKED"), "{sql}");
    let (sql, _) = User::query().for_share().no_wait().to_sql::<MySql>().unwrap();
    assert!(sql.ends_with("FOR SHARE NOWAIT"), "{sql}");
    assert!(User::query().for_update().to_sql::<Sqlite>().is_err());
}

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "posts", check(name = "posts_votes_check", expr = "votes >= 0"))]
struct Post {
    #[storm(primary_key, auto_increment)]
    id: i64,
    #[storm(fulltext)]
    body: String,
    #[storm(default = "0")]
    votes: i32,
}

#[test]
fn full_text_match_per_dialect() {
    let q = Post::query().filter(Post::BODY.matches("rust \"orm\""));
    let (pg, pg_args) = q.to_sql::<Postgres>().unwrap();
    assert!(
        pg.ends_with("WHERE to_tsvector('simple', \"body\") @@ websearch_to_tsquery('simple', $1)"),
        "{pg}"
    );
    assert_eq!(pg_args, [stormbreaker::Value::Text("rust \"orm\"".into())]);
    let (my, my_args) = q.to_sql::<MySql>().unwrap();
    assert!(my.ends_with("WHERE MATCH (`body`) AGAINST (? IN BOOLEAN MODE)"), "{my}");
    // Every word required, each a quoted phrase, so operators are searched for.
    assert_eq!(my_args, [stormbreaker::Value::Text("+\"rust\" +\"orm\"".into())]);
    let (lite, lite_args) = q.to_sql::<Sqlite>().unwrap();
    assert!(
        lite.ends_with("WHERE rowid IN (SELECT rowid FROM \"posts_body_fts\" WHERE \"posts_body_fts\" MATCH ?1)"),
        "{lite}"
    );
    // Each word quoted, so FTS5 syntax in the search text is searched for.
    assert_eq!(
        lite_args,
        [stormbreaker::Value::Text("\"rust\" \"\"\"orm\"\"\"".into())]
    );
}

#[test]
fn checks_and_full_text_in_the_table_definition() {
    let t = Post::TABLE.to_table();
    assert_eq!(t.checks.len(), 1);
    assert_eq!(t.checks[0].expr, "votes >= 0");
    let fts = t.indexes.iter().find(|i| i.full_text).expect("a full-text index");
    assert_eq!(fts.name, "posts_body_fts");
    assert_eq!(Post::TABLE.columns[2].default, Some("0"));
}
