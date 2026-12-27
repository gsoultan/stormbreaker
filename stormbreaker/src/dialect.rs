//! SQL dialects.
//!
//! A dialect is a zero-sized type passed as a generic parameter, so the
//! choice is made once, by the type checker, and the code that runs a query
//! is monomorphised for exactly one engine: there is no dialect branch at run
//! time. This is storm's "the dialect is a compile-time parameter" rule,
//! carried over with the tool Rust has for it.

use crate::schema::{Check, Column, ColumnType, ForeignKey, Index};
use crate::value::Value;

/// One SQL engine's spelling of the things stormbreaker emits.
pub trait Dialect: Send + Sync + 'static {
    /// The engine's name, for messages.
    const NAME: &'static str;
    /// Whether `INSERT ... RETURNING` is available.
    const RETURNING: bool;
    /// Whether a column type or nullability change needs the table rebuilt
    /// (SQLite has no `ALTER COLUMN`).
    const REBUILD_TO_ALTER: bool = false;
    /// Whether `SELECT ... FOR UPDATE` and its relatives exist.
    const ROW_LOCKS: bool = true;
    /// Whether an index can have a WHERE clause.
    const PARTIAL_INDEXES: bool = true;
    /// Whether an index can name its method (`USING brin`). Elsewhere an
    /// index declared with one is built with the engine's default.
    const INDEX_METHODS: bool = false;
    /// Whether an index can cover an unbounded text column. Where it
    /// cannot, an indexed `String` with no `max_len` is `varchar(255)`.
    const INDEXES_TEXT: bool = true;

    /// Appends `ident`, quoted.
    fn quote(buf: &mut String, ident: &str);

    /// Appends the `n`th (1-based) placeholder.
    fn placeholder(buf: &mut String, n: usize);

    /// What OFFSET needs before it when there is no LIMIT.
    fn no_limit(_buf: &mut String) {}

    /// Whether arrays are native. Where not, they are JSON arrays and a
    /// search binds its element as JSON does.
    const NATIVE_ARRAYS: bool = false;

    /// Appends "array column `col` (already quoted and qualified) holds the
    /// value bound at placeholder `n`".
    fn array_contains(buf: &mut String, col: &str, n: usize) {
        buf.push_str("EXISTS (SELECT 1 FROM json_each(");
        buf.push_str(col);
        buf.push_str(") WHERE value = ");
        Self::placeholder(buf, n);
        buf.push(')');
    }

    /// The value an [`array_contains`](Self::array_contains) binds for
    /// element `v`.
    fn array_elem_arg(v: &Value) -> Value {
        match v {
            Value::Uuid(u) => Value::Text(u.to_string()),
            other => other.clone(),
        }
    }

    /// The current time, as soft delete stamps it.
    fn now() -> &'static str {
        "CURRENT_TIMESTAMP"
    }

    /// After an upsert's conflict clause, whatever makes the row's
    /// generated key readable when the row was updated rather than
    /// inserted. Only MySQL needs this.
    fn upsert_key(_buf: &mut String, _key: &str) {}

    /// The column's type as this engine names it in DDL and as introspection
    /// normalises what the catalogue reports, so the two compare as strings.
    fn type_name(ty: ColumnType, auto_increment: bool) -> String;

    /// Normalises a type the catalogue reported (and its length, where the
    /// catalogue reports that separately) to [`Dialect::type_name`]'s spelling.
    fn normalize_type(raw: &str, max_len: Option<i64>) -> String;

    /// The full column definition for CREATE TABLE and ADD COLUMN.
    fn column_ddl(c: &Column, ty: &str) -> String {
        let mut s = String::new();
        Self::quote(&mut s, &c.name);
        s.push(' ');
        s.push_str(ty);
        if let Some(expr) = &c.generated {
            s.push_str(" GENERATED ALWAYS AS (");
            s.push_str(expr);
            s.push_str(") STORED");
        }
        if c.primary_key {
            s.push_str(" PRIMARY KEY");
        }
        if !c.nullable && !c.primary_key {
            s.push_str(" NOT NULL");
        }
        // A generated column takes no default.
        if let Some(d) = c.default.as_ref().filter(|_| c.generated.is_none()) {
            s.push_str(" DEFAULT ");
            s.push_str(d);
        }
        s
    }

    /// The statement that serialises concurrent migrators inside the
    /// migration's transaction, if the engine has one.
    fn migration_lock() -> Option<&'static str> {
        None
    }

    /// Releases [`migration_lock`](Self::migration_lock) where ending the
    /// transaction does not.
    fn migration_unlock() -> Option<&'static str> {
        None
    }

    fn create_table(name: &str, cols: &[(Column, String)], fks: &[ForeignKey], checks: &[Check]) -> String {
        let mut s = String::from("CREATE TABLE ");
        Self::quote(&mut s, name);
        s.push_str(" (\n");
        // A composite key is a table constraint; its columns are NOT NULL.
        let keys: Vec<String> = cols
            .iter()
            .filter(|(c, _)| c.primary_key)
            .map(|(c, _)| c.name.clone())
            .collect();
        let composite = keys.len() > 1;
        for (i, (c, ty)) in cols.iter().enumerate() {
            if i > 0 {
                s.push_str(",\n");
            }
            s.push_str("    ");
            if composite && c.primary_key {
                let mut part = c.clone();
                part.primary_key = false;
                part.nullable = false;
                s.push_str(&Self::column_ddl(&part, ty));
            } else {
                s.push_str(&Self::column_ddl(c, ty));
            }
        }
        if composite {
            s.push_str(",\n    PRIMARY KEY (");
            Self::quote_list(&mut s, &keys);
            s.push(')');
        }
        for f in fks {
            s.push_str(",\n    ");
            s.push_str(&Self::foreign_key_ddl(name, f));
        }
        for c in checks {
            s.push_str(",\n    ");
            s.push_str(&Self::check_ddl(c));
        }
        s.push_str("\n)");
        s
    }

    /// `CONSTRAINT name CHECK (expr)`.
    fn check_ddl(c: &Check) -> String {
        let mut s = String::from("CONSTRAINT ");
        Self::quote(&mut s, &c.name);
        s.push_str(" CHECK (");
        s.push_str(&c.expr);
        s.push(')');
        s
    }

    fn add_check(table: &str, c: &Check) -> String {
        let mut s = String::from("ALTER TABLE ");
        Self::quote(&mut s, table);
        s.push_str(" ADD ");
        s.push_str(&Self::check_ddl(c));
        s
    }

    fn drop_check(table: &str, name: &str) -> String {
        let mut s = String::from("ALTER TABLE ");
        Self::quote(&mut s, table);
        s.push_str(" DROP CONSTRAINT ");
        Self::quote(&mut s, name);
        s
    }

    /// Sets or drops a column's default. Engines that rebuild to alter
    /// never get here.
    fn set_default(table: &str, column: &str, default: Option<&str>) -> String {
        let mut s = String::from("ALTER TABLE ");
        Self::quote(&mut s, table);
        s.push_str(" ALTER COLUMN ");
        Self::quote(&mut s, column);
        match default {
            Some(d) => {
                s.push_str(" SET DEFAULT ");
                s.push_str(d);
            }
            None => s.push_str(" DROP DEFAULT"),
        }
        s
    }

    /// The statements that create a full-text index on one text column: a
    /// GIN index over `to_tsvector('simple', column)` by default.
    fn create_full_text(table: &str, i: &Index) -> Vec<String> {
        let mut s = String::from("CREATE INDEX ");
        Self::quote(&mut s, &i.name);
        s.push_str(" ON ");
        Self::quote(&mut s, table);
        s.push_str(" USING GIN (to_tsvector('simple', ");
        Self::quote(&mut s, &i.columns[0]);
        s.push_str("))");
        vec![s]
    }

    /// The statements that drop a full-text index.
    fn drop_full_text(table: &str, name: &str) -> Vec<String> {
        vec![Self::drop_index(table, name)]
    }

    /// Appends a full-text match of `column` (qualified by a table alias,
    /// in a join) against bound placeholder `n`. `index` is the name of the
    /// column's full-text index.
    fn full_text_match(buf: &mut String, qualifier: Option<&str>, column: &str, _index: &str, n: usize) {
        buf.push_str("to_tsvector('simple', ");
        qualify::<Self>(buf, qualifier);
        Self::quote(buf, column);
        buf.push_str(") @@ websearch_to_tsquery('simple', ");
        Self::placeholder(buf, n);
        buf.push(')');
    }

    /// The type an aggregate is cast to, in a `CAST(... AS type)`.
    fn cast_type(ty: ColumnType) -> String {
        Self::type_name(ty, false)
    }

    /// Rewrites a user's search text into the engine's query syntax.
    fn full_text_query(text: &str) -> String {
        text.to_string()
    }

    /// Every statement that creates index `i`, full-text or not.
    fn index_statements(table: &str, i: &Index) -> Vec<String> {
        if i.full_text {
            Self::create_full_text(table, i)
        } else {
            vec![Self::create_index(table, i)]
        }
    }

    /// Every statement that drops index `i`, full-text or not.
    fn drop_index_statements(table: &str, i: &Index) -> Vec<String> {
        if i.full_text {
            Self::drop_full_text(table, &i.name)
        } else {
            vec![Self::drop_index(table, &i.name)]
        }
    }

    /// `CONSTRAINT name FOREIGN KEY (...) REFERENCES t (...) ON DELETE ...`.
    fn foreign_key_ddl(table: &str, f: &ForeignKey) -> String {
        let mut s = String::from("CONSTRAINT ");
        let name = f
            .name
            .clone()
            .unwrap_or_else(|| format!("{table}_{}_fkey", f.columns.join("_")));
        Self::quote(&mut s, &name);
        s.push_str(" FOREIGN KEY (");
        Self::quote_list(&mut s, &f.columns);
        s.push_str(") REFERENCES ");
        Self::quote(&mut s, &f.ref_table);
        s.push_str(" (");
        Self::quote_list(&mut s, &f.ref_columns);
        s.push(')');
        if f.on_delete != "NO ACTION" {
            s.push_str(" ON DELETE ");
            s.push_str(&f.on_delete);
        }
        s
    }

    /// Appends a comma-separated list of quoted identifiers.
    fn quote_list(buf: &mut String, idents: &[String]) {
        for (i, c) in idents.iter().enumerate() {
            if i > 0 {
                buf.push_str(", ");
            }
            Self::quote(buf, c);
        }
    }

    fn add_foreign_key(table: &str, f: &ForeignKey) -> String {
        let mut s = String::from("ALTER TABLE ");
        Self::quote(&mut s, table);
        s.push_str(" ADD ");
        s.push_str(&Self::foreign_key_ddl(table, f));
        s
    }

    fn drop_foreign_key(table: &str, name: &str) -> String {
        let mut s = String::from("ALTER TABLE ");
        Self::quote(&mut s, table);
        s.push_str(" DROP CONSTRAINT ");
        Self::quote(&mut s, name);
        s
    }

    /// Appends the row-lock clause of a locking read.
    fn lock_clause(buf: &mut String, share: bool, wait: crate::query::LockWait) {
        buf.push_str(if share { " FOR SHARE" } else { " FOR UPDATE" });
        match wait {
            crate::query::LockWait::Wait => {}
            crate::query::LockWait::SkipLocked => buf.push_str(" SKIP LOCKED"),
            crate::query::LockWait::NoWait => buf.push_str(" NOWAIT"),
        }
    }

    /// Appends the conflict clause of an upsert. `update` empty means do
    /// nothing on conflict.
    fn on_conflict(buf: &mut String, target: &[&str], predicate: Option<&str>, update: &[&str]) {
        buf.push_str(" ON CONFLICT (");
        for (i, c) in target.iter().enumerate() {
            if i > 0 {
                buf.push_str(", ");
            }
            Self::quote(buf, c);
        }
        buf.push(')');
        if let Some(p) = predicate {
            // A partial unique index is a conflict target only when the
            // statement repeats its predicate.
            buf.push_str(" WHERE ");
            buf.push_str(p);
        }
        if update.is_empty() {
            buf.push_str(" DO NOTHING");
            return;
        }
        buf.push_str(" DO UPDATE SET ");
        for (i, c) in update.iter().enumerate() {
            if i > 0 {
                buf.push_str(", ");
            }
            Self::quote(buf, c);
            buf.push_str(" = excluded.");
            Self::quote(buf, c);
        }
    }

    fn drop_table(name: &str) -> String {
        let mut s = String::from("DROP TABLE ");
        Self::quote(&mut s, name);
        s
    }

    fn add_column(table: &str, c: &Column, ty: &str) -> String {
        let mut s = String::from("ALTER TABLE ");
        Self::quote(&mut s, table);
        s.push_str(" ADD COLUMN ");
        s.push_str(&Self::column_ddl(c, ty));
        s
    }

    fn drop_column(table: &str, column: &str) -> String {
        let mut s = String::from("ALTER TABLE ");
        Self::quote(&mut s, table);
        s.push_str(" DROP COLUMN ");
        Self::quote(&mut s, column);
        s
    }

    fn rename_column(table: &str, from: &str, to: &str) -> String {
        let mut s = String::from("ALTER TABLE ");
        Self::quote(&mut s, table);
        s.push_str(" RENAME COLUMN ");
        Self::quote(&mut s, from);
        s.push_str(" TO ");
        Self::quote(&mut s, to);
        s
    }

    fn rename_table(from: &str, to: &str) -> String {
        let mut s = String::from("ALTER TABLE ");
        Self::quote(&mut s, from);
        s.push_str(" RENAME TO ");
        Self::quote(&mut s, to);
        s
    }

    /// Changes a column's type and nullability. Engines that cannot
    /// (`REBUILD_TO_ALTER`) never get here.
    fn alter_column(table: &str, c: &Column, ty: &str, type_changed: bool, null_changed: bool) -> Vec<String>;

    fn create_index(table: &str, i: &Index) -> String {
        let mut s = String::from(if i.unique {
            "CREATE UNIQUE INDEX "
        } else {
            "CREATE INDEX "
        });
        Self::quote(&mut s, &i.name);
        s.push_str(" ON ");
        Self::quote(&mut s, table);
        if let Some(m) = i.using.as_deref().filter(|_| Self::INDEX_METHODS) {
            s.push_str(" USING ");
            s.push_str(m);
        }
        s.push_str(" (");
        for (n, c) in i.columns.iter().enumerate() {
            if n > 0 {
                s.push_str(", ");
            }
            Self::quote(&mut s, c);
            if i.is_descending(n) {
                s.push_str(" DESC");
            }
        }
        s.push(')');
        if let Some(p) = i.predicate.as_deref().filter(|_| Self::PARTIAL_INDEXES) {
            s.push_str(" WHERE ");
            s.push_str(p);
        }
        s
    }

    fn drop_index(_table: &str, name: &str) -> String {
        let mut s = String::from("DROP INDEX ");
        Self::quote(&mut s, name);
        s
    }
}

/// `"alias".` before a column, when there is an alias.
pub(crate) fn qualify<D: Dialect + ?Sized>(buf: &mut String, qualifier: Option<&str>) {
    if let Some(q) = qualifier {
        D::quote(buf, q);
        buf.push('.');
    }
}

fn quote_with(buf: &mut String, ident: &str, q: char) {
    buf.push(q);
    for ch in ident.chars() {
        if ch == q {
            buf.push(q);
        }
        buf.push(ch);
    }
    buf.push(q);
}

/// PostgreSQL.
#[derive(Debug, Clone, Copy, Default)]
pub struct Postgres;

impl Dialect for Postgres {
    const NAME: &'static str = "postgres";
    const RETURNING: bool = true;

    fn quote(buf: &mut String, ident: &str) {
        quote_with(buf, ident, '"')
    }

    fn placeholder(buf: &mut String, n: usize) {
        buf.push('$');
        buf.push_str(&n.to_string());
    }

    const NATIVE_ARRAYS: bool = true;
    const INDEX_METHODS: bool = true;

    fn array_elem_arg(v: &Value) -> Value {
        v.clone()
    }

    fn array_contains(buf: &mut String, col: &str, n: usize) {
        Self::placeholder(buf, n);
        buf.push_str(" = ANY (");
        buf.push_str(col);
        buf.push(')');
    }

    fn type_name(ty: ColumnType, _auto: bool) -> String {
        match ty {
            ColumnType::Bool => "boolean".into(),
            ColumnType::SmallInt => "smallint".into(),
            ColumnType::Int => "integer".into(),
            ColumnType::BigInt => "bigint".into(),
            ColumnType::Real => "real".into(),
            ColumnType::Double => "double precision".into(),
            ColumnType::Text => "text".into(),
            ColumnType::Varchar(n) => format!("varchar({n})"),
            ColumnType::Bytes => "bytea".into(),
            ColumnType::Uuid => "uuid".into(),
            ColumnType::Timestamp => "timestamp with time zone".into(),
            ColumnType::DateTime => "timestamp without time zone".into(),
            ColumnType::Date => "date".into(),
            ColumnType::Json => "jsonb".into(),
            ColumnType::Decimal => "numeric".into(),
            ColumnType::Array(e) => format!("{}[]", Self::type_name(e.column_type(), false)),
            ColumnType::TsVector => "tsvector".into(),
        }
    }

    fn normalize_type(raw: &str, max_len: Option<i64>) -> String {
        // An array reads back as its element's udt name with a leading `_`.
        if let Some(elem) = raw.strip_prefix('_') {
            let base = match elem {
                "bool" => "boolean",
                "int2" => "smallint",
                "int4" => "integer",
                "int8" => "bigint",
                "float4" => "real",
                "float8" => "double precision",
                "varchar" => "character varying",
                other => other,
            };
            return format!("{}[]", Self::normalize_type(base, None));
        }
        match raw {
            "character varying" | "varchar" => match max_len {
                Some(n) => format!("varchar({n})"),
                None => "text".into(),
            },
            other => other.to_string(),
        }
    }

    fn column_ddl(c: &Column, ty: &str) -> String {
        let mut s = String::new();
        Self::quote(&mut s, &c.name);
        s.push(' ');
        s.push_str(ty);
        if let Some(expr) = &c.generated {
            s.push_str(" GENERATED ALWAYS AS (");
            s.push_str(expr);
            s.push_str(") STORED");
        }
        if c.auto_increment {
            s.push_str(" GENERATED BY DEFAULT AS IDENTITY");
        }
        if c.primary_key {
            s.push_str(" PRIMARY KEY");
        }
        if !c.nullable && !c.primary_key {
            s.push_str(" NOT NULL");
        }
        // A generated column takes no default.
        if let Some(d) = c.default.as_ref().filter(|_| c.generated.is_none()) {
            s.push_str(" DEFAULT ");
            s.push_str(d);
        }
        s
    }

    fn migration_lock() -> Option<&'static str> {
        // Transaction-scoped, so it is released by the COMMIT or ROLLBACK
        // that ends the migration and cannot leak onto a pooled connection.
        // The key is "stormbrk" read as a big-endian int64.
        Some("SELECT pg_advisory_xact_lock(8319675969430727275)")
    }

    fn alter_column(table: &str, c: &Column, ty: &str, type_changed: bool, null_changed: bool) -> Vec<String> {
        let mut out = Vec::new();
        let head = {
            let mut s = String::from("ALTER TABLE ");
            Self::quote(&mut s, table);
            s.push_str(" ALTER COLUMN ");
            Self::quote(&mut s, &c.name);
            s
        };
        if type_changed {
            let mut s = head.clone();
            s.push_str(" TYPE ");
            s.push_str(ty);
            s.push_str(" USING ");
            Self::quote(&mut s, &c.name);
            s.push_str("::");
            s.push_str(ty);
            out.push(s);
        }
        if null_changed {
            let mut s = head;
            s.push_str(if c.nullable { " DROP NOT NULL" } else { " SET NOT NULL" });
            out.push(s);
        }
        out
    }
}

/// The generated column that stands in for a MySQL unique index's
/// predicate.
/// Whether MySQL needs a column's default written as an expression.
fn mysql_needs_expression_default(ty: &str) -> bool {
    let t = ty.to_ascii_lowercase();
    t.ends_with("text") || t.ends_with("blob") || t == "json" || t == "geometry"
}

pub(crate) fn mysql_live_column(index: &str) -> String {
    format!("{index}_live")
}

/// MySQL 8 and MariaDB.
#[derive(Debug, Clone, Copy, Default)]
pub struct MySql;

impl Dialect for MySql {
    const NAME: &'static str = "mysql";
    const RETURNING: bool = false;
    // MySQL has no partial index; a unique one is emulated with a
    // generated column (see `index_statements`).
    const PARTIAL_INDEXES: bool = false;
    const INDEXES_TEXT: bool = false;

    fn drop_foreign_key(table: &str, name: &str) -> String {
        let mut s = String::from("ALTER TABLE ");
        Self::quote(&mut s, table);
        s.push_str(" DROP FOREIGN KEY ");
        Self::quote(&mut s, name);
        s
    }

    fn on_conflict(buf: &mut String, target: &[&str], _predicate: Option<&str>, update: &[&str]) {
        // MySQL checks every unique key, not a named one.
        buf.push_str(" ON DUPLICATE KEY UPDATE ");
        if update.is_empty() {
            // "Do nothing": assign a target column to itself.
            Self::quote(buf, target[0]);
            buf.push_str(" = ");
            Self::quote(buf, target[0]);
            return;
        }
        for (i, c) in update.iter().enumerate() {
            if i > 0 {
                buf.push_str(", ");
            }
            Self::quote(buf, c);
            buf.push_str(" = VALUES(");
            Self::quote(buf, c);
            buf.push(')');
        }
    }

    fn quote(buf: &mut String, ident: &str) {
        quote_with(buf, ident, '`')
    }

    fn placeholder(buf: &mut String, _n: usize) {
        buf.push('?');
    }

    fn no_limit(buf: &mut String) {
        buf.push_str(" LIMIT 18446744073709551615");
    }

    // UTC whatever the session's time zone, as the driver reads and writes
    // timestamps in UTC.
    fn now() -> &'static str {
        "UTC_TIMESTAMP(6)"
    }

    // LAST_INSERT_ID(expr) sets the value the connection reports, so an
    // update reports the existing row's key as an insert would.
    fn upsert_key(buf: &mut String, key: &str) {
        buf.push_str(", ");
        Self::quote(buf, key);
        buf.push_str(" = LAST_INSERT_ID(");
        Self::quote(buf, key);
        buf.push(')');
    }

    fn array_contains(buf: &mut String, col: &str, n: usize) {
        buf.push_str("JSON_CONTAINS(");
        buf.push_str(col);
        buf.push_str(", ");
        Self::placeholder(buf, n);
        buf.push(')');
    }

    // The element as a JSON document, so `true` is not the integer 1.
    fn array_elem_arg(v: &Value) -> Value {
        Value::Text(v.elem_json().to_string())
    }

    fn type_name(ty: ColumnType, _auto: bool) -> String {
        match ty {
            ColumnType::Bool => "tinyint(1)".into(),
            ColumnType::SmallInt => "smallint".into(),
            ColumnType::Int => "int".into(),
            ColumnType::BigInt => "bigint".into(),
            ColumnType::Real => "float".into(),
            ColumnType::Double => "double".into(),
            ColumnType::Text => "longtext".into(),
            ColumnType::Varchar(n) => format!("varchar({n})"),
            ColumnType::Bytes => "longblob".into(),
            ColumnType::Uuid => "char(36)".into(),
            // DATETIME, not TIMESTAMP: TIMESTAMP shifts values by the
            // session's time zone and ends in 2038. The driver writes UTC.
            ColumnType::Timestamp => "datetime(6)".into(),
            ColumnType::DateTime => "datetime(6)".into(),
            ColumnType::Date => "date".into(),
            ColumnType::Json => "json".into(),
            ColumnType::Decimal => "decimal(65,30)".into(),
            // A JSON array.
            ColumnType::Array(_) => "json".into(),
            ColumnType::TsVector => "longtext".into(),
        }
    }

    fn normalize_type(raw: &str, _max_len: Option<i64>) -> String {
        let t = raw.trim().to_ascii_lowercase();
        // MariaDB and MySQL 5.7 report integer display widths, `int(11)`,
        // which change nothing but the width the client pads to; only
        // `tinyint(1)` (the boolean) is kept.
        for base in ["bigint", "mediumint", "smallint", "int", "tinyint"] {
            if let Some(rest) = t.strip_prefix(base).and_then(|r| r.strip_prefix('(')) {
                if let Some((width, tail)) = rest.split_once(')') {
                    if width.chars().all(|c| c.is_ascii_digit()) && !(base == "tinyint" && width == "1") {
                        return format!("{base}{tail}");
                    }
                }
            }
        }
        t
    }

    fn migration_lock() -> Option<&'static str> {
        // A named lock held by the connection, waited on for up to a
        // minute; released before the migration commits or rolls back.
        Some("SELECT GET_LOCK('stormbreaker_migrate', 60)")
    }

    fn migration_unlock() -> Option<&'static str> {
        Some("SELECT RELEASE_LOCK('stormbreaker_migrate')")
    }

    fn column_ddl(c: &Column, ty: &str) -> String {
        let mut s = String::new();
        Self::quote(&mut s, &c.name);
        s.push(' ');
        s.push_str(ty);
        if let Some(expr) = &c.generated {
            s.push_str(" GENERATED ALWAYS AS (");
            s.push_str(expr);
            s.push_str(") STORED");
        }
        if !c.nullable || c.primary_key {
            s.push_str(" NOT NULL");
        }
        if c.auto_increment {
            s.push_str(" AUTO_INCREMENT");
        }
        if c.primary_key {
            s.push_str(" PRIMARY KEY");
        }
        // A generated column takes no default.
        if let Some(d) = c.default.as_ref().filter(|_| c.generated.is_none()) {
            s.push_str(" DEFAULT ");
            // MySQL takes no literal default on a TEXT, BLOB or JSON
            // column, only an expression in parentheses (8.0.13 and
            // later; MariaDB takes both).
            if mysql_needs_expression_default(ty) && !d.starts_with('(') {
                s.push('(');
                s.push_str(d);
                s.push(')');
            } else {
                s.push_str(d);
            }
        }
        s
    }

    // A string default goes in as an expression: TEXT columns take no
    // other kind, and VARCHAR ones read it back the same.
    fn set_default(table: &str, column: &str, default: Option<&str>) -> String {
        let mut s = String::from("ALTER TABLE ");
        Self::quote(&mut s, table);
        s.push_str(" ALTER COLUMN ");
        Self::quote(&mut s, column);
        match default {
            Some(d) if d.starts_with('\'') => {
                s.push_str(" SET DEFAULT (");
                s.push_str(d);
                s.push(')');
            }
            Some(d) => {
                s.push_str(" SET DEFAULT ");
                s.push_str(d);
            }
            None => s.push_str(" DROP DEFAULT"),
        }
        s
    }

    fn alter_column(table: &str, c: &Column, ty: &str, _t: bool, _n: bool) -> Vec<String> {
        let mut s = String::from("ALTER TABLE ");
        Self::quote(&mut s, table);
        s.push_str(" MODIFY COLUMN ");
        s.push_str(&Self::column_ddl(c, ty));
        vec![s]
    }

    fn drop_index(table: &str, name: &str) -> String {
        let mut s = String::from("DROP INDEX ");
        Self::quote(&mut s, name);
        s.push_str(" ON ");
        Self::quote(&mut s, table);
        s
    }

    // No partial index: a unique index over live rows only becomes a
    // unique index over its columns plus a generated column that is 1 where
    // the predicate holds and NULL elsewhere, and unique indexes let NULLs
    // repeat.
    fn index_statements(table: &str, i: &Index) -> Vec<String> {
        if i.full_text {
            return Self::create_full_text(table, i);
        }
        let Some(p) = i.predicate.as_deref().filter(|_| i.unique) else {
            return vec![Self::create_index(table, i)];
        };
        let live = mysql_live_column(&i.name);
        let mut add = String::from("ALTER TABLE ");
        Self::quote(&mut add, table);
        add.push_str(" ADD COLUMN ");
        Self::quote(&mut add, &live);
        add.push_str(" tinyint AS (IF(");
        add.push_str(p);
        add.push_str(", 1, NULL)) VIRTUAL");
        let mut whole = i.clone();
        whole.predicate = None;
        whole.columns.push(live);
        vec![add, Self::create_index(table, &whole)]
    }

    fn drop_index_statements(table: &str, i: &Index) -> Vec<String> {
        if i.full_text {
            return Self::drop_full_text(table, &i.name);
        }
        let mut out = vec![Self::drop_index(table, &i.name)];
        if i.unique && i.predicate.is_some() {
            let mut s = String::from("ALTER TABLE ");
            Self::quote(&mut s, table);
            s.push_str(" DROP COLUMN ");
            Self::quote(&mut s, &mysql_live_column(&i.name));
            out.push(s);
        }
        out
    }

    fn drop_check(table: &str, name: &str) -> String {
        let mut s = String::from("ALTER TABLE ");
        Self::quote(&mut s, table);
        // DROP CONSTRAINT, which MySQL 8.0.19+ and MariaDB both accept;
        // MariaDB has no DROP CHECK.
        s.push_str(" DROP CONSTRAINT ");
        Self::quote(&mut s, name);
        s
    }

    fn cast_type(ty: ColumnType) -> String {
        match ty {
            ColumnType::SmallInt | ColumnType::Int | ColumnType::BigInt => "SIGNED".into(),
            ColumnType::Real | ColumnType::Double => "DOUBLE".into(),
            other => Self::type_name(other, false),
        }
    }

    fn create_full_text(table: &str, i: &Index) -> Vec<String> {
        let mut s = String::from("CREATE FULLTEXT INDEX ");
        Self::quote(&mut s, &i.name);
        s.push_str(" ON ");
        Self::quote(&mut s, table);
        s.push_str(" (");
        Self::quote_list(&mut s, &i.columns);
        s.push(')');
        vec![s]
    }

    fn full_text_match(buf: &mut String, qualifier: Option<&str>, column: &str, _index: &str, n: usize) {
        buf.push_str("MATCH (");
        qualify::<Self>(buf, qualifier);
        Self::quote(buf, column);
        buf.push_str(") AGAINST (");
        Self::placeholder(buf, n);
        buf.push_str(" IN BOOLEAN MODE)");
    }

    // Every word required, each as a quoted phrase so that boolean-mode
    // operators in the text are searched for rather than parsed.
    fn full_text_query(text: &str) -> String {
        text.split_whitespace()
            .map(|w| w.replace('"', ""))
            .filter(|w| !w.is_empty())
            .map(|w| format!("+\"{w}\""))
            .collect::<Vec<_>>()
            .join(" ")
    }
}

/// SQLite 3.35 or newer.
#[derive(Debug, Clone, Copy, Default)]
pub struct Sqlite;

impl Dialect for Sqlite {
    const NAME: &'static str = "sqlite";
    const RETURNING: bool = true;
    const REBUILD_TO_ALTER: bool = true;
    const ROW_LOCKS: bool = false;

    fn quote(buf: &mut String, ident: &str) {
        quote_with(buf, ident, '"')
    }

    fn placeholder(buf: &mut String, n: usize) {
        buf.push('?');
        buf.push_str(&n.to_string());
    }

    fn no_limit(buf: &mut String) {
        buf.push_str(" LIMIT -1");
    }

    fn type_name(ty: ColumnType, auto_increment: bool) -> String {
        // SQLite keeps the declared type verbatim, so these round-trip
        // through PRAGMA table_info exactly. An auto-increment key must be
        // spelled INTEGER to alias the rowid.
        if auto_increment {
            return "INTEGER".into();
        }
        match ty {
            ColumnType::Bool => "BOOLEAN".into(),
            ColumnType::SmallInt => "SMALLINT".into(),
            ColumnType::Int => "INTEGER".into(),
            ColumnType::BigInt => "BIGINT".into(),
            ColumnType::Real => "REAL".into(),
            ColumnType::Double => "DOUBLE".into(),
            ColumnType::Text => "TEXT".into(),
            ColumnType::Varchar(n) => format!("VARCHAR({n})"),
            ColumnType::Bytes => "BLOB".into(),
            // Stored as text. Alone, these names get NUMERIC affinity, which
            // would turn a decimal '1.50' into 1.5; the TEXT in the name
            // gives them TEXT affinity, so values are kept verbatim.
            ColumnType::Uuid => "UUID TEXT".into(),
            ColumnType::Timestamp => "TIMESTAMP TEXT".into(),
            ColumnType::DateTime => "DATETIME TEXT".into(),
            ColumnType::Date => "DATE TEXT".into(),
            ColumnType::Json => "JSON TEXT".into(),
            ColumnType::Decimal => "DECIMAL TEXT".into(),
            // A JSON array, as text.
            ColumnType::Array(_) => "JSON TEXT".into(),
            ColumnType::TsVector => "TEXT".into(),
        }
    }

    fn normalize_type(raw: &str, _max_len: Option<i64>) -> String {
        raw.to_ascii_uppercase()
    }

    fn column_ddl(c: &Column, ty: &str) -> String {
        let mut s = String::new();
        Self::quote(&mut s, &c.name);
        s.push(' ');
        s.push_str(ty);
        if let Some(expr) = &c.generated {
            s.push_str(" GENERATED ALWAYS AS (");
            s.push_str(expr);
            s.push_str(") STORED");
        }
        if c.primary_key {
            s.push_str(" PRIMARY KEY");
            if c.auto_increment {
                s.push_str(" AUTOINCREMENT");
            }
        }
        if !c.nullable && !c.primary_key {
            s.push_str(" NOT NULL");
        }
        // A generated column takes no default.
        if let Some(d) = c.default.as_ref().filter(|_| c.generated.is_none()) {
            s.push_str(" DEFAULT ");
            s.push_str(d);
        }
        s
    }

    fn alter_column(_table: &str, _c: &Column, _ty: &str, _t: bool, _n: bool) -> Vec<String> {
        unreachable!("SQLite alters a column by rebuilding its table")
    }

    /// An FTS5 table over the column, with the content left in the model's
    /// table (`content=`) and triggers that keep the index in step with it.
    fn create_full_text(table: &str, i: &Index) -> Vec<String> {
        let fts = &i.name;
        let col = &i.columns[0];
        let (mut q_fts, mut q_table, mut q_col) = (String::new(), String::new(), String::new());
        Self::quote(&mut q_fts, fts);
        Self::quote(&mut q_table, table);
        Self::quote(&mut q_col, col);
        let lit_table = table.replace('\'', "''");
        let trigger = |suffix: &str| {
            let mut s = String::new();
            Self::quote(&mut s, &format!("{fts}_{suffix}"));
            s
        };
        let add = format!("INSERT INTO {q_fts}(rowid, {q_col}) VALUES (new.rowid, new.{q_col});");
        let remove = format!("INSERT INTO {q_fts}({q_fts}, rowid, {q_col}) VALUES ('delete', old.rowid, old.{q_col});");
        vec![
            format!("CREATE VIRTUAL TABLE {q_fts} USING fts5({q_col}, content='{lit_table}')"),
            format!(
                "CREATE TRIGGER {} AFTER INSERT ON {q_table} BEGIN {add} END",
                trigger("ai")
            ),
            format!(
                "CREATE TRIGGER {} AFTER DELETE ON {q_table} BEGIN {remove} END",
                trigger("ad")
            ),
            format!(
                "CREATE TRIGGER {} AFTER UPDATE ON {q_table} BEGIN {remove} {add} END",
                trigger("au")
            ),
            format!("INSERT INTO {q_fts}({q_fts}) VALUES ('rebuild')"),
        ]
    }

    fn drop_full_text(_table: &str, name: &str) -> Vec<String> {
        let mut out = Vec::new();
        for suffix in ["ai", "ad", "au"] {
            let mut s = String::from("DROP TRIGGER IF EXISTS ");
            Self::quote(&mut s, &format!("{name}_{suffix}"));
            out.push(s);
        }
        let mut s = String::from("DROP TABLE IF EXISTS ");
        Self::quote(&mut s, name);
        out.push(s);
        out
    }

    fn full_text_match(buf: &mut String, qualifier: Option<&str>, _column: &str, index: &str, n: usize) {
        qualify::<Self>(buf, qualifier);
        buf.push_str("rowid IN (SELECT rowid FROM ");
        Self::quote(buf, index);
        buf.push_str(" WHERE ");
        Self::quote(buf, index);
        buf.push_str(" MATCH ");
        Self::placeholder(buf, n);
        buf.push(')');
    }

    /// Each word becomes a quoted FTS5 string, so punctuation in the search
    /// text is searched for rather than parsed as query syntax. Words are
    /// ANDed, as `websearch_to_tsquery` does.
    fn full_text_query(text: &str) -> String {
        text.split_whitespace()
            .map(|w| format!("\"{}\"", w.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(" ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quoting_doubles_the_quote() {
        let mut s = String::new();
        Postgres::quote(&mut s, r#"we"ird"#);
        assert_eq!(s, r#""we""ird""#);
        let mut s = String::new();
        MySql::quote(&mut s, "a`b");
        assert_eq!(s, "`a``b`");
    }

    #[test]
    fn placeholders() {
        let mut s = String::new();
        Postgres::placeholder(&mut s, 3);
        Sqlite::placeholder(&mut s, 3);
        MySql::placeholder(&mut s, 3);
        assert_eq!(s, "$3?3?");
    }
}
