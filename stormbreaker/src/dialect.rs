//! SQL dialects.
//!
//! A dialect is a zero-sized type passed as a generic parameter, so the
//! choice is made once, by the type checker, and the code that runs a query
//! is monomorphised for exactly one engine: there is no dialect branch at run
//! time. This is storm's "the dialect is a compile-time parameter" rule,
//! carried over with the tool Rust has for it.

use crate::schema::{Column, ColumnType, ForeignKey, Index};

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

    /// Appends `ident`, quoted.
    fn quote(buf: &mut String, ident: &str);

    /// Appends the `n`th (1-based) placeholder.
    fn placeholder(buf: &mut String, n: usize);

    /// What OFFSET needs before it when there is no LIMIT.
    fn no_limit(_buf: &mut String) {}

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
        if c.primary_key {
            s.push_str(" PRIMARY KEY");
        }
        if !c.nullable && !c.primary_key {
            s.push_str(" NOT NULL");
        }
        if let Some(d) = &c.default {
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

    fn create_table(name: &str, cols: &[(Column, String)], fks: &[ForeignKey]) -> String {
        let mut s = String::from("CREATE TABLE ");
        Self::quote(&mut s, name);
        s.push_str(" (\n");
        for (i, (c, ty)) in cols.iter().enumerate() {
            if i > 0 {
                s.push_str(",\n");
            }
            s.push_str("    ");
            s.push_str(&Self::column_ddl(c, ty));
        }
        for f in fks {
            s.push_str(",\n    ");
            s.push_str(&Self::foreign_key_ddl(name, f));
        }
        s.push_str("\n)");
        s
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
        s.push_str(" (");
        Self::quote_list(&mut s, &i.columns);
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
        }
    }

    fn normalize_type(raw: &str, max_len: Option<i64>) -> String {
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
        if c.auto_increment {
            s.push_str(" GENERATED BY DEFAULT AS IDENTITY");
        }
        if c.primary_key {
            s.push_str(" PRIMARY KEY");
        }
        if !c.nullable && !c.primary_key {
            s.push_str(" NOT NULL");
        }
        if let Some(d) = &c.default {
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

/// MySQL 8 and MariaDB.
#[derive(Debug, Clone, Copy, Default)]
pub struct MySql;

impl Dialect for MySql {
    const NAME: &'static str = "mysql";
    const RETURNING: bool = false;
    // MySQL has no partial index. A soft-delete table's unique index there
    // covers deleted rows too; phase 4 replaces it with a generated column.
    const PARTIAL_INDEXES: bool = false;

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
            ColumnType::Timestamp => "timestamp(6)".into(),
            ColumnType::DateTime => "datetime(6)".into(),
            ColumnType::Date => "date".into(),
            ColumnType::Json => "json".into(),
            ColumnType::Decimal => "decimal(65,30)".into(),
        }
    }

    fn normalize_type(raw: &str, _max_len: Option<i64>) -> String {
        raw.to_ascii_lowercase()
    }

    fn column_ddl(c: &Column, ty: &str) -> String {
        let mut s = String::new();
        Self::quote(&mut s, &c.name);
        s.push(' ');
        s.push_str(ty);
        if !c.nullable || c.primary_key {
            s.push_str(" NOT NULL");
        }
        if c.auto_increment {
            s.push_str(" AUTO_INCREMENT");
        }
        if c.primary_key {
            s.push_str(" PRIMARY KEY");
        }
        if let Some(d) = &c.default {
            s.push_str(" DEFAULT ");
            s.push_str(d);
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
        if c.primary_key {
            s.push_str(" PRIMARY KEY");
            if c.auto_increment {
                s.push_str(" AUTOINCREMENT");
            }
        }
        if !c.nullable && !c.primary_key {
            s.push_str(" NOT NULL");
        }
        if let Some(d) = &c.default {
            s.push_str(" DEFAULT ");
            s.push_str(d);
        }
        s
    }

    fn alter_column(_table: &str, _c: &Column, _ty: &str, _t: bool, _n: bool) -> Vec<String> {
        unreachable!("SQLite alters a column by rebuilding its table")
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
