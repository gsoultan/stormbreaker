//! Reading a live schema back into [`Table`]s.

use crate::dialect::{Dialect, MySql, Postgres, Sqlite};
use crate::error::{Error, Result};
use crate::executor::Executor;
use crate::schema::{normalize_predicate, Check, Column, ForeignKey, Index, Table};
use crate::value::{SqlType, Value};

/// A dialect whose catalogue stormbreaker can read.
pub trait Introspect: Dialect {
    /// Every table in the connection's current schema, with its columns
    /// and its non-primary-key indexes.
    fn tables<E: Executor<Dialect = Self> + ?Sized>(db: &E) -> Result<Vec<Table>>;

    /// A check run inside the migration's transaction before it commits.
    fn before_commit<E: Executor<Dialect = Self> + ?Sized>(_db: &E) -> Result<()> {
        Ok(())
    }
}

fn text(v: Value) -> Result<String> {
    Ok(String::from_value(v)?)
}

fn int(v: Value) -> Result<i64> {
    Ok(i64::from_value(v)?)
}

fn opt_text(v: Value) -> Result<Option<String>> {
    Ok(Option::<String>::from_value(v)?)
}

/// The `CONSTRAINT "name" CHECK (...)` clauses of a CREATE TABLE statement,
/// which is the only place SQLite keeps them.
fn sqlite_checks(create: &str) -> Vec<Check> {
    let mut out = Vec::new();
    let upper = create.to_ascii_uppercase();
    let mut from = 0;
    while let Some(at) = upper[from..].find("CONSTRAINT ").map(|i| i + from) {
        from = at + 11;
        let rest = &create[from..];
        let (name, after) = match rest.strip_prefix('"') {
            Some(r) => match r.find('"') {
                Some(end) => (&r[..end], &r[end + 1..]),
                None => break,
            },
            None => match rest.find(char::is_whitespace) {
                Some(end) => (&rest[..end], &rest[end..]),
                None => break,
            },
        };
        let after_t = after.trim_start();
        if !after_t.to_ascii_uppercase().starts_with("CHECK") {
            continue;
        }
        let body = after_t[5..].trim_start();
        if !body.starts_with('(') {
            continue;
        }
        let mut depth = 0;
        let mut end = None;
        for (i, ch) in body.char_indices() {
            match ch {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        end = Some(i);
                        break;
                    }
                }
                _ => {}
            }
        }
        if let Some(end) = end {
            out.push(Check {
                name: name.to_string(),
                expr: body[1..end].to_string(),
            });
        }
    }
    out
}

/// The column of a `to_tsvector(config, column)` index definition, as
/// `pg_get_indexdef` prints it.
fn tsvector_column(def: &str) -> Option<String> {
    let at = def.find("to_tsvector(")? + "to_tsvector(".len();
    let rest = &def[at..];
    let args = &rest[..rest.find(')')?];
    let col = args.rsplit(',').next()?.trim();
    Some(col.trim_matches('"').replace("\"\"", "\""))
}

/// `content='x'` from an FTS5 declaration.
/// The expression of generated column `column` in SQLite's CREATE TABLE
/// `sql`: what follows `AS` up to its closing parenthesis. Empty when it
/// cannot be found, which a diff reads as "generated, expression unknown".
fn sqlite_generated(sql: &str, column: &str) -> String {
    let upper = sql.to_ascii_uppercase();
    let quoted = format!("\"{}\"", column.to_ascii_uppercase());
    let Some(at) = upper.find(&quoted).or_else(|| upper.find(&column.to_ascii_uppercase())) else {
        return String::new();
    };
    let Some(as_at) = upper[at..].find(" AS (").map(|i| at + i + 4) else {
        return String::new();
    };
    let mut depth = 0usize;
    for (i, ch) in sql[as_at..].char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return sql[as_at + 1..as_at + i].trim().to_string();
                }
            }
            _ => {}
        }
    }
    String::new()
}

fn fts5_option<'a>(sql: &'a str, key: &str) -> Option<&'a str> {
    let at = sql.find(&format!("{key}='"))? + key.len() + 2;
    let end = sql[at..].find('\'')?;
    Some(&sql[at..at + end])
}

impl Introspect for Sqlite {
    fn tables<E: Executor<Dialect = Self> + ?Sized>(db: &E) -> Result<Vec<Table>> {
        let all = db
            .query(
                "SELECT name, sql FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY name",
                &[],
            )
            ?;
        // Full-text indexes are FTS5 virtual tables (plus the shadow
        // tables FTS5 keeps beside them): they belong to their content
        // table as an index, not to the schema as tables.
        let mut names = Vec::new();
        let mut fts: Vec<(String, String, String)> = Vec::new(); // (index, table, column)
        let mut virtuals: Vec<String> = Vec::new();
        for r in all {
            let mut it = r.into_iter();
            let name = text(it.next().unwrap_or(Value::Null(crate::schema::ColumnType::Text)))?;
            let sql = it.next().map(opt_text).transpose()?.flatten().unwrap_or_default();
            if sql.to_ascii_uppercase().starts_with("CREATE VIRTUAL TABLE") {
                if let Some(table) = fts5_option(&sql, "content") {
                    let column = sql
                        .split_once("fts5(")
                        .map(|(_, r)| r.split(',').next().unwrap_or("").trim().trim_matches('"').to_string())
                        .unwrap_or_default();
                    fts.push((name.clone(), table.to_string(), column));
                }
                virtuals.push(name);
            } else {
                names.push(name);
            }
        }
        names.retain(|n| !virtuals.iter().any(|v| n.starts_with(&format!("{v}_"))));
        let mut out = Vec::new();
        for name in names {
            let arg = [Value::Text(name.clone())];
            let cols = db.query(
                "SELECT name, type, \"notnull\", dflt_value, pk, hidden FROM pragma_table_xinfo(?1) ORDER BY cid",
                &arg,
            )?;
            // Whether the table was declared AUTOINCREMENT, which is the
            // only way SQLite records it.
            let sql = db.query("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?1", &arg)?;
            let create_sql = sql
                .into_iter()
                .next()
                .and_then(|r| r.into_iter().next())
                .map(opt_text)
                .transpose()?
                .flatten()
                .unwrap_or_default();
            let create = create_sql.to_ascii_uppercase();
            let mut columns = Vec::new();
            for c in cols {
                let mut it = c.into_iter();
                let mut next = || it.next().ok_or_else(|| Error::Unsupported("short pragma row".into()));
                let cname = text(next()?)?;
                let ty = text(next()?)?;
                let notnull = int(next()?)? != 0;
                let default = opt_text(next()?)?;
                let pk = int(next()?)? != 0;
                // 2 and 3: a virtual or stored generated column; 1 is a
                // virtual table's hidden column, which a model never has.
                let hidden = int(next()?)?;
                if hidden == 1 {
                    continue;
                }
                let generated = (hidden >= 2).then(|| sqlite_generated(&create_sql, &cname));
                let auto = pk && ty.eq_ignore_ascii_case("INTEGER") && create.contains("AUTOINCREMENT");
                columns.push(Column {
                    generated,
                    name: cname,
                    ty: None,
                    type_name: Sqlite::normalize_type(&ty, None),
                    nullable: !notnull && !pk,
                    primary_key: pk,
                    auto_increment: auto,
                    default,
                    renamed_from: None,
                });
            }
            let idx = db.query(
                "SELECT name, \"unique\", origin, partial FROM pragma_index_list(?1)",
                &arg,
            )?;
            let mut indexes = Vec::new();
            for i in idx {
                let mut it = i.into_iter();
                let mut next = || it.next().ok_or_else(|| Error::Unsupported("short pragma row".into()));
                let iname = text(next()?)?;
                let unique = int(next()?)? != 0;
                let origin = text(next()?)?;
                let partial = int(next()?)? != 0;
                if origin != "c" {
                    // "pk" and "u" are the implicit indexes of PRIMARY KEY
                    // and UNIQUE constraints, which the column carries.
                    continue;
                }
                let icols = db.query(
                    "SELECT name, \"desc\" FROM pragma_index_xinfo(?1) WHERE key = 1 ORDER BY seqno",
                    &[Value::Text(iname.clone())],
                )?;
                let mut columns = Vec::new();
                let mut descending = Vec::new();
                for r in icols {
                    let mut it = r.into_iter();
                    let mut next = || it.next().ok_or_else(|| Error::Unsupported("short pragma row".into()));
                    columns.push(text(next()?)?);
                    descending.push(int(next()?)? != 0);
                }
                let predicate = if partial {
                    // SQLite keeps no parsed predicate; read it back from
                    // the statement that created the index.
                    let sql = db.query(
                        "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?1",
                        &[Value::Text(iname.clone())],
                    )?;
                    let sql = sql
                        .into_iter()
                        .next()
                        .and_then(|r| r.into_iter().next())
                        .map(opt_text)
                        .transpose()?
                        .flatten()
                        .unwrap_or_default();
                    let upper = sql.to_ascii_uppercase();
                    upper.rfind(" WHERE ").map(|at| sql[at + 7..].trim().to_string())
                } else {
                    None
                };
                let mut index = Index {
                    name: iname,
                    columns,
                    unique,
                    predicate,
                    full_text: false,
                    using: None,
                    descending,
                };
                index.normalize_order();
                indexes.push(index);
            }
            for (iname, _, col) in fts.iter().filter(|(_, t, _)| *t == name) {
                indexes.push(Index {
                    name: iname.clone(),
                    columns: vec![col.clone()],
                    unique: false,
                    predicate: None,
                    full_text: true,
                    using: None,
                    descending: Vec::new(),
                });
            }
            indexes.sort_by(|a, b| a.name.cmp(&b.name));
            let fks = db.query(
                "SELECT id, \"from\", \"table\", \"to\", on_delete FROM pragma_foreign_key_list(?1) ORDER BY id, seq",
                &arg,
            )?;
            let mut foreign_keys: Vec<(i64, ForeignKey)> = Vec::new();
            for f in fks {
                let mut it = f.into_iter();
                let mut next = || it.next().ok_or_else(|| Error::Unsupported("short pragma row".into()));
                let id = int(next()?)?;
                let from = text(next()?)?;
                let ref_table = text(next()?)?;
                let to = opt_text(next()?)?.unwrap_or_default();
                let on_delete = text(next()?)?.to_ascii_uppercase();
                match foreign_keys.iter_mut().find(|(i, _)| *i == id) {
                    Some((_, fk)) => {
                        fk.columns.push(from);
                        fk.ref_columns.push(to);
                    }
                    None => foreign_keys.push((
                        id,
                        ForeignKey {
                            name: None,
                            columns: vec![from],
                            ref_table,
                            ref_columns: vec![to],
                            on_delete,
                        },
                    )),
                }
            }
            let foreign_keys = foreign_keys.into_iter().map(|(_, f)| f).collect();
            let checks = sqlite_checks(&create_sql);
            out.push(Table {
                name,
                columns,
                indexes,
                foreign_keys,
                checks,
            });
        }
        Ok(out)
    }

    fn before_commit<E: Executor<Dialect = Self> + ?Sized>(db: &E) -> Result<()> {
        // A rebuild copies rows into a new table; a row whose parent did
        // not come along would be committed dangling. Refuse first.
        let bad = db.query("PRAGMA foreign_key_check", &[])?;
        if bad.is_empty() {
            Ok(())
        } else {
            Err(Error::Unsupported(format!(
                "migration would leave {} row(s) violating a foreign key; nothing applied",
                bad.len()
            )))
        }
    }
}

impl Introspect for Postgres {
    fn tables<E: Executor<Dialect = Self> + ?Sized>(db: &E) -> Result<Vec<Table>> {
        let tables = db.query(
            "SELECT table_name::text FROM information_schema.tables \
                 WHERE table_schema = current_schema() AND table_type = 'BASE TABLE' ORDER BY 1",
            &[],
        )?;
        let mut out: Vec<Table> = Vec::new();
        for r in tables {
            let name = text(
                r.into_iter()
                    .next()
                    .unwrap_or(Value::Null(crate::schema::ColumnType::Text)),
            )?;
            out.push(Table {
                name,
                columns: Vec::new(),
                indexes: Vec::new(),
                foreign_keys: Vec::new(),
                checks: Vec::new(),
            });
        }
        let cols = db.query(
            "SELECT c.table_name::text, c.column_name::text, CASE WHEN c.data_type = 'ARRAY' THEN c.udt_name::text ELSE c.data_type::text END, \
                        c.character_maximum_length::bigint, c.is_nullable::text, c.column_default::text, \
                        c.is_identity::text, \
                        EXISTS (SELECT 1 FROM information_schema.table_constraints tc \
                                JOIN information_schema.key_column_usage k \
                                  ON k.constraint_name = tc.constraint_name AND k.table_schema = tc.table_schema \
                                 AND k.table_name = tc.table_name \
                                WHERE tc.constraint_type = 'PRIMARY KEY' AND tc.table_schema = c.table_schema \
                                  AND tc.table_name = c.table_name AND k.column_name = c.column_name), \
                        CASE WHEN c.is_generated = 'ALWAYS' THEN c.generation_expression::text END \
                 FROM information_schema.columns c \
                 WHERE c.table_schema = current_schema() \
                 ORDER BY c.table_name, c.ordinal_position",
            &[],
        )?;
        for r in cols {
            let mut it = r.into_iter();
            let mut next = || {
                it.next()
                    .ok_or_else(|| Error::Unsupported("short catalogue row".into()))
            };
            let table = text(next()?)?;
            let name = text(next()?)?;
            let ty = text(next()?)?;
            let len = Option::<i64>::from_value(next()?)?;
            let nullable = text(next()?)? == "YES";
            let default = opt_text(next()?)?;
            let identity = text(next()?)? == "YES";
            let pk = bool::from_value(next()?)?;
            let generated = opt_text(next()?)?;
            if let Some(t) = out.iter_mut().find(|t| t.name == table) {
                t.columns.push(Column {
                    // PostgreSQL reports no default for a generated column.
                    generated,
                    name,
                    ty: None,
                    type_name: Postgres::normalize_type(&ty, len),
                    nullable,
                    primary_key: pk,
                    auto_increment: identity,
                    default,
                    renamed_from: None,
                });
            }
        }
        let idx = db.query(
            "SELECT tc.relname::text, ic.relname::text, ix.indisunique, a.attname::text, \
                        pg_get_expr(ix.indpred, ix.indrelid), am.amname::text, \
                        (ix.indoption::int2[])[k.ord - 1] & 1 = 1 \
                 FROM pg_index ix \
                 JOIN pg_class ic ON ic.oid = ix.indexrelid \
                 JOIN pg_am am ON am.oid = ic.relam \
                 JOIN pg_class tc ON tc.oid = ix.indrelid \
                 JOIN pg_namespace n ON n.oid = tc.relnamespace \
                 CROSS JOIN LATERAL unnest(ix.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) \
                 JOIN pg_attribute a ON a.attrelid = tc.oid AND a.attnum = k.attnum \
                 WHERE n.nspname = current_schema() AND NOT ix.indisprimary \
                 ORDER BY 1, 2, k.ord",
            &[],
        )?;
        for r in idx {
            let mut it = r.into_iter();
            let mut next = || {
                it.next()
                    .ok_or_else(|| Error::Unsupported("short catalogue row".into()))
            };
            let table = text(next()?)?;
            let iname = text(next()?)?;
            let unique = bool::from_value(next()?)?;
            let col = text(next()?)?;
            let predicate = opt_text(next()?)?;
            let method = text(next()?)?;
            let desc = bool::from_value(next()?)?;
            if let Some(t) = out.iter_mut().find(|t| t.name == table) {
                match t.indexes.iter_mut().find(|i| i.name == iname) {
                    Some(i) => {
                        i.columns.push(col);
                        i.descending.push(desc);
                    }
                    None => t.indexes.push(Index {
                        name: iname,
                        columns: vec![col],
                        unique,
                        predicate,
                        full_text: false,
                        using: (method != "btree").then_some(method),
                        descending: vec![desc],
                    }),
                }
            }
        }
        for t in &mut out {
            for i in &mut t.indexes {
                i.normalize_order();
            }
        }
        // Expression indexes, which the query above leaves out: a full-text
        // index is a GIN index over to_tsvector(...) of one column.
        let exprs = db.query(
            "SELECT tc.relname::text, ic.relname::text, pg_get_indexdef(ix.indexrelid) \
                 FROM pg_index ix \
                 JOIN pg_class ic ON ic.oid = ix.indexrelid \
                 JOIN pg_class tc ON tc.oid = ix.indrelid \
                 JOIN pg_namespace n ON n.oid = tc.relnamespace \
                 WHERE n.nspname = current_schema() AND NOT ix.indisprimary AND 0 = ANY (ix.indkey::int2[]) \
                 ORDER BY 1, 2",
            &[],
        )?;
        for r in exprs {
            let mut it = r.into_iter();
            let mut next = || {
                it.next()
                    .ok_or_else(|| Error::Unsupported("short catalogue row".into()))
            };
            let table = text(next()?)?;
            let iname = text(next()?)?;
            let def = text(next()?)?;
            let Some(column) = tsvector_column(&def) else {
                continue;
            };
            if let Some(t) = out.iter_mut().find(|t| t.name == table) {
                t.indexes.push(Index {
                    name: iname,
                    columns: vec![column],
                    unique: false,
                    predicate: None,
                    full_text: true,
                    using: None,
                    descending: Vec::new(),
                });
            }
        }
        let checks = db.query(
            "SELECT t.relname::text, c.conname::text, pg_get_constraintdef(c.oid) \
                 FROM pg_constraint c \
                 JOIN pg_class t ON t.oid = c.conrelid \
                 JOIN pg_namespace n ON n.oid = t.relnamespace \
                 WHERE c.contype = 'c' AND n.nspname = current_schema() \
                 ORDER BY 1, 2",
            &[],
        )?;
        for r in checks {
            let mut it = r.into_iter();
            let mut next = || {
                it.next()
                    .ok_or_else(|| Error::Unsupported("short catalogue row".into()))
            };
            let table = text(next()?)?;
            let name = text(next()?)?;
            let def = text(next()?)?;
            let expr = def
                .strip_prefix("CHECK ")
                .unwrap_or(&def)
                .trim_end_matches(" NOT VALID")
                .to_string();
            if let Some(t) = out.iter_mut().find(|t| t.name == table) {
                t.checks.push(Check { name, expr });
            }
        }
        let fks = db.query(
            "SELECT c.conname::text, t.relname::text, rt.relname::text, a.attname::text, ra.attname::text, \
                        CASE c.confdeltype WHEN 'c' THEN 'CASCADE' WHEN 'r' THEN 'RESTRICT' \
                             WHEN 'n' THEN 'SET NULL' WHEN 'd' THEN 'SET DEFAULT' ELSE 'NO ACTION' END \
                 FROM pg_constraint c \
                 JOIN pg_class t ON t.oid = c.conrelid \
                 JOIN pg_class rt ON rt.oid = c.confrelid \
                 JOIN pg_namespace n ON n.oid = t.relnamespace \
                 CROSS JOIN LATERAL unnest(c.conkey, c.confkey) WITH ORDINALITY AS k(col, refcol, ord) \
                 JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.col \
                 JOIN pg_attribute ra ON ra.attrelid = c.confrelid AND ra.attnum = k.refcol \
                 WHERE c.contype = 'f' AND n.nspname = current_schema() \
                 ORDER BY 2, 1, k.ord",
            &[],
        )?;
        for r in fks {
            let mut it = r.into_iter();
            let mut next = || {
                it.next()
                    .ok_or_else(|| Error::Unsupported("short catalogue row".into()))
            };
            let name = text(next()?)?;
            let table = text(next()?)?;
            let ref_table = text(next()?)?;
            let col = text(next()?)?;
            let ref_col = text(next()?)?;
            let on_delete = text(next()?)?;
            if let Some(t) = out.iter_mut().find(|t| t.name == table) {
                match t
                    .foreign_keys
                    .iter_mut()
                    .find(|f| f.name.as_deref() == Some(name.as_str()))
                {
                    Some(f) => {
                        f.columns.push(col);
                        f.ref_columns.push(ref_col);
                    }
                    None => t.foreign_keys.push(ForeignKey {
                        name: Some(name),
                        columns: vec![col],
                        ref_table,
                        ref_columns: vec![ref_col],
                        on_delete,
                    }),
                }
            }
        }
        Ok(out)
    }
}

/// Reads one catalogue row's values in order.
struct Cells(std::vec::IntoIter<Value>);

impl Cells {
    fn next(&mut self) -> Result<Value> {
        self.0
            .next()
            .ok_or_else(|| Error::Unsupported("short catalogue row".into()))
    }
}

/// A MySQL `COLUMN_DEFAULT` as SQL. MySQL 8 reports a literal default
/// unquoted (and an expression with `DEFAULT_GENERATED` in `EXTRA`);
/// MariaDB quotes literals itself and reports a NULL default as `NULL`.
fn mysql_default(raw: Option<String>, generated: bool, mariadb: bool) -> Option<String> {
    let d = raw?;
    if d.eq_ignore_ascii_case("null") && mariadb {
        return None;
    }
    if generated {
        if let Some(lit) = mysql_expression_literal(&d) {
            return Some(lit);
        }
    }
    if generated || mariadb || d.parse::<f64>().is_ok() || d.starts_with('\'') {
        return Some(d);
    }
    if d.eq_ignore_ascii_case("current_timestamp") || d.to_ascii_lowercase().starts_with("current_timestamp(") {
        return Some(d);
    }
    Some(format!("'{}'", d.replace('\'', "''")))
}

/// A string literal that MySQL 8 reports from an expression default, such
/// as `_utf8mb4\'it\\\'s\'` for `('it''s')`, as plain SQL.
fn mysql_expression_literal(d: &str) -> Option<String> {
    let rest = d.strip_prefix('_')?;
    let start = rest.find("\\'")?;
    if !rest[..start].chars().all(|c| c.is_ascii_alphanumeric()) {
        return None;
    }
    let body = rest[start..].strip_prefix("\\'")?.strip_suffix("\\'")?;
    let body = unescape(&unescape(body));
    Some(format!("'{}'", body.replace('\'', "''")))
}

/// One level of backslash escapes undone.
fn unescape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            if let Some(n) = chars.next() {
                out.push(n);
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// The predicate inside a live column's `IF(predicate, 1, NULL)`.
fn mysql_live_predicate(expr: &str) -> Option<String> {
    let lower = expr.to_ascii_lowercase();
    let start = lower.find("if(")? + 3;
    let end = lower.rfind(",1,null)").or_else(|| lower.rfind(", 1, null)"))?;
    Some(expr.get(start..end)?.trim().to_string())
}

impl Introspect for MySql {
    fn tables<E: Executor<Dialect = Self> + ?Sized>(db: &E) -> Result<Vec<Table>> {
        let version = db
            .query("SELECT VERSION()", &[])?
            .into_iter()
            .next()
            .and_then(|r| r.into_iter().next())
            .map(text)
            .transpose()?
            .unwrap_or_default();
        let mariadb = version.to_ascii_lowercase().contains("mariadb");
        let mut out: Vec<Table> = Vec::new();
        // (table, generated column, its expression)
        let mut live: Vec<(String, String, String)> = Vec::new();
        for r in db.query(
            "SELECT TABLE_NAME FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_NAME",
            &[],
        )? {
            let mut c = Cells(r.into_iter());
            out.push(Table {
                name: text(c.next()?)?,
                columns: Vec::new(),
                indexes: Vec::new(),
                foreign_keys: Vec::new(),
                checks: Vec::new(),
            });
        }
        for r in db.query(
            "SELECT TABLE_NAME, COLUMN_NAME, COLUMN_TYPE, CHARACTER_MAXIMUM_LENGTH, IS_NULLABLE, \
                    COLUMN_DEFAULT, EXTRA, COLUMN_KEY, GENERATION_EXPRESSION \
             FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() \
             ORDER BY TABLE_NAME, ORDINAL_POSITION",
            &[],
        )? {
            let mut c = Cells(r.into_iter());
            let table = text(c.next()?)?;
            let name = text(c.next()?)?;
            let ty = text(c.next()?)?;
            let len = Option::<i64>::from_value(c.next()?)?;
            let nullable = text(c.next()?)? == "YES";
            let default = opt_text(c.next()?)?;
            let extra = text(c.next()?)?.to_ascii_lowercase();
            let key = text(c.next()?)?;
            let generated = opt_text(c.next()?)?.unwrap_or_default();
            if extra.contains("generated") && name.ends_with("_live") && !generated.is_empty() {
                // A unique index's predicate, folded back into the index
                // below.
                live.push((table, name, generated));
                continue;
            }
            let generated = (extra.contains("stored generated") || extra.contains("virtual generated"))
                .then(|| unescape(&generated));
            if let Some(t) = out.iter_mut().find(|t| t.name == table) {
                t.columns.push(Column {
                    generated,
                    name,
                    ty: None,
                    type_name: MySql::normalize_type(&ty, len),
                    nullable,
                    primary_key: key == "PRI",
                    auto_increment: extra.contains("auto_increment"),
                    default: mysql_default(default, extra.contains("default_generated"), mariadb),
                    renamed_from: None,
                });
            }
        }
        // Foreign keys first: MySQL gives each one an index of its own name
        // when no index covers it, which is the key's, not the model's.
        for r in db.query(
            "SELECT k.CONSTRAINT_NAME, k.TABLE_NAME, k.REFERENCED_TABLE_NAME, k.COLUMN_NAME, \
                    k.REFERENCED_COLUMN_NAME, rc.DELETE_RULE \
             FROM information_schema.KEY_COLUMN_USAGE k \
             JOIN information_schema.REFERENTIAL_CONSTRAINTS rc \
               ON rc.CONSTRAINT_SCHEMA = k.CONSTRAINT_SCHEMA AND rc.CONSTRAINT_NAME = k.CONSTRAINT_NAME \
              AND rc.TABLE_NAME = k.TABLE_NAME \
             WHERE k.TABLE_SCHEMA = DATABASE() AND k.REFERENCED_TABLE_NAME IS NOT NULL \
             ORDER BY k.TABLE_NAME, k.CONSTRAINT_NAME, k.ORDINAL_POSITION",
            &[],
        )? {
            let mut c = Cells(r.into_iter());
            let name = text(c.next()?)?;
            let table = text(c.next()?)?;
            let ref_table = text(c.next()?)?;
            let col = text(c.next()?)?;
            let ref_col = text(c.next()?)?;
            let on_delete = text(c.next()?)?.to_ascii_uppercase();
            if let Some(t) = out.iter_mut().find(|t| t.name == table) {
                match t
                    .foreign_keys
                    .iter_mut()
                    .find(|f| f.name.as_deref() == Some(name.as_str()))
                {
                    Some(f) => {
                        f.columns.push(col);
                        f.ref_columns.push(ref_col);
                    }
                    None => t.foreign_keys.push(ForeignKey {
                        name: Some(name),
                        columns: vec![col],
                        ref_table,
                        ref_columns: vec![ref_col],
                        on_delete,
                    }),
                }
            }
        }
        for r in db.query(
            "SELECT TABLE_NAME, INDEX_NAME, NON_UNIQUE, COLUMN_NAME, INDEX_TYPE, COLLATION \
             FROM information_schema.STATISTICS \
             WHERE TABLE_SCHEMA = DATABASE() AND INDEX_NAME <> 'PRIMARY' \
             ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX",
            &[],
        )? {
            let mut c = Cells(r.into_iter());
            let table = text(c.next()?)?;
            let iname = text(c.next()?)?;
            let unique = int(c.next()?)? == 0;
            let col = text(c.next()?)?;
            let full_text = text(c.next()?)?.eq_ignore_ascii_case("FULLTEXT");
            let desc = opt_text(c.next()?)?.as_deref() == Some("D");
            if let Some(t) = out.iter_mut().find(|t| t.name == table) {
                if t.foreign_keys.iter().any(|f| f.name.as_deref() == Some(iname.as_str())) {
                    continue;
                }
                match t.indexes.iter_mut().find(|i| i.name == iname) {
                    Some(i) => {
                        i.columns.push(col);
                        i.descending.push(desc);
                    }
                    None => t.indexes.push(Index {
                        name: iname,
                        columns: vec![col],
                        unique,
                        predicate: None,
                        full_text,
                        using: None,
                        descending: vec![desc],
                    }),
                }
            }
        }
        for (table, col, expr) in &live {
            let Some(t) = out.iter_mut().find(|t| &t.name == table) else {
                continue;
            };
            for i in t.indexes.iter_mut().filter(|i| i.columns.last() == Some(col)) {
                i.columns.pop();
                i.descending.truncate(i.columns.len());
                i.predicate = mysql_live_predicate(expr);
            }
        }
        for t in &mut out {
            for i in &mut t.indexes {
                i.normalize_order();
            }
        }
        for r in db.query(
            "SELECT tc.TABLE_NAME, cc.CONSTRAINT_NAME, cc.CHECK_CLAUSE \
             FROM information_schema.TABLE_CONSTRAINTS tc \
             JOIN information_schema.CHECK_CONSTRAINTS cc \
               ON cc.CONSTRAINT_SCHEMA = tc.CONSTRAINT_SCHEMA AND cc.CONSTRAINT_NAME = tc.CONSTRAINT_NAME \
             WHERE tc.TABLE_SCHEMA = DATABASE() AND tc.CONSTRAINT_TYPE = 'CHECK' \
             ORDER BY 1, 2",
            &[],
        )? {
            let mut c = Cells(r.into_iter());
            let table = text(c.next()?)?;
            let name = text(c.next()?)?;
            let expr = text(c.next()?)?;
            if let Some(t) = out.iter_mut().find(|t| t.name == table) {
                // MariaDB's JSON is LONGTEXT with a check named after the
                // column: that is the column's type, not a check.
                let json_of = normalize_predicate(&expr) == format!("json_valid{}", name.to_ascii_lowercase());
                if let Some(col) = t.columns.iter_mut().find(|c| json_of && c.name == name) {
                    col.type_name = "json".into();
                    continue;
                }
                if t.checks.iter().any(|c| c.name == name) {
                    continue;
                }
                t.checks.push(Check { name, expr });
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod mysql_default_tests {
    use super::mysql_default;

    #[test]
    fn expression_literals_read_back_as_plain_sql() {
        let d = |s: &str| mysql_default(Some(s.into()), true, false);
        assert_eq!(d(r"_utf8mb4\'none\'").as_deref(), Some("'none'"));
        assert_eq!(d(r"_latin1\'it\\\'s\'").as_deref(), Some("'it''s'"));
        assert_eq!(d("1").as_deref(), Some("1"));
        assert_eq!(d("CURRENT_TIMESTAMP").as_deref(), Some("CURRENT_TIMESTAMP"));
        assert_eq!(mysql_default(Some("y".into()), false, false).as_deref(), Some("'y'"));
    }
}
