//! Reading a live schema back into [`Table`]s.

use crate::dialect::{Dialect, Postgres, Sqlite};
use crate::error::{Error, Result};
use crate::executor::{BoxFuture, Executor};
use crate::schema::{Column, ForeignKey, Index, Table};
use crate::value::{SqlType, Value};

/// A dialect whose catalogue stormbreaker can read.
pub trait Introspect: Dialect {
    /// Every table in the connection's current schema, with its columns
    /// and its non-primary-key indexes.
    fn tables<'a, E: Executor<Dialect = Self> + ?Sized>(db: &'a E) -> BoxFuture<'a, Result<Vec<Table>>>;

    /// A check run inside the migration's transaction before it commits.
    fn before_commit<'a, E: Executor<Dialect = Self> + ?Sized>(_db: &'a E) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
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

impl Introspect for Sqlite {
    fn tables<'a, E: Executor<Dialect = Self> + ?Sized>(db: &'a E) -> BoxFuture<'a, Result<Vec<Table>>> {
        Box::pin(async move {
            let names = db
                .query(
                    "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY name",
                    &[],
                )
                .await?;
            let mut out = Vec::new();
            for r in names {
                let name = text(
                    r.into_iter()
                        .next()
                        .unwrap_or(Value::Null(crate::schema::ColumnType::Text)),
                )?;
                let arg = [Value::Text(name.clone())];
                let cols = db
                    .query(
                        "SELECT name, type, \"notnull\", dflt_value, pk FROM pragma_table_info(?1) ORDER BY cid",
                        &arg,
                    )
                    .await?;
                // Whether the table was declared AUTOINCREMENT, which is the
                // only way SQLite records it.
                let sql = db
                    .query("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?1", &arg)
                    .await?;
                let create = sql
                    .into_iter()
                    .next()
                    .and_then(|r| r.into_iter().next())
                    .map(opt_text)
                    .transpose()?
                    .flatten()
                    .unwrap_or_default()
                    .to_ascii_uppercase();
                let mut columns = Vec::new();
                for c in cols {
                    let mut it = c.into_iter();
                    let mut next = || it.next().ok_or_else(|| Error::Unsupported("short pragma row".into()));
                    let cname = text(next()?)?;
                    let ty = text(next()?)?;
                    let notnull = int(next()?)? != 0;
                    let default = opt_text(next()?)?;
                    let pk = int(next()?)? != 0;
                    let auto = pk && ty.eq_ignore_ascii_case("INTEGER") && create.contains("AUTOINCREMENT");
                    columns.push(Column {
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
                let idx = db
                    .query("SELECT name, \"unique\", origin FROM pragma_index_list(?1)", &arg)
                    .await?;
                let mut indexes = Vec::new();
                for i in idx {
                    let mut it = i.into_iter();
                    let mut next = || it.next().ok_or_else(|| Error::Unsupported("short pragma row".into()));
                    let iname = text(next()?)?;
                    let unique = int(next()?)? != 0;
                    let origin = text(next()?)?;
                    if origin != "c" {
                        // "pk" and "u" are the implicit indexes of PRIMARY KEY
                        // and UNIQUE constraints, which the column carries.
                        continue;
                    }
                    let icols = db
                        .query(
                            "SELECT name FROM pragma_index_info(?1) ORDER BY seqno",
                            &[Value::Text(iname.clone())],
                        )
                        .await?;
                    let columns = icols
                        .into_iter()
                        .map(|r| {
                            text(
                                r.into_iter()
                                    .next()
                                    .unwrap_or(Value::Null(crate::schema::ColumnType::Text)),
                            )
                        })
                        .collect::<Result<Vec<_>>>()?;
                    indexes.push(Index {
                        name: iname,
                        columns,
                        unique,
                    });
                }
                indexes.sort_by(|a, b| a.name.cmp(&b.name));
                let fks = db
                    .query(
                        "SELECT id, \"from\", \"table\", \"to\" FROM pragma_foreign_key_list(?1) ORDER BY id, seq",
                        &arg,
                    )
                    .await?;
                let mut foreign_keys: Vec<(i64, ForeignKey)> = Vec::new();
                for f in fks {
                    let mut it = f.into_iter();
                    let mut next = || it.next().ok_or_else(|| Error::Unsupported("short pragma row".into()));
                    let id = int(next()?)?;
                    let from = text(next()?)?;
                    let ref_table = text(next()?)?;
                    let to = opt_text(next()?)?.unwrap_or_default();
                    match foreign_keys.iter_mut().find(|(i, _)| *i == id) {
                        Some((_, fk)) => {
                            fk.columns.push(from);
                            fk.ref_columns.push(to);
                        }
                        None => foreign_keys.push((
                            id,
                            ForeignKey {
                                columns: vec![from],
                                ref_table,
                                ref_columns: vec![to],
                            },
                        )),
                    }
                }
                let foreign_keys = foreign_keys.into_iter().map(|(_, f)| f).collect();
                out.push(Table {
                    name,
                    columns,
                    indexes,
                    foreign_keys,
                });
            }
            Ok(out)
        })
    }

    fn before_commit<'a, E: Executor<Dialect = Self> + ?Sized>(db: &'a E) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            // A rebuild copies rows into a new table; a row whose parent did
            // not come along would be committed dangling. Refuse first.
            let bad = db.query("PRAGMA foreign_key_check", &[]).await?;
            if bad.is_empty() {
                Ok(())
            } else {
                Err(Error::Unsupported(format!(
                    "migration would leave {} row(s) violating a foreign key; nothing applied",
                    bad.len()
                )))
            }
        })
    }
}

impl Introspect for Postgres {
    fn tables<'a, E: Executor<Dialect = Self> + ?Sized>(db: &'a E) -> BoxFuture<'a, Result<Vec<Table>>> {
        Box::pin(async move {
            let tables = db
                .query(
                    "SELECT table_name::text FROM information_schema.tables \
                     WHERE table_schema = current_schema() AND table_type = 'BASE TABLE' ORDER BY 1",
                    &[],
                )
                .await?;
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
                });
            }
            let cols = db
                .query(
                    "SELECT c.table_name::text, c.column_name::text, c.data_type::text, \
                            c.character_maximum_length::bigint, c.is_nullable::text, c.column_default::text, \
                            c.is_identity::text, \
                            EXISTS (SELECT 1 FROM information_schema.table_constraints tc \
                                    JOIN information_schema.key_column_usage k \
                                      ON k.constraint_name = tc.constraint_name AND k.table_schema = tc.table_schema \
                                     AND k.table_name = tc.table_name \
                                    WHERE tc.constraint_type = 'PRIMARY KEY' AND tc.table_schema = c.table_schema \
                                      AND tc.table_name = c.table_name AND k.column_name = c.column_name) \
                     FROM information_schema.columns c \
                     WHERE c.table_schema = current_schema() \
                     ORDER BY c.table_name, c.ordinal_position",
                    &[],
                )
                .await?;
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
                if let Some(t) = out.iter_mut().find(|t| t.name == table) {
                    t.columns.push(Column {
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
            let idx = db
                .query(
                    "SELECT tc.relname::text, ic.relname::text, ix.indisunique, a.attname::text \
                     FROM pg_index ix \
                     JOIN pg_class ic ON ic.oid = ix.indexrelid \
                     JOIN pg_class tc ON tc.oid = ix.indrelid \
                     JOIN pg_namespace n ON n.oid = tc.relnamespace \
                     CROSS JOIN LATERAL unnest(ix.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) \
                     JOIN pg_attribute a ON a.attrelid = tc.oid AND a.attnum = k.attnum \
                     WHERE n.nspname = current_schema() AND NOT ix.indisprimary \
                     ORDER BY 1, 2, k.ord",
                    &[],
                )
                .await?;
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
                if let Some(t) = out.iter_mut().find(|t| t.name == table) {
                    match t.indexes.iter_mut().find(|i| i.name == iname) {
                        Some(i) => i.columns.push(col),
                        None => t.indexes.push(Index {
                            name: iname,
                            columns: vec![col],
                            unique,
                        }),
                    }
                }
            }
            Ok(out)
        })
    }
}
