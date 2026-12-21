//! Models and the typed CRUD every model gets.

use std::future::Future;
use std::hash::{Hash, Hasher};

use crate::cache;
use crate::dialect::Dialect;
use crate::error::{DecodeError, Error, Result};
use crate::executor::Executor;
use crate::query::Select;
use crate::schema::TableDef;
use crate::value::{Row, SqlType, Value};

/// A struct mapped to a table. Derive it with `#[derive(Model)]`; the
/// implementation is generated at compile time and uses no reflection.
pub trait Model: Sized + Send + Sync + 'static {
    /// The table, built by the compiler in a const context.
    const TABLE: &'static TableDef;

    /// Decodes a row selected with every column, in declaration order.
    fn from_row(row: Row) -> Result<Self>;

    /// Every column's value, in declaration order.
    fn to_values(&self) -> Vec<Value>;

    /// Stores a key the database generated on insert.
    fn set_generated_key(&mut self, value: Value) -> Result<()>;

    /// Starts a query over this model's table.
    fn query() -> Select<Self> {
        Select::new()
    }
}

/// Reads the next column for a generated `from_row`.
#[doc(hidden)]
pub fn take<T: SqlType>(it: &mut std::vec::IntoIter<Value>, column: &'static str) -> Result<T> {
    let v = it.next().ok_or_else(|| {
        Error::Decode(DecodeError {
            column: Some(column),
            expected: "a value",
            found: "end of row".into(),
        })
    })?;
    T::from_value(v).map_err(|e| Error::Decode(e.in_column(column)))
}

#[derive(Hash)]
enum Stmt {
    Insert,
    UpdateByKey,
    DeleteByKey,
    FindByKey,
}

fn key_of<M: Model>() -> Result<(usize, &'static str)> {
    M::TABLE
        .primary_key()
        .map(|(i, c)| (i, c.name))
        .ok_or_else(|| Error::Unsupported(format!("table {} has no primary key", M::TABLE.name)))
}

fn shape(s: Stmt) -> u64 {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    "model".hash(&mut h);
    s.hash(&mut h);
    h.finish()
}

pub(crate) fn select_list<D: Dialect>(buf: &mut String, t: &TableDef) {
    for (i, c) in t.columns.iter().enumerate() {
        if i > 0 {
            buf.push_str(", ");
        }
        D::quote(buf, c.name);
    }
}

fn insert_sql<M: Model, D: Dialect>() -> String {
    let t = M::TABLE;
    let mut s = String::from("INSERT INTO ");
    D::quote(&mut s, t.name);
    let cols: Vec<_> = t.columns.iter().filter(|c| !c.auto_increment).collect();
    if cols.is_empty() {
        s.push_str(" DEFAULT VALUES");
    } else {
        s.push_str(" (");
        for (i, c) in cols.iter().enumerate() {
            if i > 0 {
                s.push_str(", ");
            }
            D::quote(&mut s, c.name);
        }
        s.push_str(") VALUES (");
        for i in 0..cols.len() {
            if i > 0 {
                s.push_str(", ");
            }
            D::placeholder(&mut s, i + 1);
        }
        s.push(')');
    }
    if let Some(c) = t.columns.iter().find(|c| c.auto_increment) {
        s.push_str(" RETURNING ");
        D::quote(&mut s, c.name);
    }
    s
}

/// Create, read, update and delete by primary key. Implemented for every
/// [`Model`].
pub trait Crud: Model {
    /// Inserts the row. A database-generated key is written back.
    fn insert<'a, E: Executor + ?Sized>(&'a mut self, db: &'a E) -> impl Future<Output = Result<()>> + Send + 'a;

    /// Updates every non-key column of the row with this key. Returns the
    /// number of rows changed: zero means no row had the key.
    fn update<'a, E: Executor + ?Sized>(&'a self, db: &'a E) -> impl Future<Output = Result<u64>> + Send + 'a;

    /// Deletes the row with this key.
    fn delete<'a, E: Executor + ?Sized>(&'a self, db: &'a E) -> impl Future<Output = Result<u64>> + Send + 'a;

    /// Finds the row with this key.
    fn find<'a, E: Executor + ?Sized, K: SqlType + Send + 'a>(
        db: &'a E,
        key: K,
    ) -> impl Future<Output = Result<Option<Self>>> + Send + 'a;

    /// Finds the row with this key, or returns [`Error::NotFound`].
    fn get<'a, E: Executor + ?Sized, K: SqlType + Send + 'a>(
        db: &'a E,
        key: K,
    ) -> impl Future<Output = Result<Self>> + Send + 'a {
        async move { Self::find(db, key).await?.ok_or(Error::NotFound) }
    }
}

// The futures are written out so their `Send` bound is part of the contract.
#[allow(clippy::manual_async_fn)]
impl<M: Model> Crud for M {
    fn insert<'a, E: Executor + ?Sized>(&'a mut self, db: &'a E) -> impl Future<Output = Result<()>> + Send + 'a {
        async move {
            let t = M::TABLE;
            let auto = t.columns.iter().any(|c| c.auto_increment);
            if auto && !<E::Dialect as Dialect>::RETURNING {
                return Err(Error::Unsupported(format!(
                    "reading back a generated key on {}",
                    <E::Dialect as Dialect>::NAME
                )));
            }
            let sql = cache::sql_for::<M, E::Dialect>(shape(Stmt::Insert), insert_sql::<M, E::Dialect>);
            let args: Vec<Value> = self
                .to_values()
                .into_iter()
                .zip(t.columns)
                .filter(|(_, c)| !c.auto_increment)
                .map(|(v, _)| v)
                .collect();
            if auto {
                let mut rows = db.query(&sql, &args).await?;
                let key = rows.pop().and_then(|r| r.into_iter().next()).ok_or(Error::NotFound)?;
                self.set_generated_key(key)
            } else {
                db.execute(&sql, &args).await.map(drop)
            }
        }
    }

    fn update<'a, E: Executor + ?Sized>(&'a self, db: &'a E) -> impl Future<Output = Result<u64>> + Send + 'a {
        async move {
            let (ki, kname) = key_of::<M>()?;
            let t = M::TABLE;
            let sql = cache::sql_for::<M, E::Dialect>(shape(Stmt::UpdateByKey), || {
                let mut s = String::from("UPDATE ");
                <E::Dialect as Dialect>::quote(&mut s, t.name);
                s.push_str(" SET ");
                let mut n = 0;
                for (i, c) in t.columns.iter().enumerate() {
                    if i == ki {
                        continue;
                    }
                    if n > 0 {
                        s.push_str(", ");
                    }
                    n += 1;
                    <E::Dialect as Dialect>::quote(&mut s, c.name);
                    s.push_str(" = ");
                    <E::Dialect as Dialect>::placeholder(&mut s, n);
                }
                s.push_str(" WHERE ");
                <E::Dialect as Dialect>::quote(&mut s, kname);
                s.push_str(" = ");
                <E::Dialect as Dialect>::placeholder(&mut s, n + 1);
                s
            });
            let mut vals = self.to_values();
            let key = vals.remove(ki);
            vals.push(key);
            db.execute(&sql, &vals).await
        }
    }

    fn delete<'a, E: Executor + ?Sized>(&'a self, db: &'a E) -> impl Future<Output = Result<u64>> + Send + 'a {
        async move {
            let (ki, kname) = key_of::<M>()?;
            let sql = cache::sql_for::<M, E::Dialect>(shape(Stmt::DeleteByKey), || {
                let mut s = String::from("DELETE FROM ");
                <E::Dialect as Dialect>::quote(&mut s, M::TABLE.name);
                s.push_str(" WHERE ");
                <E::Dialect as Dialect>::quote(&mut s, kname);
                s.push_str(" = ");
                <E::Dialect as Dialect>::placeholder(&mut s, 1);
                s
            });
            let key = self.to_values().swap_remove(ki);
            db.execute(&sql, &[key]).await
        }
    }

    fn find<'a, E: Executor + ?Sized, K: SqlType + Send + 'a>(
        db: &'a E,
        key: K,
    ) -> impl Future<Output = Result<Option<Self>>> + Send + 'a {
        async move {
            let (_, kname) = key_of::<M>()?;
            let sql = cache::sql_for::<M, E::Dialect>(shape(Stmt::FindByKey), || {
                let mut s = String::from("SELECT ");
                select_list::<E::Dialect>(&mut s, M::TABLE);
                s.push_str(" FROM ");
                <E::Dialect as Dialect>::quote(&mut s, M::TABLE.name);
                s.push_str(" WHERE ");
                <E::Dialect as Dialect>::quote(&mut s, kname);
                s.push_str(" = ");
                <E::Dialect as Dialect>::placeholder(&mut s, 1);
                s
            });
            let rows = db.query(&sql, &[key.to_value()]).await?;
            rows.into_iter().next().map(M::from_row).transpose()
        }
    }
}
