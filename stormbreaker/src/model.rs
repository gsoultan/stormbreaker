//! Models, the typed CRUD every model gets, and lifecycle hooks.

use std::future::Future;
use std::hash::{Hash, Hasher};

use crate::cache;
use crate::dialect::Dialect;
use crate::error::{DecodeError, Error, Result};
use crate::executor::Executor;
use crate::query::{AnyCol, Select};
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

    // The lifecycle hooks, as CRUD calls them. The derive forwards these to
    // the model's `Hooks` impl when the struct says `#[storm(hooks)]`;
    // otherwise they are these no-ops, which compile to nothing.

    #[doc(hidden)]
    fn __before_create<'a, E: Executor + ?Sized>(
        &'a mut self,
        _db: &'a E,
    ) -> impl Future<Output = Result<()>> + Send + 'a {
        async { Ok(()) }
    }
    #[doc(hidden)]
    fn __after_create<'a, E: Executor + ?Sized>(
        &'a mut self,
        _db: &'a E,
    ) -> impl Future<Output = Result<()>> + Send + 'a {
        async { Ok(()) }
    }
    #[doc(hidden)]
    fn __before_update<'a, E: Executor + ?Sized>(
        &'a mut self,
        _db: &'a E,
    ) -> impl Future<Output = Result<()>> + Send + 'a {
        async { Ok(()) }
    }
    #[doc(hidden)]
    fn __after_update<'a, E: Executor + ?Sized>(
        &'a mut self,
        _db: &'a E,
    ) -> impl Future<Output = Result<()>> + Send + 'a {
        async { Ok(()) }
    }
    #[doc(hidden)]
    fn __before_delete<'a, E: Executor + ?Sized>(&'a self, _db: &'a E) -> impl Future<Output = Result<()>> + Send + 'a {
        async { Ok(()) }
    }
    #[doc(hidden)]
    fn __after_delete<'a, E: Executor + ?Sized>(&'a self, _db: &'a E) -> impl Future<Output = Result<()>> + Send + 'a {
        async { Ok(()) }
    }
    #[doc(hidden)]
    fn __after_find<'a, E: Executor + ?Sized>(
        &'a mut self,
        _db: &'a E,
    ) -> impl Future<Output = Result<()>> + Send + 'a {
        async { Ok(()) }
    }
}

/// Lifecycle hooks: storm's `hooks.Lifecycle`. Implement the ones you need
/// and put `#[storm(hooks)]` on the struct.
///
/// Every hook receives the executor the call was given, so a hook that
/// writes does so in the caller's transaction. An error from a `before_`
/// hook stops the write before anything is sent; an error from an `after_`
/// hook is returned after the statement ran — inside a transaction, the
/// caller's rollback undoes it.
///
/// ```ignore
/// #[derive(Model)]
/// #[storm(hooks)]
/// struct Article { #[storm(primary_key, auto_increment)] id: i64, slug: String }
///
/// impl Hooks for Article {
///     async fn before_create<E: Executor + ?Sized>(&mut self, _db: &E) -> Result<()> {
///         self.slug = self.slug.to_lowercase();
///         Ok(())
///     }
/// }
/// ```
///
/// Which calls run which hook: `insert`, `insert_many` and `upsert` run
/// `before_create`/`after_create`; `update` runs `before_update`/
/// `after_update`; `delete` and `force_delete` by key run `before_delete`/
/// `after_delete`; `find`, `get`, `all` and `first` run `after_find` on each
/// row. Set-based `Select::update`/`delete` run none: they have no rows.
pub trait Hooks: Model {
    fn before_create<E: Executor + ?Sized>(&mut self, _db: &E) -> impl Future<Output = Result<()>> + Send {
        async { Ok(()) }
    }
    fn after_create<E: Executor + ?Sized>(&mut self, _db: &E) -> impl Future<Output = Result<()>> + Send {
        async { Ok(()) }
    }
    fn before_update<E: Executor + ?Sized>(&mut self, _db: &E) -> impl Future<Output = Result<()>> + Send {
        async { Ok(()) }
    }
    fn after_update<E: Executor + ?Sized>(&mut self, _db: &E) -> impl Future<Output = Result<()>> + Send {
        async { Ok(()) }
    }
    fn before_delete<E: Executor + ?Sized>(&self, _db: &E) -> impl Future<Output = Result<()>> + Send {
        async { Ok(()) }
    }
    fn after_delete<E: Executor + ?Sized>(&self, _db: &E) -> impl Future<Output = Result<()>> + Send {
        async { Ok(()) }
    }
    fn after_find<E: Executor + ?Sized>(&mut self, _db: &E) -> impl Future<Output = Result<()>> + Send {
        async { Ok(()) }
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
    Insert(usize),
    UpdateByKey,
    DeleteByKey,
    SoftDeleteByKey,
    RestoreByKey,
    FindByKey,
    Upsert(Vec<usize>, Vec<usize>),
}

fn key_of<M: Model>() -> Result<(usize, &'static str)> {
    M::TABLE
        .primary_key()
        .map(|(i, c)| (i, c.name))
        .ok_or_else(|| Error::Unsupported(format!("table {} has no primary key", M::TABLE.name)))
}

fn shape(s: &Stmt) -> u64 {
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

/// `INSERT INTO t (non-generated columns) VALUES (...), (...)` for `rows`
/// rows, with `RETURNING` the generated key when there is one.
fn insert_head<D: Dialect>(t: &TableDef, rows: usize) -> String {
    let mut s = String::from("INSERT INTO ");
    D::quote(&mut s, t.name);
    let cols: Vec<_> = t.columns.iter().filter(|c| !c.auto_increment).collect();
    if cols.is_empty() {
        s.push_str(" DEFAULT VALUES");
        return s;
    }
    s.push_str(" (");
    for (i, c) in cols.iter().enumerate() {
        if i > 0 {
            s.push_str(", ");
        }
        D::quote(&mut s, c.name);
    }
    s.push_str(") VALUES ");
    let mut n = 0;
    for r in 0..rows {
        if r > 0 {
            s.push_str(", ");
        }
        s.push('(');
        for i in 0..cols.len() {
            if i > 0 {
                s.push_str(", ");
            }
            n += 1;
            D::placeholder(&mut s, n);
        }
        s.push(')');
    }
    s
}

fn returning<D: Dialect>(s: &mut String, t: &TableDef) {
    if let Some(c) = t.columns.iter().find(|c| c.auto_increment) {
        s.push_str(" RETURNING ");
        D::quote(s, c.name);
    }
}

fn insert_args<M: Model>(m: &M) -> Vec<Value> {
    m.to_values()
        .into_iter()
        .zip(M::TABLE.columns)
        .filter(|(_, c)| !c.auto_increment)
        .map(|(v, _)| v)
        .collect()
}

fn needs_returning<M: Model, D: Dialect>() -> Result<bool> {
    let auto = M::TABLE.columns.iter().any(|c| c.auto_increment);
    if auto && !D::RETURNING {
        return Err(Error::Unsupported(format!(
            "reading back a generated key on {}",
            D::NAME
        )));
    }
    Ok(auto)
}

/// What an upsert does when the row's conflict target already exists.
#[derive(Debug)]
pub struct OnConflict<M> {
    target: Vec<usize>,
    update: Vec<usize>,
    _m: std::marker::PhantomData<fn() -> M>,
}

impl<M: Model> OnConflict<M> {
    /// Conflict on these columns. They must be a unique index of the model
    /// (the primary key, a `unique` column, or a unique `index(...)`); on a
    /// soft-delete table the index is scoped to live rows and so is the
    /// conflict.
    pub fn columns(target: impl IntoIterator<Item = AnyCol<M>>) -> Self {
        OnConflict {
            target: target.into_iter().map(|c| c.index).collect(),
            update: Vec::new(),
            _m: Default::default(),
        }
    }

    /// On conflict, overwrite these columns with the new row's values.
    pub fn update(mut self, cols: impl IntoIterator<Item = AnyCol<M>>) -> Self {
        self.update = cols.into_iter().map(|c| c.index).collect();
        self
    }

    /// On conflict, overwrite every column that is not the key or the target.
    pub fn update_all(mut self) -> Self {
        self.update = M::TABLE
            .columns
            .iter()
            .enumerate()
            .filter(|(i, c)| !c.primary_key && !self.target.contains(i))
            .map(|(i, _)| i)
            .collect();
        self
    }

    /// The unique index the target names, and its predicate if partial.
    fn index(&self) -> Result<Option<String>> {
        let t = M::TABLE;
        let names: Vec<&str> = self.target.iter().map(|i| t.columns[*i].name).collect();
        if let [i] = self.target[..] {
            if t.columns[i].primary_key {
                return Ok(None);
            }
        }
        t.to_table()
            .indexes
            .into_iter()
            .find(|ix| ix.unique && ix.columns.iter().map(String::as_str).eq(names.iter().copied()))
            .map(|ix| ix.predicate)
            .ok_or_else(|| {
                Error::Unsupported(format!(
                    "({}) is not a unique index of {}, so it cannot be a conflict target",
                    names.join(", "),
                    t.name
                ))
            })
    }
}

/// Create, read, update and delete by primary key. Implemented for every
/// [`Model`].
pub trait Crud: Model {
    /// Inserts the row. A database-generated key is written back.
    fn insert<'a, E: Executor + ?Sized>(&'a mut self, db: &'a E) -> impl Future<Output = Result<()>> + Send + 'a;

    /// Inserts rows in as few statements as the engine's parameter limit
    /// allows, writing generated keys back in order.
    fn insert_many<'a, E: Executor + ?Sized>(
        rows: &'a mut [Self],
        db: &'a E,
    ) -> impl Future<Output = Result<()>> + Send + 'a;

    /// Inserts the row, or on a conflict does what `on` says. Returns
    /// whether a row was written: `false` means a do-nothing conflict.
    fn upsert<'a, E: Executor + ?Sized>(
        &'a mut self,
        db: &'a E,
        on: OnConflict<Self>,
    ) -> impl Future<Output = Result<bool>> + Send + 'a;

    /// Updates every non-key column of the row with this key. Returns the
    /// number of rows changed: zero means no row had the key.
    fn update<'a, E: Executor + ?Sized>(&'a mut self, db: &'a E) -> impl Future<Output = Result<u64>> + Send + 'a;

    /// Deletes the row with this key — on a soft-delete table, marks it
    /// deleted.
    fn delete<'a, E: Executor + ?Sized>(&'a self, db: &'a E) -> impl Future<Output = Result<u64>> + Send + 'a;

    /// Removes the row for good, soft-delete table or not.
    fn force_delete<'a, E: Executor + ?Sized>(&'a self, db: &'a E) -> impl Future<Output = Result<u64>> + Send + 'a;

    /// Clears the soft-delete marker of the row with this key.
    fn restore<'a, E: Executor + ?Sized>(&'a self, db: &'a E) -> impl Future<Output = Result<u64>> + Send + 'a;

    /// Finds the row with this key. A soft-deleted row is not found.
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

fn by_key<M: Model, D: Dialect>(head: &str, kname: &str, soft: Option<bool>) -> String {
    let mut s = String::from(head);
    D::quote(&mut s, M::TABLE.name);
    if let (Some(deleted), Some(c)) = (soft, M::TABLE.soft_delete()) {
        s.push_str(" SET ");
        D::quote(&mut s, c.name);
        s.push_str(if deleted { " = CURRENT_TIMESTAMP" } else { " = NULL" });
    }
    s.push_str(" WHERE ");
    D::quote(&mut s, kname);
    s.push_str(" = ");
    D::placeholder(&mut s, 1);
    if let (Some(deleted), Some(c)) = (soft, M::TABLE.soft_delete()) {
        s.push_str(" AND ");
        D::quote(&mut s, c.name);
        s.push_str(if deleted { " IS NULL" } else { " IS NOT NULL" });
    }
    s
}

/// The most bind parameters one statement may carry on any engine
/// stormbreaker targets (SQLite's default is 32766, PostgreSQL's 65535).
const MAX_PARAMS: usize = 32_000;

// The futures are written out so their `Send` bound is part of the contract.
#[allow(clippy::manual_async_fn)]
impl<M: Model> Crud for M {
    fn insert<'a, E: Executor + ?Sized>(&'a mut self, db: &'a E) -> impl Future<Output = Result<()>> + Send + 'a {
        async move {
            let auto = needs_returning::<M, E::Dialect>()?;
            self.__before_create(db).await?;
            let sql = cache::sql_for::<M, E::Dialect>(shape(&Stmt::Insert(1)), || {
                let mut s = insert_head::<E::Dialect>(M::TABLE, 1);
                returning::<E::Dialect>(&mut s, M::TABLE);
                s
            });
            let args = insert_args(self);
            if auto {
                let mut rows = db.query(&sql, &args).await?;
                let key = rows.pop().and_then(|r| r.into_iter().next()).ok_or(Error::NotFound)?;
                self.set_generated_key(key)?;
            } else {
                db.execute(&sql, &args).await?;
            }
            self.__after_create(db).await
        }
    }

    fn insert_many<'a, E: Executor + ?Sized>(
        rows: &'a mut [Self],
        db: &'a E,
    ) -> impl Future<Output = Result<()>> + Send + 'a {
        async move {
            let auto = needs_returning::<M, E::Dialect>()?;
            for r in rows.iter_mut() {
                r.__before_create(db).await?;
            }
            let per_row = M::TABLE.columns.iter().filter(|c| !c.auto_increment).count().max(1);
            let chunk = (MAX_PARAMS / per_row).clamp(1, 1000);
            for part in rows.chunks_mut(chunk) {
                let sql = cache::sql_for::<M, E::Dialect>(shape(&Stmt::Insert(part.len())), || {
                    let mut s = insert_head::<E::Dialect>(M::TABLE, part.len());
                    returning::<E::Dialect>(&mut s, M::TABLE);
                    s
                });
                let args: Vec<Value> = part.iter().flat_map(insert_args).collect();
                if auto {
                    // A multi-row VALUES list returns its keys in row order
                    // on both PostgreSQL and SQLite.
                    let keys = db.query(&sql, &args).await?;
                    if keys.len() != part.len() {
                        return Err(Error::Unsupported(format!(
                            "insert returned {} keys for {} rows",
                            keys.len(),
                            part.len()
                        )));
                    }
                    for (r, k) in part.iter_mut().zip(keys) {
                        r.set_generated_key(k.into_iter().next().ok_or(Error::NotFound)?)?;
                    }
                } else {
                    db.execute(&sql, &args).await?;
                }
            }
            for r in rows.iter_mut() {
                r.__after_create(db).await?;
            }
            Ok(())
        }
    }

    fn upsert<'a, E: Executor + ?Sized>(
        &'a mut self,
        db: &'a E,
        on: OnConflict<Self>,
    ) -> impl Future<Output = Result<bool>> + Send + 'a {
        async move {
            let auto = needs_returning::<M, E::Dialect>()?;
            let predicate = on.index()?;
            self.__before_create(db).await?;
            let t = M::TABLE;
            let sql =
                cache::sql_for::<M, E::Dialect>(shape(&Stmt::Upsert(on.target.clone(), on.update.clone())), || {
                    let mut s = insert_head::<E::Dialect>(t, 1);
                    let target: Vec<&str> = on.target.iter().map(|i| t.columns[*i].name).collect();
                    let update: Vec<&str> = on.update.iter().map(|i| t.columns[*i].name).collect();
                    <E::Dialect as Dialect>::on_conflict(&mut s, &target, predicate.as_deref(), &update);
                    returning::<E::Dialect>(&mut s, t);
                    s
                });
            let args = insert_args(self);
            let written = if auto {
                // DO NOTHING on a conflict returns no row.
                match db.query(&sql, &args).await?.pop().and_then(|r| r.into_iter().next()) {
                    Some(key) => {
                        self.set_generated_key(key)?;
                        true
                    }
                    None => false,
                }
            } else {
                db.execute(&sql, &args).await? > 0
            };
            if written {
                self.__after_create(db).await?;
            }
            Ok(written)
        }
    }

    fn update<'a, E: Executor + ?Sized>(&'a mut self, db: &'a E) -> impl Future<Output = Result<u64>> + Send + 'a {
        async move {
            let (ki, kname) = key_of::<M>()?;
            self.__before_update(db).await?;
            let t = M::TABLE;
            let sql = cache::sql_for::<M, E::Dialect>(shape(&Stmt::UpdateByKey), || {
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
            let n = db.execute(&sql, &vals).await?;
            self.__after_update(db).await?;
            Ok(n)
        }
    }

    fn delete<'a, E: Executor + ?Sized>(&'a self, db: &'a E) -> impl Future<Output = Result<u64>> + Send + 'a {
        async move {
            if M::TABLE.soft_delete().is_none() {
                return self.force_delete(db).await;
            }
            let (ki, kname) = key_of::<M>()?;
            self.__before_delete(db).await?;
            let sql = cache::sql_for::<M, E::Dialect>(shape(&Stmt::SoftDeleteByKey), || {
                by_key::<M, E::Dialect>("UPDATE ", kname, Some(true))
            });
            let n = db.execute(&sql, &[self.to_values().swap_remove(ki)]).await?;
            self.__after_delete(db).await?;
            Ok(n)
        }
    }

    fn force_delete<'a, E: Executor + ?Sized>(&'a self, db: &'a E) -> impl Future<Output = Result<u64>> + Send + 'a {
        async move {
            let (ki, kname) = key_of::<M>()?;
            self.__before_delete(db).await?;
            let sql = cache::sql_for::<M, E::Dialect>(shape(&Stmt::DeleteByKey), || {
                by_key::<M, E::Dialect>("DELETE FROM ", kname, None)
            });
            let n = db.execute(&sql, &[self.to_values().swap_remove(ki)]).await?;
            self.__after_delete(db).await?;
            Ok(n)
        }
    }

    fn restore<'a, E: Executor + ?Sized>(&'a self, db: &'a E) -> impl Future<Output = Result<u64>> + Send + 'a {
        async move {
            if M::TABLE.soft_delete().is_none() {
                return Err(Error::Unsupported(format!(
                    "{} has no soft_delete column",
                    M::TABLE.name
                )));
            }
            let (ki, kname) = key_of::<M>()?;
            let sql = cache::sql_for::<M, E::Dialect>(shape(&Stmt::RestoreByKey), || {
                by_key::<M, E::Dialect>("UPDATE ", kname, Some(false))
            });
            db.execute(&sql, &[self.to_values().swap_remove(ki)]).await
        }
    }

    fn find<'a, E: Executor + ?Sized, K: SqlType + Send + 'a>(
        db: &'a E,
        key: K,
    ) -> impl Future<Output = Result<Option<Self>>> + Send + 'a {
        async move {
            let (_, kname) = key_of::<M>()?;
            let sql = cache::sql_for::<M, E::Dialect>(shape(&Stmt::FindByKey), || {
                let mut s = String::from("SELECT ");
                select_list::<E::Dialect>(&mut s, M::TABLE);
                s.push_str(" FROM ");
                <E::Dialect as Dialect>::quote(&mut s, M::TABLE.name);
                s.push_str(" WHERE ");
                <E::Dialect as Dialect>::quote(&mut s, kname);
                s.push_str(" = ");
                <E::Dialect as Dialect>::placeholder(&mut s, 1);
                if let Some(c) = M::TABLE.soft_delete() {
                    s.push_str(" AND ");
                    <E::Dialect as Dialect>::quote(&mut s, c.name);
                    s.push_str(" IS NULL");
                }
                s
            });
            let rows = db.query(&sql, &[key.to_value()]).await?;
            let mut found = rows.into_iter().next().map(M::from_row).transpose()?;
            if let Some(m) = &mut found {
                m.__after_find(db).await?;
            }
            Ok(found)
        }
    }
}
