//! Models, the typed CRUD every model gets, and lifecycle hooks.

use std::hash::{Hash, Hasher};

use crate::cache;
use crate::dialect::Dialect;
use crate::error::{DecodeError, Error, Result};
use crate::executor::{Executor, MAX_PARAMS};
use crate::query::{AnyCol, Select, Stmt as QStmt};
use crate::schema::{ColumnType, TableDef};
use crate::value::{Row, SqlType, Value};

/// A struct mapped to a table. Derive it with `#[derive(Model)]`; the
/// implementation is generated at compile time and uses no reflection.
pub trait Model: Sized + Send + Sync + 'static {
    /// The table, built by the compiler in a const context.
    const TABLE: &'static TableDef;

    /// Where the rows live: [`Unsharded`](crate::shard::Unsharded), or
    /// [`Sharded`](crate::shard::Sharded) for a model with a
    /// `#[storm(shard_key)]` field, whose queries then need a
    /// [`Bound`](crate::shard::Bound) executor.
    type Shard: crate::shard::Placement;

    /// Decodes a row selected with every column, in declaration order.
    fn from_row(row: Row) -> Result<Self>;

    /// Builds the model from a row's values as an executor streams them,
    /// without a [`Row`] in between. The derive implements it; the default
    /// collects the row and calls [`from_row`](Self::from_row).
    fn from_values(values: &mut dyn Iterator<Item = Result<Value>>) -> Result<Self> {
        Self::from_row(values.collect::<Result<Row>>()?)
    }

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
    fn __before_create<E: Executor + ?Sized>(&mut self, _db: &E) -> Result<()> {
        Ok(())
    }
    #[doc(hidden)]
    fn __after_create<E: Executor + ?Sized>(&mut self, _db: &E) -> Result<()> {
        Ok(())
    }
    #[doc(hidden)]
    fn __before_update<E: Executor + ?Sized>(&mut self, _db: &E) -> Result<()> {
        Ok(())
    }
    #[doc(hidden)]
    fn __after_update<E: Executor + ?Sized>(&mut self, _db: &E) -> Result<()> {
        Ok(())
    }
    #[doc(hidden)]
    fn __before_delete<E: Executor + ?Sized>(&self, _db: &E) -> Result<()> {
        Ok(())
    }
    #[doc(hidden)]
    fn __after_delete<E: Executor + ?Sized>(&self, _db: &E) -> Result<()> {
        Ok(())
    }
    #[doc(hidden)]
    fn __after_find<E: Executor + ?Sized>(&mut self, _db: &E) -> Result<()> {
        Ok(())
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
///     fn before_create<E: Executor + ?Sized>(&mut self, _db: &E) -> Result<()> {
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
    fn before_create<E: Executor + ?Sized>(&mut self, _db: &E) -> Result<()> {
        Ok(())
    }
    fn after_create<E: Executor + ?Sized>(&mut self, _db: &E) -> Result<()> {
        Ok(())
    }
    fn before_update<E: Executor + ?Sized>(&mut self, _db: &E) -> Result<()> {
        Ok(())
    }
    fn after_update<E: Executor + ?Sized>(&mut self, _db: &E) -> Result<()> {
        Ok(())
    }
    fn before_delete<E: Executor + ?Sized>(&self, _db: &E) -> Result<()> {
        Ok(())
    }
    fn after_delete<E: Executor + ?Sized>(&self, _db: &E) -> Result<()> {
        Ok(())
    }
    fn after_find<E: Executor + ?Sized>(&mut self, _db: &E) -> Result<()> {
        Ok(())
    }
}

/// Reads the next streamed column for a generated `from_values`.
#[doc(hidden)]
pub fn take_next<T: SqlType>(it: &mut dyn Iterator<Item = Result<Value>>, column: &'static str) -> Result<T> {
    let v = it.next().ok_or_else(|| {
        Error::Decode(DecodeError {
            column: Some(column),
            expected: "a value",
            found: "end of row".into(),
        })
    })??;
    T::from_value(v).map_err(|e| Error::Decode(e.in_column(column)))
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
    /// UPDATE ... SET these columns WHERE key = ?.
    UpdateByKey(Vec<usize>),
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
    let cols: Vec<_> = t.columns.iter().filter(|c| inserted(c)).collect();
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
    if !D::RETURNING {
        return;
    }
    if let Some(c) = t.columns.iter().find(|c| c.auto_increment) {
        s.push_str(" RETURNING ");
        D::quote(s, c.name);
    }
}

/// `UPDATE t SET <cols> WHERE key = ?` for model `m`. An empty column list
/// sends nothing.
fn update_columns<M: Model, E: Executor + ?Sized>(m: &M, db: &E, cols: &[usize]) -> Result<u64> {
    match update_stmt::<M, E::Dialect>(m, cols)? {
        Some((sql, args)) => db.execute(&sql, &args),
        None => Ok(0),
    }
}

// The statements behind each CRUD call, shared by the blocking calls here
// and the async ones in `aio`.

/// `UPDATE ... SET cols WHERE key = ?`; `None` when there is nothing to set.
pub(crate) fn update_stmt<M: Model, D: Dialect>(m: &M, cols: &[usize]) -> Result<Option<QStmt>> {
    // The database writes a generated column; an update leaves it out.
    let writable: Vec<usize>;
    let cols = if cols.iter().all(|i| M::TABLE.writable(*i)) {
        cols
    } else {
        writable = cols.iter().copied().filter(|i| M::TABLE.writable(*i)).collect();
        &writable
    };
    if cols.is_empty() {
        return Ok(None);
    }
    let (ki, kname) = key_of::<M>()?;
    let t = M::TABLE;
    let sql = cache::sql_for::<M, D>(shape(&Stmt::UpdateByKey(cols.to_vec())), || {
        let mut s = String::from("UPDATE ");
        D::quote(&mut s, t.name);
        s.push_str(" SET ");
        for (n, i) in cols.iter().enumerate() {
            if n > 0 {
                s.push_str(", ");
            }
            D::quote(&mut s, t.columns[*i].name);
            s.push_str(" = ");
            D::placeholder(&mut s, n + 1);
        }
        s.push_str(" WHERE ");
        D::quote(&mut s, kname);
        s.push_str(" = ");
        D::placeholder(&mut s, cols.len() + 1);
        s
    });
    let mut vals = m.to_values();
    let mut args: Vec<Value> = cols
        .iter()
        .map(|i| std::mem::replace(&mut vals[*i], Value::Null(ColumnType::Text)))
        .collect();
    args.push(vals.swap_remove(ki));
    Ok(Some((sql, args)))
}

/// The columns an update by key sets: every non-key column, or those named
/// (the key never), in declaration order.
pub(crate) fn update_indexes<M: Model>(cols: Option<&[AnyCol<M>]>) -> Result<Vec<usize>> {
    let (ki, _) = key_of::<M>()?;
    Ok(match cols {
        None => (0..M::TABLE.columns.len())
            .filter(|i| *i != ki && M::TABLE.writable(*i))
            .collect(),
        Some(cols) => {
            let mut idx: Vec<usize> = cols.iter().map(|c| c.index).filter(|i| *i != ki).collect();
            idx.sort_unstable();
            idx.dedup();
            idx
        }
    })
}

/// The INSERT of `rows` rows, with `RETURNING` where the dialect has it.
pub(crate) fn insert_sql<M: Model, D: Dialect>(rows: usize) -> std::sync::Arc<str> {
    cache::sql_for::<M, D>(shape(&Stmt::Insert(rows)), || {
        let mut s = insert_head::<D>(M::TABLE, rows);
        returning::<D>(&mut s, M::TABLE);
        s
    })
}

/// How many rows one `insert_many` statement carries.
pub(crate) fn insert_chunk<M: Model>() -> usize {
    let per_row = M::TABLE.columns.iter().filter(|c| inserted(c)).count().max(1);
    (MAX_PARAMS / per_row).clamp(1, 1000)
}

/// Writes the keys a multi-row insert returned back, in row order (a
/// multi-row VALUES list returns them in that order on every engine).
pub(crate) fn set_keys<M: Model>(rows: &mut [M], keys: Vec<Value>) -> Result<()> {
    if keys.len() != rows.len() {
        return Err(Error::Unsupported(format!(
            "insert returned {} keys for {} rows",
            keys.len(),
            rows.len()
        )));
    }
    for (r, k) in rows.iter_mut().zip(keys) {
        r.set_generated_key(k)?;
    }
    Ok(())
}

/// The upsert statement for `on`.
pub(crate) fn upsert_sql<M: Model, D: Dialect>(on: &OnConflict<M>) -> Result<std::sync::Arc<str>> {
    let predicate = on.index()?;
    let t = M::TABLE;
    Ok(cache::sql_for::<M, D>(
        shape(&Stmt::Upsert(on.target.clone(), on.update.clone())),
        || {
            let mut s = insert_head::<D>(t, 1);
            let target: Vec<&str> = on.target.iter().map(|i| t.columns[*i].name).collect();
            let update: Vec<&str> = on.update.iter().map(|i| t.columns[*i].name).collect();
            D::on_conflict(&mut s, &target, predicate.as_deref(), &update);
            if let Some(k) = t.columns.iter().find(|c| c.auto_increment) {
                D::upsert_key(&mut s, k.name);
            }
            returning::<D>(&mut s, t);
            s
        },
    ))
}

/// A write to the row with `m`'s key.
#[derive(Clone, Copy)]
pub(crate) enum ByKey {
    Delete,
    SoftDelete,
    Restore,
}

pub(crate) fn by_key_stmt<M: Model, D: Dialect>(m: &M, op: ByKey) -> Result<QStmt> {
    if matches!(op, ByKey::Restore) && M::TABLE.soft_delete().is_none() {
        return Err(Error::Unsupported(format!(
            "{} has no soft_delete column",
            M::TABLE.name
        )));
    }
    let (ki, kname) = key_of::<M>()?;
    let sql = match op {
        ByKey::Delete => cache::sql_for::<M, D>(shape(&Stmt::DeleteByKey), || {
            by_key::<M, D>("DELETE FROM ", kname, None)
        }),
        ByKey::SoftDelete => cache::sql_for::<M, D>(shape(&Stmt::SoftDeleteByKey), || {
            by_key::<M, D>("UPDATE ", kname, Some(true))
        }),
        ByKey::Restore => cache::sql_for::<M, D>(shape(&Stmt::RestoreByKey), || {
            by_key::<M, D>("UPDATE ", kname, Some(false))
        }),
    };
    Ok((sql, vec![m.to_values().swap_remove(ki)]))
}

/// `SELECT ... WHERE key = ?`, live rows only.
pub(crate) fn find_sql<M: Model, D: Dialect>() -> Result<std::sync::Arc<str>> {
    let (_, kname) = key_of::<M>()?;
    Ok(cache::sql_for::<M, D>(shape(&Stmt::FindByKey), || {
        let mut s = String::from("SELECT ");
        select_list::<D>(&mut s, M::TABLE);
        s.push_str(" FROM ");
        D::quote(&mut s, M::TABLE.name);
        s.push_str(" WHERE ");
        D::quote(&mut s, kname);
        s.push_str(" = ");
        D::placeholder(&mut s, 1);
        if let Some(c) = M::TABLE.soft_delete() {
            s.push_str(" AND ");
            D::quote(&mut s, c.name);
            s.push_str(" IS NULL");
        }
        s
    }))
}

/// A model with dirty tracking: it remembers the values it was loaded (or
/// last saved) with, and [`Tracked::save`] updates only the columns that
/// changed since. storm's dirty mask, without a field on the model.
///
/// ```ignore
/// let mut u = Tracked::new(User::get(&db, 1)?);
/// u.name = Some("Ada".into());
/// u.save(&db)?; // UPDATE "users" SET "name" = ? WHERE "id" = ?
/// ```
#[derive(Debug, Clone)]
pub struct Tracked<M: Model> {
    model: M,
    saved: Vec<Value>,
}

impl<M: Model> Tracked<M> {
    /// Starts tracking a row as it is now: nothing is dirty yet.
    pub fn new(model: M) -> Self {
        let saved = model.to_values();
        Tracked { model, saved }
    }

    /// The columns that differ from the saved values, as indexes into
    /// `M::TABLE.columns`.
    pub fn dirty(&self) -> Vec<usize> {
        self.model
            .to_values()
            .iter()
            .zip(&self.saved)
            .enumerate()
            .filter(|(_, (now, then))| now != then)
            .map(|(i, _)| i)
            .collect()
    }

    /// The names of the changed columns.
    pub fn dirty_columns(&self) -> Vec<&'static str> {
        self.dirty().into_iter().map(|i| M::TABLE.columns[i].name).collect()
    }

    /// Whether any column changed.
    pub fn is_dirty(&self) -> bool {
        !self.dirty().is_empty()
    }

    /// Updates the changed columns, if any, and marks the row clean. Runs
    /// the update hooks; a column a `before_update` hook changes is saved
    /// too. Returns the number of rows changed: zero when nothing was dirty
    /// or no row had the key.
    pub fn save<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized>(&mut self, db: &E) -> Result<u64> {
        if !self.is_dirty() {
            return Ok(0);
        }
        let cols = self.dirty_update()?;
        self.model.__before_update(db)?;
        let n = update_columns(&self.model, db, &cols)?;
        self.model.__after_update(db)?;
        self.mark_saved();
        Ok(n)
    }

    /// The dirty columns an update sets: never the key.
    pub(crate) fn dirty_update(&self) -> Result<Vec<usize>> {
        let (ki, _) = key_of::<M>()?;
        Ok(self.dirty().into_iter().filter(|i| *i != ki).collect())
    }

    /// Takes the row as it is now as the saved state.
    pub(crate) fn mark_saved(&mut self) {
        self.saved = self.model.to_values();
    }

    /// Stops tracking and returns the model.
    pub fn into_inner(self) -> M {
        self.model
    }
}

impl<M: Model> std::ops::Deref for Tracked<M> {
    type Target = M;
    fn deref(&self) -> &M {
        &self.model
    }
}

impl<M: Model> std::ops::DerefMut for Tracked<M> {
    fn deref_mut(&mut self) -> &mut M {
        &mut self.model
    }
}

/// Whether an insert writes the column: not a key the database makes, nor
/// a column it generates.
fn inserted(c: &crate::schema::ColumnDef) -> bool {
    !c.auto_increment && c.generated.is_none()
}

pub(crate) fn insert_args<M: Model>(m: &M) -> Vec<Value> {
    m.to_values()
        .into_iter()
        .zip(M::TABLE.columns)
        .filter(|(_, c)| inserted(c))
        .map(|(v, _)| v)
        .collect()
}

pub(crate) fn has_generated_key<M: Model>() -> bool {
    M::TABLE.columns.iter().any(|c| c.auto_increment)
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
            .filter(|(i, c)| !c.primary_key && c.generated.is_none() && !self.target.contains(i))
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
    fn insert<E: Executor + crate::shard::Reaches<Self::Shard> + ?Sized>(&mut self, db: &E) -> Result<()>;

    /// Inserts rows in as few statements as the engine's parameter limit
    /// allows, writing generated keys back in order.
    fn insert_many<E: Executor + crate::shard::Reaches<Self::Shard> + ?Sized>(rows: &mut [Self], db: &E) -> Result<()>;

    /// Bulk-loads rows through [`Executor::copy_from`]: binary `COPY` on
    /// PostgreSQL, multi-row INSERTs elsewhere. Built for volume, so no
    /// lifecycle hook runs and generated keys are not read back; use
    /// [`Crud::insert_many`] when you need either.
    fn copy_from<E: Executor + crate::shard::Reaches<Self::Shard> + ?Sized>(rows: &[Self], db: &E) -> Result<u64>;

    /// Inserts the row, or on a conflict does what `on` says. Returns
    /// whether a row was written: `false` means a do-nothing conflict.
    fn upsert<E: Executor + crate::shard::Reaches<Self::Shard> + ?Sized>(
        &mut self,
        db: &E,
        on: OnConflict<Self>,
    ) -> Result<bool>;

    /// Updates every non-key column of the row with this key. Returns the
    /// number of rows changed: zero means no row had the key.
    fn update<E: Executor + crate::shard::Reaches<Self::Shard> + ?Sized>(&mut self, db: &E) -> Result<u64>;

    /// Updates only the named columns of the row with this key: a partial
    /// update. The key itself is never set. Runs the update hooks.
    fn update_columns<E: Executor + crate::shard::Reaches<Self::Shard> + ?Sized>(
        &mut self,
        db: &E,
        cols: &[AnyCol<Self>],
    ) -> Result<u64>;

    /// Deletes the row with this key — on a soft-delete table, marks it
    /// deleted.
    fn delete<E: Executor + crate::shard::Reaches<Self::Shard> + ?Sized>(&self, db: &E) -> Result<u64>;

    /// Removes the row for good, soft-delete table or not.
    fn force_delete<E: Executor + crate::shard::Reaches<Self::Shard> + ?Sized>(&self, db: &E) -> Result<u64>;

    /// Clears the soft-delete marker of the row with this key.
    fn restore<E: Executor + crate::shard::Reaches<Self::Shard> + ?Sized>(&self, db: &E) -> Result<u64>;

    /// Finds the row with this key. A soft-deleted row is not found.
    fn find<E: Executor + crate::shard::Reaches<Self::Shard> + ?Sized, K: SqlType>(
        db: &E,
        key: K,
    ) -> Result<Option<Self>>;

    /// Finds the row with this key, or returns [`Error::NotFound`].
    fn get<E: Executor + crate::shard::Reaches<Self::Shard> + ?Sized, K: SqlType>(db: &E, key: K) -> Result<Self> {
        Self::find(db, key)?.ok_or(Error::NotFound)
    }
}

fn by_key<M: Model, D: Dialect>(head: &str, kname: &str, soft: Option<bool>) -> String {
    let mut s = String::from(head);
    D::quote(&mut s, M::TABLE.name);
    if let (Some(deleted), Some(c)) = (soft, M::TABLE.soft_delete()) {
        s.push_str(" SET ");
        D::quote(&mut s, c.name);
        s.push_str(" = ");
        s.push_str(if deleted { D::now() } else { "NULL" });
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

impl<M: Model> Crud for M {
    fn insert<E: Executor + crate::shard::Reaches<Self::Shard> + ?Sized>(&mut self, db: &E) -> Result<()> {
        let auto = has_generated_key::<M>();
        self.__before_create(db)?;
        let sql = insert_sql::<M, E::Dialect>(1);
        let args = insert_args(self);
        if auto {
            let key = db.insert_keys(&sql, &args, 1)?.pop().ok_or(Error::NotFound)?;
            self.set_generated_key(key)?;
        } else {
            db.execute(&sql, &args)?;
        }
        self.__after_create(db)
    }

    fn insert_many<E: Executor + crate::shard::Reaches<Self::Shard> + ?Sized>(rows: &mut [Self], db: &E) -> Result<()> {
        let auto = has_generated_key::<M>();
        for r in rows.iter_mut() {
            r.__before_create(db)?;
        }
        for part in rows.chunks_mut(insert_chunk::<M>()) {
            let sql = insert_sql::<M, E::Dialect>(part.len());
            let args: Vec<Value> = part.iter().flat_map(insert_args).collect();
            if auto {
                let keys = db.insert_keys(&sql, &args, part.len())?;
                set_keys(part, keys)?;
            } else {
                db.execute(&sql, &args)?;
            }
        }
        for r in rows.iter_mut() {
            r.__after_create(db)?;
        }
        Ok(())
    }

    fn upsert<E: Executor + crate::shard::Reaches<Self::Shard> + ?Sized>(
        &mut self,
        db: &E,
        on: OnConflict<Self>,
    ) -> Result<bool> {
        let auto = has_generated_key::<M>();
        let sql = upsert_sql::<M, E::Dialect>(&on)?;
        self.__before_create(db)?;
        let args = insert_args(self);
        let written = if auto {
            // DO NOTHING on a conflict returns no row.
            match db.insert_keys(&sql, &args, 1)?.pop() {
                Some(key) => {
                    self.set_generated_key(key)?;
                    true
                }
                None => false,
            }
        } else {
            db.execute(&sql, &args)? > 0
        };
        if written {
            self.__after_create(db)?;
        }
        Ok(written)
    }

    fn copy_from<E: Executor + crate::shard::Reaches<Self::Shard> + ?Sized>(rows: &[Self], db: &E) -> Result<u64> {
        let columns: Vec<&str> = M::TABLE
            .columns
            .iter()
            .filter(|c| inserted(c))
            .map(|c| c.name)
            .collect();
        let values: Vec<Vec<Value>> = rows.iter().map(insert_args).collect();
        db.copy_from(M::TABLE.name, &columns, &values)
    }

    fn update<E: Executor + crate::shard::Reaches<Self::Shard> + ?Sized>(&mut self, db: &E) -> Result<u64> {
        let all = update_indexes::<M>(None)?;
        self.__before_update(db)?;
        let n = update_columns(self, db, &all)?;
        self.__after_update(db)?;
        Ok(n)
    }

    fn update_columns<E: Executor + crate::shard::Reaches<Self::Shard> + ?Sized>(
        &mut self,
        db: &E,
        cols: &[AnyCol<Self>],
    ) -> Result<u64> {
        let idx = update_indexes(Some(cols))?;
        self.__before_update(db)?;
        let n = update_columns(self, db, &idx)?;
        self.__after_update(db)?;
        Ok(n)
    }

    fn delete<E: Executor + crate::shard::Reaches<Self::Shard> + ?Sized>(&self, db: &E) -> Result<u64> {
        if M::TABLE.soft_delete().is_none() {
            return self.force_delete(db);
        }
        let (sql, args) = by_key_stmt::<M, E::Dialect>(self, ByKey::SoftDelete)?;
        self.__before_delete(db)?;
        let n = db.execute(&sql, &args)?;
        self.__after_delete(db)?;
        Ok(n)
    }

    fn force_delete<E: Executor + crate::shard::Reaches<Self::Shard> + ?Sized>(&self, db: &E) -> Result<u64> {
        let (sql, args) = by_key_stmt::<M, E::Dialect>(self, ByKey::Delete)?;
        self.__before_delete(db)?;
        let n = db.execute(&sql, &args)?;
        self.__after_delete(db)?;
        Ok(n)
    }

    fn restore<E: Executor + crate::shard::Reaches<Self::Shard> + ?Sized>(&self, db: &E) -> Result<u64> {
        let (sql, args) = by_key_stmt::<M, E::Dialect>(self, ByKey::Restore)?;
        db.execute(&sql, &args)
    }

    fn find<E: Executor + crate::shard::Reaches<Self::Shard> + ?Sized, K: SqlType>(
        db: &E,
        key: K,
    ) -> Result<Option<Self>> {
        let sql = find_sql::<M, E::Dialect>()?;
        let mut found = None;
        db.query_each(&sql, &[key.to_value()], &mut |vals| {
            if found.is_none() {
                found = Some(M::from_values(vals)?);
            }
            Ok(())
        })?;
        if let Some(m) = &mut found {
            m.__after_find(db)?;
        }
        Ok(found)
    }
}
