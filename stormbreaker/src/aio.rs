//! The async API.
//!
//! The same queries and CRUD as the blocking API, awaited: each call
//! builds its statement with the code the blocking call uses (and the same
//! statement cache), so only the round trip differs. The drivers run it on
//! the kinetio runtime (feature `kinetio`):
//! `driver::postgres::AsyncPgDb` (with feature `postgres`) and
//! `driver::mysql::AsyncMySqlDb` (with feature `mysql`).
//!
//! ```ignore
//! use stormbreaker::aio::{AsyncCrud, AsyncDatabase, AsyncTransaction};
//! use stormbreaker::driver::postgres::AsyncPgDb;
//!
//! kinetio::block_on(async {
//!     let db = AsyncPgDb::connect("postgres://app:secret@localhost/app").await?;
//!     let mut u = User { id: 0, email: "a@example.com".into(), name: None };
//!     u.insert_async(&db).await?;
//!     let tx = db.begin().await?;
//!     let n = User::query().filter(User::ID.eq(u.id)).count_async(&tx).await?;
//!     tx.commit().await
//! })
//! ```
//!
//! A kinetio connection belongs to the core that opened it, so these
//! executors are neither `Send` nor `Sync`: open one per core.
//!
//! What stays blocking: migrations (run them once at start-up, before the
//! async work), joins, grouping, unions, eager loading and `copy_from`.
//!
//! # Lifecycle hooks
//!
//! Hooks are blocking code, so under the async API they get an executor
//! that runs no statement: a hook that only changes the row (normalising a
//! field, stamping a time, refusing bad data) works as it does in the
//! blocking API, and a hook that queries fails the call with
//! [`Error::Unsupported`] before anything is written (a `before_` hook) or
//! after (an `after_` hook).

#![allow(async_fn_in_trait)]

use std::marker::PhantomData;

use crate::dialect::Dialect;
use crate::error::{Error, Result};
use crate::executor::{Executor, RowFn};
use crate::model::{
    by_key_stmt, find_sql, has_generated_key, insert_args, insert_chunk, insert_sql, set_keys, update_indexes,
    update_stmt, ByKey, Model, OnConflict, Tracked,
};
use crate::query::{count_pair, scalar_count, AnyCol, Assign, Col, Columns, Select};
use crate::raw::{FromRow, Raw};
use crate::value::{Row, SqlType, Value};

/// Runs statements, awaited: the async [`Executor`].
pub trait AsyncExecutor {
    /// The engine this executor speaks.
    type Dialect: Dialect;

    /// Runs a statement that returns rows.
    async fn query(&self, sql: &str, args: &[Value]) -> Result<Vec<Row>>;

    /// Runs a statement that returns rows and hands each row's values to
    /// `f` as the driver reads them: [`Executor::query_each`]. The default
    /// goes through [`query`](Self::query).
    async fn query_each(&self, sql: &str, args: &[Value], f: &mut RowFn<'_>) -> Result<()> {
        for row in self.query(sql, args).await? {
            f(&mut row.into_iter().map(Ok))?;
        }
        Ok(())
    }

    /// Runs a statement and returns the number of rows it affected.
    async fn execute(&self, sql: &str, args: &[Value]) -> Result<u64>;

    /// Runs an INSERT of `rows` rows and returns the keys the table
    /// generated, in row order: [`Executor::insert_keys`].
    async fn insert_keys(&self, sql: &str, args: &[Value], rows: usize) -> Result<Vec<Value>> {
        let _ = rows;
        Ok(self
            .query(sql, args)
            .await?
            .into_iter()
            .filter_map(|r| r.into_iter().next())
            .collect())
    }
}

impl<E: AsyncExecutor + ?Sized> AsyncExecutor for &E {
    type Dialect = E::Dialect;

    async fn query(&self, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
        (**self).query(sql, args).await
    }

    async fn query_each(&self, sql: &str, args: &[Value], f: &mut RowFn<'_>) -> Result<()> {
        (**self).query_each(sql, args, f).await
    }

    async fn execute(&self, sql: &str, args: &[Value]) -> Result<u64> {
        (**self).execute(sql, args).await
    }

    async fn insert_keys(&self, sql: &str, args: &[Value], rows: usize) -> Result<Vec<Value>> {
        (**self).insert_keys(sql, args, rows).await
    }
}

/// An async executor that can start a transaction.
pub trait AsyncDatabase: AsyncExecutor {
    type Tx: AsyncTransaction<Dialect = Self::Dialect>;

    async fn begin(&self) -> Result<Self::Tx>;
}

/// An async transaction. Dropped without `commit`, it rolls back: its
/// connection is closed rather than returned to the pool, and the server
/// discards the open transaction.
pub trait AsyncTransaction: AsyncExecutor + Sized {
    async fn commit(self) -> Result<()>;
    async fn rollback(self) -> Result<()>;
}

/// The executor lifecycle hooks get under the async API: it refuses every
/// statement. See the [module docs](self).
pub struct Offline<D>(PhantomData<fn() -> D>);

impl<D> Offline<D> {
    pub(crate) const fn new() -> Self {
        Offline(PhantomData)
    }
}

fn offline() -> Error {
    Error::Unsupported(
        "a lifecycle hook cannot run SQL statements under the async API or on MongoDB; use the blocking SQL API".into(),
    )
}

impl<D: Dialect> Executor for Offline<D> {
    type Dialect = D;

    fn query(&self, _sql: &str, _args: &[Value]) -> Result<Vec<Row>> {
        Err(offline())
    }

    fn execute(&self, _sql: &str, _args: &[Value]) -> Result<u64> {
        Err(offline())
    }
}

fn hooks<E: AsyncExecutor + ?Sized>() -> Offline<E::Dialect> {
    Offline::new()
}

/// Runs `sql` and decodes each row into `M` as it streams in, at most
/// `limit` of them, then runs `after_find` on each.
async fn models<M: Model, E: AsyncExecutor + ?Sized>(
    db: &E,
    sql: &str,
    args: &[Value],
    limit: Option<usize>,
) -> Result<Vec<M>> {
    let mut out = Vec::new();
    db.query_each(sql, args, &mut |vals| {
        if limit.is_none_or(|n| out.len() < n) {
            out.push(M::from_values(vals)?);
        }
        Ok(())
    })
    .await?;
    let h = Offline::<E::Dialect>::new();
    for m in &mut out {
        m.__after_find(&h)?;
    }
    Ok(out)
}

/// The async terminals of a query. Each is its blocking namesake, awaited.
impl<M: Model> Select<M> {
    /// [`Select::all`], awaited.
    pub async fn all_async<E: AsyncExecutor + crate::shard::Reaches<M::Shard> + ?Sized>(
        &self,
        db: &E,
    ) -> Result<Vec<M>> {
        let (sql, args) = self.select_stmt::<E::Dialect>()?;
        models::<M, E>(db, &sql, &args, None).await
    }

    /// [`Select::first`], awaited.
    pub async fn first_async<E: AsyncExecutor + crate::shard::Reaches<M::Shard> + ?Sized>(
        &self,
        db: &E,
    ) -> Result<Option<M>> {
        Ok(self.first_query().all_async(db).await?.into_iter().next())
    }

    /// [`Select::count`], awaited.
    pub async fn count_async<E: AsyncExecutor + crate::shard::Reaches<M::Shard> + ?Sized>(
        &self,
        db: &E,
    ) -> Result<i64> {
        let (sql, args) = self.count_stmt::<E::Dialect>()?;
        scalar_count(db.query(&sql, &args).await?)
    }

    /// [`Select::exists`], awaited.
    pub async fn exists_async<E: AsyncExecutor + crate::shard::Reaches<M::Shard> + ?Sized>(
        &self,
        db: &E,
    ) -> Result<bool> {
        let (sql, args) = self.exists_stmt::<E::Dialect>()?;
        Ok(!db.query(&sql, &args).await?.is_empty())
    }

    /// [`Select::count_by`], awaited: how many matching rows hold each
    /// value of `col`.
    pub async fn count_by_async<E: AsyncExecutor + crate::shard::Reaches<M::Shard> + ?Sized, T: SqlType>(
        &self,
        db: &E,
        col: Col<M, T>,
    ) -> Result<Vec<(T, i64)>> {
        let (sql, args) = self.count_by_stmt::<E::Dialect, T>(col)?;
        db.query(&sql, &args).await?.into_iter().map(count_pair).collect()
    }

    /// [`Select::project`], awaited.
    pub async fn project_async<E: AsyncExecutor + crate::shard::Reaches<M::Shard> + ?Sized, C: Columns<M>>(
        &self,
        db: &E,
        cols: C,
    ) -> Result<Vec<C::Out>> {
        let (sql, args) = self.project_stmt::<E::Dialect>(cols.indexes())?;
        db.query(&sql, &args).await?.into_iter().map(C::decode).collect()
    }

    /// [`Select::pluck`], awaited.
    pub async fn pluck_async<E: AsyncExecutor + crate::shard::Reaches<M::Shard> + ?Sized, T: SqlType>(
        &self,
        db: &E,
        col: Col<M, T>,
    ) -> Result<Vec<T>> {
        self.project_async(db, col).await
    }

    /// [`Select::update`], awaited.
    pub async fn update_async<E: AsyncExecutor + crate::shard::Reaches<M::Shard> + ?Sized>(
        &self,
        db: &E,
        set: Vec<Assign<M>>,
    ) -> Result<u64> {
        match self.update_stmt::<E::Dialect>(&set)? {
            Some((sql, args)) => db.execute(&sql, &args).await,
            None => Ok(0),
        }
    }

    /// [`Select::delete`], awaited.
    pub async fn delete_async<E: AsyncExecutor + crate::shard::Reaches<M::Shard> + ?Sized>(
        &self,
        db: &E,
    ) -> Result<u64> {
        let (sql, args) = self.delete_stmt::<E::Dialect>(false)?;
        db.execute(&sql, &args).await
    }

    /// [`Select::delete_all`], awaited.
    pub async fn delete_all_async<E: AsyncExecutor + crate::shard::Reaches<M::Shard> + ?Sized>(
        &self,
        db: &E,
    ) -> Result<u64> {
        let (sql, args) = self.delete_stmt::<E::Dialect>(true)?;
        db.execute(&sql, &args).await
    }

    /// [`Select::force_delete`], awaited.
    pub async fn force_delete_async<E: AsyncExecutor + crate::shard::Reaches<M::Shard> + ?Sized>(
        &self,
        db: &E,
    ) -> Result<u64> {
        let (sql, args) = self.force_delete_stmt::<E::Dialect>()?;
        db.execute(&sql, &args).await
    }

    /// [`Select::restore`], awaited.
    pub async fn restore_async<E: AsyncExecutor + crate::shard::Reaches<M::Shard> + ?Sized>(
        &self,
        db: &E,
    ) -> Result<u64> {
        let (sql, args) = self.restore_stmt::<E::Dialect>()?;
        db.execute(&sql, &args).await
    }
}

/// [`Crud`](crate::Crud), awaited. Implemented for every [`Model`].
pub trait AsyncCrud: Model {
    /// [`Crud::insert`](crate::Crud::insert), awaited.
    async fn insert_async<E: AsyncExecutor + crate::shard::Reaches<Self::Shard> + ?Sized>(
        &mut self,
        db: &E,
    ) -> Result<()>;

    /// [`Crud::insert_many`](crate::Crud::insert_many), awaited.
    async fn insert_many_async<E: AsyncExecutor + crate::shard::Reaches<Self::Shard> + ?Sized>(
        rows: &mut [Self],
        db: &E,
    ) -> Result<()>;

    /// [`Crud::upsert`](crate::Crud::upsert), awaited.
    async fn upsert_async<E: AsyncExecutor + crate::shard::Reaches<Self::Shard> + ?Sized>(
        &mut self,
        db: &E,
        on: OnConflict<Self>,
    ) -> Result<bool>;

    /// [`Crud::update`](crate::Crud::update), awaited.
    async fn update_async<E: AsyncExecutor + crate::shard::Reaches<Self::Shard> + ?Sized>(
        &mut self,
        db: &E,
    ) -> Result<u64>;

    /// [`Crud::update_columns`](crate::Crud::update_columns), awaited.
    async fn update_columns_async<E: AsyncExecutor + crate::shard::Reaches<Self::Shard> + ?Sized>(
        &mut self,
        db: &E,
        cols: &[AnyCol<Self>],
    ) -> Result<u64>;

    /// [`Crud::delete`](crate::Crud::delete), awaited.
    async fn delete_async<E: AsyncExecutor + crate::shard::Reaches<Self::Shard> + ?Sized>(&self, db: &E)
        -> Result<u64>;

    /// [`Crud::force_delete`](crate::Crud::force_delete), awaited.
    async fn force_delete_async<E: AsyncExecutor + crate::shard::Reaches<Self::Shard> + ?Sized>(
        &self,
        db: &E,
    ) -> Result<u64>;

    /// [`Crud::restore`](crate::Crud::restore), awaited.
    async fn restore_async<E: AsyncExecutor + crate::shard::Reaches<Self::Shard> + ?Sized>(
        &self,
        db: &E,
    ) -> Result<u64>;

    /// [`Crud::find`](crate::Crud::find), awaited.
    async fn find_async<E: AsyncExecutor + crate::shard::Reaches<Self::Shard> + ?Sized, K: SqlType>(
        db: &E,
        key: K,
    ) -> Result<Option<Self>>;

    /// [`Crud::get`](crate::Crud::get), awaited.
    async fn get_async<E: AsyncExecutor + crate::shard::Reaches<Self::Shard> + ?Sized, K: SqlType>(
        db: &E,
        key: K,
    ) -> Result<Self> {
        Self::find_async(db, key).await?.ok_or(Error::NotFound)
    }
}

impl<M: Model> AsyncCrud for M {
    async fn insert_async<E: AsyncExecutor + crate::shard::Reaches<Self::Shard> + ?Sized>(
        &mut self,
        db: &E,
    ) -> Result<()> {
        let h = hooks::<E>();
        self.__before_create(&h)?;
        let sql = insert_sql::<M, E::Dialect>(1);
        let args = insert_args(self);
        if has_generated_key::<M>() {
            let key = db.insert_keys(&sql, &args, 1).await?.pop().ok_or(Error::NotFound)?;
            self.set_generated_key(key)?;
        } else {
            db.execute(&sql, &args).await?;
        }
        self.__after_create(&h)
    }

    async fn insert_many_async<E: AsyncExecutor + crate::shard::Reaches<Self::Shard> + ?Sized>(
        rows: &mut [Self],
        db: &E,
    ) -> Result<()> {
        let h = hooks::<E>();
        for r in rows.iter_mut() {
            r.__before_create(&h)?;
        }
        for part in rows.chunks_mut(insert_chunk::<M>()) {
            let sql = insert_sql::<M, E::Dialect>(part.len());
            let args: Vec<Value> = part.iter().flat_map(insert_args).collect();
            if has_generated_key::<M>() {
                let keys = db.insert_keys(&sql, &args, part.len()).await?;
                set_keys(part, keys)?;
            } else {
                db.execute(&sql, &args).await?;
            }
        }
        for r in rows.iter_mut() {
            r.__after_create(&h)?;
        }
        Ok(())
    }

    async fn upsert_async<E: AsyncExecutor + crate::shard::Reaches<Self::Shard> + ?Sized>(
        &mut self,
        db: &E,
        on: OnConflict<Self>,
    ) -> Result<bool> {
        let h = hooks::<E>();
        let sql = crate::model::upsert_sql::<M, E::Dialect>(&on)?;
        self.__before_create(&h)?;
        let args = insert_args(self);
        let written = if has_generated_key::<M>() {
            match db.insert_keys(&sql, &args, 1).await?.pop() {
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
            self.__after_create(&h)?;
        }
        Ok(written)
    }

    async fn update_async<E: AsyncExecutor + crate::shard::Reaches<Self::Shard> + ?Sized>(
        &mut self,
        db: &E,
    ) -> Result<u64> {
        let cols = update_indexes::<M>(None)?;
        update_by_key(self, db, &cols).await
    }

    async fn update_columns_async<E: AsyncExecutor + crate::shard::Reaches<Self::Shard> + ?Sized>(
        &mut self,
        db: &E,
        cols: &[AnyCol<Self>],
    ) -> Result<u64> {
        let cols = update_indexes(Some(cols))?;
        update_by_key(self, db, &cols).await
    }

    async fn delete_async<E: AsyncExecutor + crate::shard::Reaches<Self::Shard> + ?Sized>(
        &self,
        db: &E,
    ) -> Result<u64> {
        let op = if M::TABLE.soft_delete().is_some() {
            ByKey::SoftDelete
        } else {
            ByKey::Delete
        };
        delete_by_key(self, db, op).await
    }

    async fn force_delete_async<E: AsyncExecutor + crate::shard::Reaches<Self::Shard> + ?Sized>(
        &self,
        db: &E,
    ) -> Result<u64> {
        delete_by_key(self, db, ByKey::Delete).await
    }

    async fn restore_async<E: AsyncExecutor + crate::shard::Reaches<Self::Shard> + ?Sized>(
        &self,
        db: &E,
    ) -> Result<u64> {
        let (sql, args) = by_key_stmt::<M, E::Dialect>(self, ByKey::Restore)?;
        db.execute(&sql, &args).await
    }

    async fn find_async<E: AsyncExecutor + crate::shard::Reaches<Self::Shard> + ?Sized, K: SqlType>(
        db: &E,
        key: K,
    ) -> Result<Option<Self>> {
        let sql = find_sql::<M, E::Dialect>()?;
        Ok(models::<M, E>(db, &sql, &[key.to_value()], Some(1))
            .await?
            .into_iter()
            .next())
    }
}

async fn update_by_key<M: Model, E: AsyncExecutor + ?Sized>(m: &mut M, db: &E, cols: &[usize]) -> Result<u64> {
    let h = hooks::<E>();
    m.__before_update(&h)?;
    let n = match update_stmt::<M, E::Dialect>(m, cols)? {
        Some((sql, args)) => db.execute(&sql, &args).await?,
        None => 0,
    };
    m.__after_update(&h)?;
    Ok(n)
}

async fn delete_by_key<M: Model, E: AsyncExecutor + ?Sized>(m: &M, db: &E, op: ByKey) -> Result<u64> {
    let h = hooks::<E>();
    let (sql, args) = by_key_stmt::<M, E::Dialect>(m, op)?;
    m.__before_delete(&h)?;
    let n = db.execute(&sql, &args).await?;
    m.__after_delete(&h)?;
    Ok(n)
}

impl<M: Model> Tracked<M> {
    /// [`Tracked::save`], awaited.
    pub async fn save_async<E: AsyncExecutor + crate::shard::Reaches<M::Shard> + ?Sized>(
        &mut self,
        db: &E,
    ) -> Result<u64> {
        if !self.is_dirty() {
            return Ok(0);
        }
        let cols = self.dirty_update()?;
        let n = update_by_key(&mut **self, db, &cols).await?;
        self.mark_saved();
        Ok(n)
    }
}

impl Raw {
    /// [`Raw::query`], awaited.
    pub async fn query_async<E: AsyncExecutor + ?Sized>(&self, db: &E) -> Result<Vec<Row>> {
        db.query(&self.to_sql::<E::Dialect>(), self.args()).await
    }

    /// [`Raw::query_as`], awaited.
    pub async fn query_as_async<T: FromRow, E: AsyncExecutor + ?Sized>(&self, db: &E) -> Result<Vec<T>> {
        self.query_async(db).await?.into_iter().map(T::from_row).collect()
    }

    /// [`Raw::models`], awaited.
    pub async fn models_async<M: Model, E: AsyncExecutor + crate::shard::Reaches<M::Shard> + ?Sized>(
        &self,
        db: &E,
    ) -> Result<Vec<M>> {
        models::<M, E>(db, &self.to_sql::<E::Dialect>(), self.args(), None).await
    }

    /// [`Raw::execute`], awaited.
    pub async fn execute_async<E: AsyncExecutor + ?Sized>(&self, db: &E) -> Result<u64> {
        db.execute(&self.to_sql::<E::Dialect>(), self.args()).await
    }
}
