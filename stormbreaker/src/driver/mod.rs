//! Driver adapters: the only code that names a driver's types.
//!
//! storm talks to its databases through caduceus, a driver suite written
//! from the wire protocol up. Rust's equivalent is [sqlx]: pure-Rust
//! PostgreSQL and MySQL clients and a bundled SQLite, async on tokio. Each
//! adapter here turns one sqlx pool into an [`Executor`](crate::Executor),
//! and nothing outside this module imports sqlx.

use crate::error::{ConstraintError, ConstraintKind, Error};

#[cfg(feature = "postgres")]
pub mod postgres;
#[cfg(feature = "sqlite")]
pub mod sqlite;

/// Turns a sqlx error into the crate's, lifting constraint violations into
/// [`Error::Constraint`] so a handler is written once for every engine.
#[allow(dead_code)]
pub(crate) fn map_err(e: sqlx::Error) -> Error {
    if let sqlx::Error::Database(db) = &e {
        let kind = match db.kind() {
            sqlx::error::ErrorKind::UniqueViolation => Some(ConstraintKind::Unique),
            sqlx::error::ErrorKind::ForeignKeyViolation => Some(ConstraintKind::ForeignKey),
            sqlx::error::ErrorKind::NotNullViolation => Some(ConstraintKind::NotNull),
            sqlx::error::ErrorKind::CheckViolation => Some(ConstraintKind::Check),
            _ => None,
        };
        if let Some(kind) = kind {
            return Error::Constraint(ConstraintError {
                kind,
                constraint: db.constraint().map(str::to_string),
                message: db.message().to_string(),
            });
        }
    }
    Error::Driver(Box::new(e))
}

/// Writes the Executor/Database/Transaction impls for one sqlx backend. The
/// backends differ only in how a value is bound and how a row is read, which
/// the caller supplies as `bind` and `read_row`.
#[allow(unused_macros)]
macro_rules! sqlx_adapter {
    ($db:ident, $tx:ident, $backend:ty, $dialect:ty) => {
        /// A pooled connection to the database.
        #[derive(Clone, Debug)]
        pub struct $db {
            pool: sqlx::Pool<$backend>,
        }

        impl $db {
            /// Wraps a pool you configured yourself.
            pub fn from_pool(pool: sqlx::Pool<$backend>) -> Self {
                $db { pool }
            }

            /// The underlying sqlx pool.
            pub fn pool(&self) -> &sqlx::Pool<$backend> {
                &self.pool
            }

            /// Closes every connection in the pool.
            pub async fn close(&self) {
                self.pool.close().await
            }
        }

        impl $crate::Executor for $db {
            type Dialect = $dialect;

            fn query<'a>(
                &'a self,
                sql: &'a str,
                args: &'a [$crate::Value],
            ) -> $crate::BoxFuture<'a, $crate::Result<Vec<$crate::Row>>> {
                Box::pin(async move {
                    let rows = bind_all(sqlx::query(sql), args)
                        .fetch_all(&self.pool)
                        .await
                        .map_err($crate::driver::map_err)?;
                    rows.iter().map(read_row).collect()
                })
            }

            fn execute<'a>(
                &'a self,
                sql: &'a str,
                args: &'a [$crate::Value],
            ) -> $crate::BoxFuture<'a, $crate::Result<u64>> {
                Box::pin(async move {
                    let r = bind_all(sqlx::query(sql), args)
                        .execute(&self.pool)
                        .await
                        .map_err($crate::driver::map_err)?;
                    Ok(r.rows_affected())
                })
            }
        }

        impl $crate::Database for $db {
            type Tx = $tx;

            fn begin(&self) -> $crate::BoxFuture<'_, $crate::Result<$tx>> {
                Box::pin(async move {
                    let tx = self.pool.begin().await.map_err($crate::driver::map_err)?;
                    Ok($tx {
                        tx: tokio::sync::Mutex::new(tx),
                    })
                })
            }
        }

        /// A transaction. Dropped without [`Transaction::commit`](crate::Transaction::commit), it rolls back.
        #[derive(Debug)]
        pub struct $tx {
            tx: tokio::sync::Mutex<sqlx::Transaction<'static, $backend>>,
        }

        impl $crate::Executor for $tx {
            type Dialect = $dialect;

            fn query<'a>(
                &'a self,
                sql: &'a str,
                args: &'a [$crate::Value],
            ) -> $crate::BoxFuture<'a, $crate::Result<Vec<$crate::Row>>> {
                Box::pin(async move {
                    let mut tx = self.tx.lock().await;
                    let rows = bind_all(sqlx::query(sql), args)
                        .fetch_all(&mut **tx)
                        .await
                        .map_err($crate::driver::map_err)?;
                    rows.iter().map(read_row).collect()
                })
            }

            fn execute<'a>(
                &'a self,
                sql: &'a str,
                args: &'a [$crate::Value],
            ) -> $crate::BoxFuture<'a, $crate::Result<u64>> {
                Box::pin(async move {
                    let mut tx = self.tx.lock().await;
                    let r = bind_all(sqlx::query(sql), args)
                        .execute(&mut **tx)
                        .await
                        .map_err($crate::driver::map_err)?;
                    Ok(r.rows_affected())
                })
            }
        }

        impl $crate::Transaction for $tx {
            fn commit(self) -> $crate::BoxFuture<'static, $crate::Result<()>> {
                Box::pin(async move {
                    self.tx
                        .into_inner()
                        .commit()
                        .await
                        .map_err($crate::driver::map_err)
                })
            }

            fn rollback(self) -> $crate::BoxFuture<'static, $crate::Result<()>> {
                Box::pin(async move {
                    self.tx
                        .into_inner()
                        .rollback()
                        .await
                        .map_err($crate::driver::map_err)
                })
            }
        }
    };
}
#[allow(unused_imports)]
pub(crate) use sqlx_adapter;
