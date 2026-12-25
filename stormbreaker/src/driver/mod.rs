//! Driver adapters: the only code that names a driver's types.
//!
//! storm talks to its server databases through caduceus, a driver suite
//! written from the wire protocol up, and to SQLite through a separate
//! driver. stormbreaker does the same with caduceus's Rust port,
//! [dbio](https://github.com/gsoultan/dbio): PostgreSQL runs on
//! `dbio-postgres`, MySQL and MariaDB on `dbio-mysql`, and SQLite, which dbio does not cover, on rusqlite's
//! bundled libsqlite3. Each adapter turns its driver into an
//! [`Executor`](crate::Executor), and nothing outside this module imports a
//! driver.

#[cfg(feature = "mysql")]
pub mod mysql;
#[cfg(feature = "postgres")]
pub mod postgres;
#[cfg(feature = "sqlite")]
pub mod sqlite;

/// A constraint violation, from an engine's error code.
#[allow(dead_code)]
pub(crate) fn constraint(
    kind: crate::error::ConstraintKind,
    constraint: Option<String>,
    message: String,
) -> crate::error::Error {
    crate::error::Error::Constraint(crate::error::ConstraintError {
        kind,
        constraint,
        message,
    })
}
