//! # stormbreaker
//!
//! A compile-time ORM for Rust, ported from [storm](https://github.com/gsoultan/storm).
//!
//! - **Model-first.** One struct per table, `#[derive(Model)]`. The table
//!   definition and the typed column handles are generated at compile time;
//!   nothing is reflected at run time.
//! - **Typed queries.** `User::query().filter(User::EMAIL.eq("a@b.c"))` —
//!   a column that does not exist, or a value of the wrong type, does not
//!   compile.
//! - **Each statement shape is built once.** The SQL for a query's structure
//!   is cached; values are always bound, never spliced.
//! - **The dialect is a type.** PostgreSQL, SQLite and MySQL are zero-sized
//!   types chosen by the executor, so there is no dialect branch at run time.
//! - **Guarded migrations.** [`migrate::plan`] diffs the models against a live
//!   database; [`migrate::auto`] applies the plan in one transaction and
//!   refuses the whole plan if any step can lose data — a dropped column, a
//!   narrowed type — unless you allow it.
//!
//! ```no_run
//! use stormbreaker::prelude::*;
//!
//! #[derive(Model, Debug)]
//! #[storm(table = "users")]
//! struct User {
//!     #[storm(primary_key, auto_increment)]
//!     id: i64,
//!     #[storm(unique, max_len = 255)]
//!     email: String,
//!     name: Option<String>,
//! }
//!
//! # fn run() -> stormbreaker::Result<()> {
//! let db = stormbreaker::driver::sqlite::SqliteDb::memory()?;
//! stormbreaker::migrate::auto(&db, &[User::TABLE], Default::default())?;
//!
//! let mut u = User { id: 0, email: "a@example.com".into(), name: None };
//! u.insert(&db)?;
//! let found = User::query().filter(User::EMAIL.eq("a@example.com")).first(&db)?;
//! # Ok(()) }
//! ```

extern crate self as stormbreaker;

pub mod aio;
pub mod cache;
#[cfg(any(feature = "sqlite", feature = "postgres", feature = "mysql"))]
pub mod cli;
#[cfg(feature = "cassandra")]
pub mod cql;
pub mod dialect;
pub mod driver;
pub mod error;
pub mod executor;
pub mod hooks;
pub mod migrate;
pub mod model;
#[cfg(feature = "mongo")]
pub mod mongo;
pub mod qcache;
pub mod query;
pub mod raw;
pub mod schema;
pub mod shard;
#[cfg(feature = "talora")]
pub mod talora;
pub mod value;

pub use error::{ConstraintError, ConstraintKind, DecodeError, Error, Result};
pub use executor::{Database, Executor, RowFn, Transaction};
pub use model::{Crud, Hooks, Model, OnConflict, Tracked};
pub use query::{
    Aggregate, AnyCol, Assign, Col, Columns, Grouped, Having, Join, JoinKey, LeftJoin, LockWait, Order, Pred, Select,
    Union, WithMany, WithManyThrough, WithOne,
};
pub use stormbreaker_macros::{sql, Model};
pub use value::{ArrayElem, Row, SqlType, TsVector, Value};

/// Everything a model file needs.
pub mod prelude {
    pub use crate::dialect::{Dialect, MySql, Postgres, Sqlite};
    pub use crate::executor::{Database, Executor, Transaction};
    pub use crate::model::{Crud, Hooks, Model, OnConflict, Tracked};
    pub use crate::query::Pred;
    pub use stormbreaker_macros::sql;
    pub use stormbreaker_macros::Model;
}
