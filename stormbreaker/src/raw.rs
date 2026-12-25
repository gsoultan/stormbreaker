//! Raw SQL, for what the query builder does not say: written with
//! [`sql!`](crate::sql), whose values are always bound.
//!
//! ```ignore
//! use stormbreaker::sql;
//! let rows: Vec<(String, i64)> = sql!(
//!     "SELECT u.email, count(p.id) FROM users u JOIN posts p ON p.user_id = u.id \
//!      WHERE u.age >= {} GROUP BY u.email HAVING count(p.id) > {}",
//!     18, 3
//! )
//! .query_as(&db)?;
//! ```
//!
//! The macro checks at compile time that the SQL is a literal and that the
//! placeholders and values line up; the dialect's placeholders (`$1`, `?1`,
//! `?`) are written in when the statement runs. Raw SQL is not checked
//! against a schema and is not portable across dialects unless you keep it
//! so.

use crate::dialect::Dialect;
use crate::error::{Error, Result};
use crate::executor::Executor;
use crate::model::Model;
use crate::value::{Row, SqlType, Value};

/// A raw statement and its bound values. Build one with [`sql!`](crate::sql).
#[derive(Debug, Clone)]
pub struct Raw {
    parts: &'static [&'static str],
    args: Vec<Value>,
}

impl Raw {
    #[doc(hidden)]
    pub fn new(parts: &'static [&'static str], args: Vec<Value>) -> Self {
        debug_assert_eq!(parts.len(), args.len() + 1);
        Raw { parts, args }
    }

    /// The statement as dialect `D` writes it.
    pub fn to_sql<D: Dialect>(&self) -> String {
        let mut s = String::new();
        for (i, p) in self.parts.iter().enumerate() {
            if i > 0 {
                D::placeholder(&mut s, i);
            }
            s.push_str(p);
        }
        s
    }

    /// The bound values, in order.
    pub fn args(&self) -> &[Value] {
        &self.args
    }

    /// Runs the statement and returns its rows as they come.
    pub fn query<E: Executor + ?Sized>(&self, db: &E) -> Result<Vec<Row>> {
        db.query(&self.to_sql::<E::Dialect>(), &self.args)
    }

    /// Runs the statement and decodes each row as a tuple: `(i64, String)`,
    /// or `(i64,)` for one column.
    pub fn query_as<T: FromRow, E: Executor + ?Sized>(&self, db: &E) -> Result<Vec<T>> {
        self.query(db)?.into_iter().map(T::from_row).collect()
    }

    /// Runs the statement and decodes each row as model `M`. The statement
    /// must select every column of the model, in declaration order. Runs
    /// `after_find` on each.
    pub fn models<M: Model, E: Executor + crate::shard::Reaches<M::Shard> + ?Sized>(&self, db: &E) -> Result<Vec<M>> {
        let mut out = Vec::new();
        db.query_each(&self.to_sql::<E::Dialect>(), &self.args, &mut |vals| {
            out.push(M::from_values(vals)?);
            Ok(())
        })?;
        for m in &mut out {
            m.__after_find(db)?;
        }
        Ok(out)
    }

    /// Runs the statement and returns the number of rows it affected.
    pub fn execute<E: Executor + ?Sized>(&self, db: &E) -> Result<u64> {
        db.execute(&self.to_sql::<E::Dialect>(), &self.args)
    }
}

/// A value [`sql!`](crate::sql) can bind: any [`SqlType`], and `&str`.
pub trait Bind {
    fn bind(&self) -> Value;
}

impl<T: SqlType> Bind for T {
    fn bind(&self) -> Value {
        self.to_value()
    }
}

impl Bind for &str {
    fn bind(&self) -> Value {
        Value::Text((*self).to_owned())
    }
}

/// A row shape a raw query decodes to: a tuple of up to eight [`SqlType`]s.
pub trait FromRow: Sized {
    fn from_row(row: Row) -> Result<Self>;
}

macro_rules! tuple_from_row {
    ($n:literal; $($t:ident),+) => {
        impl<$($t: SqlType),+> FromRow for ($($t,)+) {
            fn from_row(row: Row) -> Result<Self> {
                if row.len() != $n {
                    return Err(Error::Unsupported(format!(
                        "the statement returned {} columns for a tuple of {}",
                        row.len(),
                        $n
                    )));
                }
                let mut it = row.into_iter();
                Ok(($($t::from_value(it.next().ok_or(Error::NotFound)?)?,)+))
            }
        }
    };
}

tuple_from_row!(1; A);
tuple_from_row!(2; A, B);
tuple_from_row!(3; A, B, C);
tuple_from_row!(4; A, B, C, D);
tuple_from_row!(5; A, B, C, D, E);
tuple_from_row!(6; A, B, C, D, E, F);
tuple_from_row!(7; A, B, C, D, E, F, G);
tuple_from_row!(8; A, B, C, D, E, F, G, H);
