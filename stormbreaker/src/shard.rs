//! Sharding: the shard key is a type, not a convention.
//!
//! Declare which column decides the database a row lives in:
//!
//! ```ignore
//! #[derive(Model)]
//! struct Order {
//!     #[storm(primary_key)]
//!     id: uuid::Uuid,
//!     #[storm(shard_key)]
//!     tenant_id: uuid::Uuid,
//!     total: i64,
//! }
//! ```
//!
//! Then route:
//!
//! ```ignore
//! use stormbreaker::shard::{Jump, Key, Set};
//!
//! let shards = Set::new(Jump(4), vec![db0, db1, db2, db3])?;
//! let db = shards.for_key(&Key::from(tenant_id))?;
//! let open = Order::query().filter(Order::STATUS.eq("open")).all(&db)?;
//! let db = shards.for_row(&order)?; // the key's column is named once, in the model
//! ```
//!
//! **A query that does not say which shard it is for does not compile.** A
//! sharded model's queries and CRUD calls take a [`Bound`], an executor
//! already resolved to one shard, so `Order::query().all(&pool)` is a type
//! error, not a wrong answer. This is the only place the check can live:
//! each shard holds an ordinary table whose constraints all hold, so a
//! misrouted read returns rows and a misrouted write lands where the row is
//! never found again. Nothing fails.
//!
//! ```compile_fail
//! # use stormbreaker::prelude::*;
//! # use stormbreaker::driver::sqlite::SqliteDb;
//! #[derive(Model)]
//! struct Order {
//!     #[storm(primary_key)]
//!     id: i64,
//!     #[storm(shard_key)]
//!     tenant: String,
//! }
//! let pool = SqliteDb::memory()?;
//! let rows = Order::query().all(&pool)?; // a pool is not a shard: refused
//! # Ok::<(), stormbreaker::Error>(())
//! ```
//!
//! The same query, routed, compiles:
//!
//! ```no_run
//! # use stormbreaker::prelude::*;
//! # use stormbreaker::driver::sqlite::SqliteDb;
//! # use stormbreaker::shard::{Jump, Key, Set};
//! # #[derive(Model)]
//! # struct Order {
//! #     #[storm(primary_key)]
//! #     id: i64,
//! #     #[storm(shard_key)]
//! #     tenant: String,
//! # }
//! let shards = Set::new(Jump(2), vec![SqliteDb::memory()?, SqliteDb::memory()?])?;
//! let db = shards.for_key(&Key::from("acme"))?;
//! let rows = Order::query().all(&db)?;
//! # Ok::<(), stormbreaker::Error>(())
//! ```
//!
//! What this module does not do is as deliberate as what it does, as in
//! storm:
//!
//! - **No fan-out.** [`Set::each`] hands you each shard in turn, and the
//!   combining is yours: a correct merge has to re-apply ORDER BY, LIMIT and
//!   paging across streams, and has no correct answer at all for AVG.
//!   Summing per-shard counts is sound; averaging per-shard averages is
//!   not, and writing it out is where you notice.
//! - **No cross-shard transaction.** A transaction is one shard:
//!   [`Set::begin`] and [`Set::transaction`] take the key. Two-phase commit
//!   needs a durable coordinator, and stormbreaker is a library.
//! - **No resharding, and no `Set::migrate`.** Migrate each database before
//!   handing it to [`Set::new`]; nothing makes several shards' migrations
//!   atomic with each other.
//! - **Raw SQL is not checked.** [`Raw`](crate::raw::Raw) takes any executor
//!   and does not know which tables it names; only `models::<M>()` of a
//!   sharded `M` insists on a [`Bound`]. Pass one yourself.
//!
//! Placement is storm's, bit for bit: the same FNV-1a hash of the key and
//! the same jump consistent hash, so a tenant lands on the same shard number
//! from Go and from Rust.

use std::collections::HashMap;
use std::fmt;

use crate::error::{Error, Result};
use crate::executor::{Database, Executor, Transaction};
use crate::model::Model;
use crate::value::{Row, Value};

/// A shard's position in a [`Set`]: 0 to N-1.
pub type ShardId = usize;

/// The value of a model's shard key, in one of the three shapes a shard
/// key comes in: text, an integer, or a UUID.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Key {
    /// A text column, such as a tenant slug.
    Str(String),
    /// An integer column.
    I64(i64),
    /// A uuid column.
    Uuid([u8; 16]),
}

impl Key {
    /// FNV-1a over the key's bytes, the shape mixed in first so that
    /// `Str("1")` and `I64(1)` do not collide. storm's hash, exactly.
    pub fn hash64(&self) -> u64 {
        const OFFSET: u64 = 14_695_981_039_346_656_037;
        const PRIME: u64 = 1_099_511_628_211;
        let mut h = OFFSET;
        let (kind, bytes): (u64, &[u8]) = match self {
            Key::Str(s) => (1, s.as_bytes()),
            Key::I64(n) => {
                h = (h ^ 2).wrapping_mul(PRIME);
                for b in n.to_le_bytes() {
                    h = (h ^ u64::from(b)).wrapping_mul(PRIME);
                }
                return h;
            }
            Key::Uuid(u) => (3, u),
        };
        h = (h ^ kind).wrapping_mul(PRIME);
        for b in bytes {
            h = (h ^ u64::from(*b)).wrapping_mul(PRIME);
        }
        h
    }
}

impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Key::Str(s) => f.write_str(s),
            Key::I64(n) => write!(f, "{n}"),
            Key::Uuid(u) => write!(f, "{}", uuid::Uuid::from_bytes(*u)),
        }
    }
}

impl From<&str> for Key {
    fn from(s: &str) -> Self {
        Key::Str(s.to_string())
    }
}

impl From<String> for Key {
    fn from(s: String) -> Self {
        Key::Str(s)
    }
}

impl From<i64> for Key {
    fn from(n: i64) -> Self {
        Key::I64(n)
    }
}

impl From<i32> for Key {
    fn from(n: i32) -> Self {
        Key::I64(i64::from(n))
    }
}

impl From<uuid::Uuid> for Key {
    fn from(u: uuid::Uuid) -> Self {
        Key::Uuid(*u.as_bytes())
    }
}

/// A field type that can be a shard key: text, an integer, a UUID. A
/// nullable field cannot: a row with no key has no shard.
pub trait IntoKey {
    /// The key this value places a row by.
    fn shard_key(&self) -> Key;
}

impl IntoKey for String {
    fn shard_key(&self) -> Key {
        Key::Str(self.clone())
    }
}

impl IntoKey for i64 {
    fn shard_key(&self) -> Key {
        Key::I64(*self)
    }
}

impl IntoKey for i32 {
    fn shard_key(&self) -> Key {
        Key::I64(i64::from(*self))
    }
}

impl IntoKey for i16 {
    fn shard_key(&self) -> Key {
        Key::I64(i64::from(*self))
    }
}

impl IntoKey for uuid::Uuid {
    fn shard_key(&self) -> Key {
        Key::Uuid(*self.as_bytes())
    }
}

/// A model with a `#[storm(shard_key)]` field. The derive implements it.
pub trait ShardKeyed: Model<Shard = Sharded> {
    /// The shard key's column.
    const SHARD_COLUMN: &'static str;
    /// The key this row is placed by.
    fn shard_key(&self) -> Key;
}

mod sealed {
    pub trait Sealed {}
    impl Sealed for super::Unsharded {}
    impl Sealed for super::Sharded {}
}

/// Where a model's rows live: [`Unsharded`] or [`Sharded`]. The derive
/// picks one for [`Model::Shard`].
pub trait Placement: sealed::Sealed + 'static {}

/// A model whose rows live in every database you point it at.
#[derive(Debug)]
pub enum Unsharded {}

/// A model whose rows live on the one shard their key places them on.
#[derive(Debug)]
pub enum Sharded {}

impl Placement for Unsharded {}
impl Placement for Sharded {}

/// An executor that may run statements for models placed as `P`.
///
/// Every executor reaches unsharded models; only a [`Bound`] or a
/// [`BoundTx`] reaches sharded ones.
#[diagnostic::on_unimplemented(
    message = "a sharded model's query needs a `shard::Bound`, not `{Self}`",
    label = "this executor is not resolved to one shard",
    note = "route it first: `let db = shards.for_key(&key)?;` or `shards.for_row(&row)?`, then pass `&db`"
)]
pub trait Reaches<P: Placement> {}

impl<E: ?Sized> Reaches<Unsharded> for E {}
impl<E: ?Sized> Reaches<Sharded> for Bound<'_, E> {}
impl<T> Reaches<Sharded> for BoundTx<T> {}
impl<E: Reaches<Sharded> + ?Sized> Reaches<Sharded> for &E {}

/// Decides which shard a key belongs to.
pub trait Locator: Send + Sync {
    /// The shard for a key, or [`Error::NoShard`].
    fn locate(&self, key: &Key) -> Result<ShardId>;
    /// How many shards this locator places keys over. [`Set::new`] checks
    /// it against how many it was given.
    fn n(&self) -> usize;
}

/// Jump consistent hash over n shards: growing from 4 shards to 5 moves a
/// fifth of the keys, where [`Modulo`] moves about four fifths. The
/// default.
#[derive(Debug, Clone, Copy)]
pub struct Jump(pub usize);

impl Locator for Jump {
    fn locate(&self, key: &Key) -> Result<ShardId> {
        if self.0 == 0 {
            return Err(Error::NoShard("a Jump locator over 0 shards".into()));
        }
        // Lamping and Veach, with storm's arithmetic.
        let mut k = key.hash64();
        let (mut b, mut j): (i64, i64) = (-1, 0);
        let n = i64::try_from(self.0).unwrap_or(i64::MAX);
        while j < n {
            b = j;
            k = k.wrapping_mul(2_862_933_555_777_941_757).wrapping_add(1);
            j = ((b + 1) as f64 * ((1i64 << 31) as f64 / ((k >> 33) + 1) as f64)) as i64;
        }
        Ok(b as ShardId)
    }

    fn n(&self) -> usize {
        self.0
    }
}

/// `hash % n`: for a fixed shard count and a migration plan already
/// written. Prefer [`Jump`] if the count will ever change.
#[derive(Debug, Clone, Copy)]
pub struct Modulo(pub usize);

impl Locator for Modulo {
    fn locate(&self, key: &Key) -> Result<ShardId> {
        if self.0 == 0 {
            return Err(Error::NoShard("a Modulo locator over 0 shards".into()));
        }
        Ok((key.hash64() % self.0 as u64) as ShardId)
    }

    fn n(&self) -> usize {
        self.0
    }
}

/// An explicit lookup, for multi-tenant sharding: put the noisy tenant on a
/// shard of its own, move one without touching the rest, and get
/// [`Error::NoShard`] for a key that is not a tenant instead of a silently
/// empty result.
#[derive(Debug, Clone)]
pub struct Table {
    to: HashMap<Key, ShardId>,
    n: usize,
}

impl Table {
    /// A lookup over n shards. Every shard in the map must be below n.
    pub fn new(n: usize, to: HashMap<Key, ShardId>) -> Result<Self> {
        if n == 0 {
            return Err(Error::NoShard("a Table locator over 0 shards".into()));
        }
        if let Some((k, id)) = to.iter().find(|(_, id)| **id >= n) {
            return Err(Error::NoShard(format!(
                "key {k} maps to shard {id}, and there are {n} shards (0 to {})",
                n - 1
            )));
        }
        Ok(Table { to, n })
    }
}

impl Locator for Table {
    fn locate(&self, key: &Key) -> Result<ShardId> {
        self.to
            .get(key)
            .copied()
            .ok_or_else(|| Error::NoShard(format!("{key} is not in the lookup table")))
    }

    fn n(&self) -> usize {
        self.n
    }
}

/// An executor resolved to one shard. Sharded models' queries take one.
///
/// Made by a [`Set`], or by [`Bound::pin`] when you assert it yourself.
pub struct Bound<'s, E: ?Sized> {
    ex: &'s E,
    id: ShardId,
}

impl<E: ?Sized> Clone for Bound<'_, E> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<E: ?Sized> Copy for Bound<'_, E> {}

impl<E: ?Sized> fmt::Debug for Bound<'_, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Bound(shard {})", self.id)
    }
}

impl<'s, E: ?Sized> Bound<'s, E> {
    /// Declares that `ex` holds shard `id`'s rows, without a [`Set`]: for a
    /// test, or for a sharded model deployed on one database today. Nothing
    /// is checked; it is an assertion, as its name says.
    pub fn pin(id: ShardId, ex: &'s E) -> Self {
        Bound { ex, id }
    }

    /// Which shard this is.
    pub fn shard(&self) -> ShardId {
        self.id
    }

    /// The executor underneath.
    pub fn inner(&self) -> &'s E {
        self.ex
    }
}

impl<E: Database + ?Sized> Bound<'_, E> {
    /// Starts a transaction on this shard.
    pub fn begin(&self) -> Result<BoundTx<E::Tx>> {
        Ok(BoundTx {
            tx: self.ex.begin()?,
            id: self.id,
        })
    }
}

impl<E: Executor + ?Sized> Executor for Bound<'_, E> {
    type Dialect = E::Dialect;

    fn query(&self, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
        self.ex.query(sql, args)
    }

    fn query_each(&self, sql: &str, args: &[Value], f: &mut crate::RowFn<'_>) -> Result<()> {
        self.ex.query_each(sql, args, f)
    }

    fn execute(&self, sql: &str, args: &[Value]) -> Result<u64> {
        self.ex.execute(sql, args)
    }

    fn copy_from(&self, table: &str, columns: &[&str], rows: &[Vec<Value>]) -> Result<u64> {
        self.ex.copy_from(table, columns, rows)
    }

    fn insert_keys(&self, sql: &str, args: &[Value], rows: usize) -> Result<Vec<Value>> {
        self.ex.insert_keys(sql, args, rows)
    }
}

impl<E: crate::aio::AsyncExecutor + ?Sized> crate::aio::AsyncExecutor for Bound<'_, E> {
    type Dialect = E::Dialect;

    async fn query(&self, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
        self.ex.query(sql, args).await
    }

    async fn query_each(&self, sql: &str, args: &[Value], f: &mut crate::RowFn<'_>) -> Result<()> {
        self.ex.query_each(sql, args, f).await
    }

    async fn execute(&self, sql: &str, args: &[Value]) -> Result<u64> {
        self.ex.execute(sql, args).await
    }

    async fn insert_keys(&self, sql: &str, args: &[Value], rows: usize) -> Result<Vec<Value>> {
        self.ex.insert_keys(sql, args, rows).await
    }
}

/// A transaction on one shard. There is no other kind.
#[derive(Debug)]
pub struct BoundTx<T> {
    tx: T,
    id: ShardId,
}

impl<T> BoundTx<T> {
    /// Which shard this is.
    pub fn shard(&self) -> ShardId {
        self.id
    }
}

impl<T: Executor> Executor for BoundTx<T> {
    type Dialect = T::Dialect;

    fn query(&self, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
        self.tx.query(sql, args)
    }

    fn query_each(&self, sql: &str, args: &[Value], f: &mut crate::RowFn<'_>) -> Result<()> {
        self.tx.query_each(sql, args, f)
    }

    fn execute(&self, sql: &str, args: &[Value]) -> Result<u64> {
        self.tx.execute(sql, args)
    }

    fn copy_from(&self, table: &str, columns: &[&str], rows: &[Vec<Value>]) -> Result<u64> {
        self.tx.copy_from(table, columns, rows)
    }

    fn insert_keys(&self, sql: &str, args: &[Value], rows: usize) -> Result<Vec<Value>> {
        self.tx.insert_keys(sql, args, rows)
    }
}

impl<T: Transaction> Transaction for BoundTx<T> {
    fn commit(self) -> Result<()> {
        self.tx.commit()
    }

    fn rollback(self) -> Result<()> {
        self.tx.rollback()
    }
}

impl<T: crate::aio::AsyncExecutor> crate::aio::AsyncExecutor for BoundTx<T> {
    type Dialect = T::Dialect;

    async fn query(&self, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
        self.tx.query(sql, args).await
    }

    async fn query_each(&self, sql: &str, args: &[Value], f: &mut crate::RowFn<'_>) -> Result<()> {
        self.tx.query_each(sql, args, f).await
    }

    async fn execute(&self, sql: &str, args: &[Value]) -> Result<u64> {
        self.tx.execute(sql, args).await
    }

    async fn insert_keys(&self, sql: &str, args: &[Value], rows: usize) -> Result<Vec<Value>> {
        self.tx.insert_keys(sql, args, rows).await
    }
}

impl<T: crate::aio::AsyncTransaction> crate::aio::AsyncTransaction for BoundTx<T> {
    async fn commit(self) -> Result<()> {
        self.tx.commit().await
    }

    async fn rollback(self) -> Result<()> {
        self.tx.rollback().await
    }
}

/// The shard map: a locator, and the databases it places keys onto, in
/// shard order.
pub struct Set<E> {
    loc: Box<dyn Locator>,
    shards: Vec<E>,
}

impl<E> fmt::Debug for Set<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Set({} shards)", self.shards.len())
    }
}

impl<E> Set<E> {
    /// A shard set. The first database is shard 0. The locator must place
    /// keys over exactly as many shards as it is given.
    pub fn new(loc: impl Locator + 'static, shards: Vec<E>) -> Result<Self> {
        if shards.is_empty() {
            return Err(Error::NoShard("a shard set needs at least one shard".into()));
        }
        if loc.n() != shards.len() {
            return Err(Error::NoShard(format!(
                "the locator places keys over {} shards and the set was given {}; a key would resolve to a \
                 shard that is not here",
                loc.n(),
                shards.len()
            )));
        }
        Ok(Set {
            loc: Box::new(loc),
            shards,
        })
    }

    /// How many shards there are.
    pub fn len(&self) -> usize {
        self.shards.len()
    }

    /// Never: a set holds at least one shard.
    pub fn is_empty(&self) -> bool {
        self.shards.is_empty()
    }

    /// Which shard a key's rows live on.
    pub fn locate(&self, key: &Key) -> Result<ShardId> {
        self.loc.locate(key)
    }

    /// The shard a key's rows live on.
    pub fn for_key(&self, key: &Key) -> Result<Bound<'_, E>> {
        self.for_id(self.loc.locate(key)?)
    }

    /// The shard a row lives on, by its model's shard key.
    pub fn for_row<M: ShardKeyed>(&self, row: &M) -> Result<Bound<'_, E>> {
        self.for_key(&row.shard_key())
    }

    /// A shard by position: a backfill walking shards in order, or an
    /// admin task about shard 3.
    pub fn for_id(&self, id: ShardId) -> Result<Bound<'_, E>> {
        match self.shards.get(id) {
            Some(ex) => Ok(Bound { ex, id }),
            None => Err(Error::NoShard(format!(
                "shard {id}, and there are {} (0 to {})",
                self.shards.len(),
                self.shards.len() - 1
            ))),
        }
    }

    /// Calls `f` once per shard, in order, and stops at the first error.
    /// Serial on purpose: a caller who wants concurrency has the shards
    /// from [`for_id`](Self::for_id).
    pub fn each(&self, mut f: impl FnMut(ShardId, Bound<'_, E>) -> Result<()>) -> Result<()> {
        for (id, ex) in self.shards.iter().enumerate() {
            f(id, Bound { ex, id })?;
        }
        Ok(())
    }
}

impl<E: Database> Set<E> {
    /// Starts a transaction on the one shard a key resolves to.
    pub fn begin(&self, key: &Key) -> Result<BoundTx<E::Tx>> {
        self.for_key(key)?.begin()
    }

    /// Runs `f` in a transaction on the one shard a key resolves to:
    /// committed when it returns `Ok`, rolled back when it returns an error.
    pub fn transaction<T>(&self, key: &Key, f: impl FnOnce(&BoundTx<E::Tx>) -> Result<T>) -> Result<T> {
        let tx = self.begin(key)?;
        match f(&tx) {
            Ok(v) => {
                tx.commit()?;
                Ok(v)
            }
            Err(e) => {
                let _ = tx.rollback();
                Err(e)
            }
        }
    }
}

impl<E: crate::aio::AsyncDatabase> Set<E> {
    /// Starts a transaction on the one shard a key resolves to, under the
    /// async API.
    pub async fn begin_async(&self, key: &Key) -> Result<BoundTx<E::Tx>> {
        let b = self.for_key(key)?;
        Ok(BoundTx {
            tx: b.ex.begin().await?,
            id: b.id,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Placements storm computes for the same keys (Go, at storm `ad7b640`):
    /// a tenant lands on the same shard from either.
    #[test]
    fn placement_matches_storm() {
        let uuid = [
            0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x00,
        ];
        let cases: [(Key, u64, usize, usize, usize); 8] = [
            (Key::from("acme"), 5160995160424030994, 1, 423, 3),
            (Key::from(""), 12638152016183539244, 7, 876, 0),
            (Key::from("tenant-42"), 10130737955110768357, 7, 534, 5),
            (Key::I64(0), 925820630484784613, 5, 224, 5),
            (Key::I64(1), 17140249297226746820, 3, 219, 3),
            (Key::I64(-7), 5104421162065357851, 4, 828, 5),
            (Key::I64(1234567890123), 14152099730905217038, 3, 168, 6),
            (Key::Uuid(uuid), 8742407762850684053, 6, 322, 5),
        ];
        for (k, hash, j10, j1000, m7) in cases {
            assert_eq!(k.hash64(), hash, "{k}");
            assert_eq!(Jump(10).locate(&k).unwrap(), j10, "{k}");
            assert_eq!(Jump(1000).locate(&k).unwrap(), j1000, "{k}");
            assert_eq!(Modulo(7).locate(&k).unwrap(), m7, "{k}");
        }
    }

    #[test]
    fn jump_moves_few_keys_when_a_shard_is_added() {
        let moved = (0..10_000i64)
            .filter(|n| {
                let k = Key::I64(*n);
                Jump(4).locate(&k).unwrap() != Jump(5).locate(&k).unwrap()
            })
            .count();
        // About a fifth.
        assert!((1_500..2_500).contains(&moved), "{moved}");
        for n in 0..1000i64 {
            let k = Key::I64(n);
            let (a, b) = (Jump(4).locate(&k).unwrap(), Jump(5).locate(&k).unwrap());
            assert!(a == b || b == 4, "a key only ever moves to the new shard");
        }
    }

    #[test]
    fn table_refuses_unknown_keys_and_bad_shards() {
        let t = Table::new(2, HashMap::from([(Key::from("acme"), 1)])).unwrap();
        assert_eq!(t.locate(&Key::from("acme")).unwrap(), 1);
        assert!(matches!(t.locate(&Key::from("acme ")), Err(Error::NoShard(_))));
        assert!(Table::new(2, HashMap::from([(Key::from("x"), 2)])).is_err());
    }

    #[test]
    fn set_checks_the_count() {
        assert!(Set::new(Jump(3), vec![(), ()]).is_err());
        let s = Set::new(Modulo(2), vec![(), ()]).unwrap();
        assert!(s.for_id(2).is_err());
        assert_eq!(s.for_id(1).unwrap().shard(), 1);
    }
}
