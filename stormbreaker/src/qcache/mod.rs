//! An opt-in, read-through cache of query results in front of any
//! [`Executor`]: storm's `qcache`, with Redis (`RedisStore`, feature
//! `redis`) as its usual store.
//!
//! It is a decorator on the port: wrap the executor once, and the rest of
//! the code is unchanged. A read is cached only through a [`Read`] view,
//! which names its time to live, the tags that invalidate it and the scope
//! it was read for:
//!
//! ```ignore
//! use std::time::Duration;
//! use stormbreaker::qcache::{Cache, Options, RedisStore};
//!
//! let store = RedisStore::connect("redis://localhost:6379/0")?;
//! let db = Cache::new(pool, store, Options::default());
//!
//! let read = db.read(Duration::from_secs(60)).tags(["products"]).scope(tenant_id);
//! let list = Product::query().filter(Product::ACTIVE.eq(true)).all(&read)?; // cached
//! p.insert(&db)?;                                    // never cached
//! db.invalidate(["products"])?;                      // after the commit
//! ```
//!
//! What it will not do, each on purpose:
//!
//! - Cache anything it was not asked to. A query through the [`Cache`]
//!   itself goes straight to the database.
//! - Cache across callers by default. The scope is part of every key, and
//!   a read with no scope is not cached unless [`Options::unscoped`] says
//!   every cached query returns the same rows to everyone.
//! - Invalidate implicitly. The cache sees SQL text, not tables; writes name
//!   their tags in [`Cache::invalidate`].
//! - Fail a query. A store that is down, slow or returns garbage costs a
//!   cache miss and a call to [`Options::on_error`], never an error.
//! - Cache writes, which pass straight through.
//!
//! Wrap a pool, not a transaction: a read inside a transaction must see the
//! transaction's own writes. [`Database::begin`] on a cache hands back the
//! pool's own, uncached transaction.

mod codec;
#[cfg(feature = "redis")]
mod redis;

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

use crate::error::Result;
use crate::executor::{Database, Executor};
use crate::value::{Row, Value};

#[cfg(feature = "redis")]
pub use self::redis::RedisStore;

/// The error a [`Store`] reports.
pub type StoreError = Box<dyn std::error::Error + Send + Sync>;

/// Where cached results live. `RedisStore` (feature `redis`) is one; anything with these
/// three calls is another.
///
/// There is no delete: invalidation writes a tag a new generation rather
/// than deleting entries (see [`Cache::invalidate`]), which is what makes
/// it race-free.
pub trait Store: Send + Sync {
    /// The value at `key`, or `None` when there is none. A miss is not an
    /// error.
    fn get(&self, key: &str) -> std::result::Result<Option<Vec<u8>>, StoreError>;

    /// The values at `keys`, in order, in one round trip.
    fn mget(&self, keys: &[String]) -> std::result::Result<Vec<Option<Vec<u8>>>, StoreError>;

    /// Writes `value` at `key`, expiring after `ttl` (always positive).
    fn set(&self, key: &str, value: &[u8], ttl: Duration) -> std::result::Result<(), StoreError>;
}

/// Something the cache swallowed, reported to [`Options::on_error`].
#[derive(Debug)]
#[non_exhaustive]
pub enum CacheError {
    /// A read had no scope and [`Options::unscoped`] is off; it ran
    /// uncached.
    NoScope,
    /// The store failed.
    Store(StoreError),
    /// An entry did not decode; it was treated as a miss.
    Corrupt,
}

impl fmt::Display for CacheError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CacheError::NoScope => f.write_str(
                "qcache: a cached read has no scope; it ran uncached (set Options::unscoped only if every \
                 cached query returns the same rows to every caller)",
            ),
            CacheError::Store(e) => write!(f, "qcache: store: {e}"),
            CacheError::Corrupt => f.write_str("qcache: an entry did not decode"),
        }
    }
}

impl std::error::Error for CacheError {}

/// A callback that hears the errors a cache swallows.
pub type OnError = Arc<dyn Fn(&CacheError) + Send + Sync>;

/// How a [`Cache`] behaves. The default is usable and safe: it caches
/// nothing that was not given a scope.
#[derive(Clone)]
pub struct Options {
    /// Starts every key the cache writes, so one Redis can serve several
    /// applications. Default `stormbreaker:qc:`.
    pub prefix: String,
    /// Caps the time to live any read may ask for, and is how long an
    /// invalidation is remembered: it must outlive every entry written
    /// before it. Default one hour.
    pub max_ttl: Duration,
    /// The largest encoded result the cache stores; a larger one is
    /// returned and not stored. Default 1 MiB.
    pub max_bytes: usize,
    /// Allows caching a read with no scope. Off, because the same SQL and
    /// arguments can return different rows to different callers (row-level
    /// security, a session role, a tenant chosen by connection).
    pub unscoped: bool,
    /// Hears every error the cache swallowed.
    pub on_error: Option<OnError>,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            prefix: "stormbreaker:qc:".into(),
            max_ttl: Duration::from_secs(3600),
            max_bytes: 1 << 20,
            unscoped: false,
            on_error: None,
        }
    }
}

impl fmt::Debug for Options {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Options")
            .field("prefix", &self.prefix)
            .field("max_ttl", &self.max_ttl)
            .field("max_bytes", &self.max_bytes)
            .field("unscoped", &self.unscoped)
            .field("on_error", &self.on_error.is_some())
            .finish()
    }
}

/// What a cache has done so far.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    /// Reads answered from the store.
    pub hits: u64,
    /// Cacheable reads that went to the database.
    pub misses: u64,
    /// Results written to the store.
    pub stores: u64,
    /// Reads marked cacheable that could not be (no scope, tag generations
    /// unknown) and went to the database.
    pub bypassed: u64,
    /// Errors swallowed.
    pub errors: u64,
}

/// An executor that answers [`Read`]s from a [`Store`]. Everything through
/// the cache itself passes straight to the executor it wraps.
pub struct Cache<E, S> {
    inner: E,
    store: S,
    opt: Options,
    hits: AtomicU64,
    misses: AtomicU64,
    stores: AtomicU64,
    bypassed: AtomicU64,
    errors: AtomicU64,
}

impl<E, S> fmt::Debug for Cache<E, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Cache")
            .field("opt", &self.opt)
            .field("stats", &self.stats())
            .finish()
    }
}

impl<E, S> Cache<E, S> {
    /// What the cache has done so far.
    pub fn stats(&self) -> Stats {
        Stats {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            stores: self.stores.load(Ordering::Relaxed),
            bypassed: self.bypassed.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
        }
    }
}

impl<E: Executor, S: Store> Cache<E, S> {
    /// Wraps `inner`.
    pub fn new(inner: E, store: S, opt: Options) -> Self {
        Cache {
            inner,
            store,
            opt,
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            stores: AtomicU64::new(0),
            bypassed: AtomicU64::new(0),
            errors: AtomicU64::new(0),
        }
    }

    /// A view whose reads are cached for `ttl` (capped at
    /// [`Options::max_ttl`]). Pass it where an executor goes.
    pub fn read(&self, ttl: Duration) -> Read<'_, E, S> {
        Read {
            cache: self,
            ttl: ttl.min(self.opt.max_ttl),
            tags: Vec::new(),
            scope: None,
        }
    }

    /// The executor this cache wraps.
    pub fn inner(&self) -> &E {
        &self.inner
    }

    /// The store.
    pub fn store(&self) -> &S {
        &self.store
    }

    /// Makes every entry read under any of `tags` unreachable, in every
    /// scope. Call it after the write it answers for has committed: before,
    /// a concurrent reader can still store the old rows under the new
    /// generation.
    ///
    /// It writes each tag a fresh random generation rather than deleting
    /// entries, which needs no index of entries and cannot race a reader
    /// storing an old result. Unlike a read, a failed invalidation returns
    /// its error: it would leave stale answers for up to the TTL.
    pub fn invalidate<I: IntoIterator<Item = T>, T: AsRef<str>>(&self, tags: I) -> Result<()> {
        let ttl = self.opt.max_ttl + Duration::from_secs(60);
        for t in tags {
            let generation = uuid::Uuid::new_v4();
            self.store
                .set(&self.tag_key(t.as_ref()), generation.as_bytes(), ttl)
                .map_err(|e| crate::Error::Driver(format!("qcache: invalidate {:?}: {e}", t.as_ref()).into()))?;
        }
        Ok(())
    }

    fn fail(&self, e: CacheError) {
        self.errors.fetch_add(1, Ordering::Relaxed);
        if let Some(f) = &self.opt.on_error {
            f(&e);
        }
    }

    fn tag_key(&self, tag: &str) -> String {
        format!("{}t:{tag}", self.opt.prefix)
    }

    /// The entry's key, or `None` when this read cannot have one.
    fn key(&self, r: &Read<'_, E, S>, sql: &str, args: &[Value]) -> Option<String> {
        if r.scope.is_none() && !self.opt.unscoped {
            self.fail(CacheError::NoScope);
            return None;
        }
        let gens = if r.tags.is_empty() {
            Vec::new()
        } else {
            let keys: Vec<String> = r.tags.iter().map(|t| self.tag_key(t)).collect();
            match self.store.mget(&keys) {
                Ok(g) if g.len() == keys.len() => g,
                Ok(g) => {
                    self.fail(CacheError::Store(
                        format!("MGET returned {} values for {} keys", g.len(), keys.len()).into(),
                    ));
                    return None;
                }
                Err(e) => {
                    // Without the generations there is no telling whether
                    // an entry predates an invalidation.
                    self.fail(CacheError::Store(e));
                    return None;
                }
            }
        };
        let mut b = Vec::with_capacity(64 + sql.len() + 16 * args.len());
        b.push(codec::VERSION);
        match &r.scope {
            Some(s) => {
                b.push(1);
                codec::put_str(&mut b, s.as_bytes());
            }
            None => b.push(0),
        }
        codec::put_str(&mut b, sql.as_bytes());
        codec::put_uvarint(&mut b, args.len() as u64);
        for a in args {
            codec::put_value(&mut b, a);
        }
        codec::put_uvarint(&mut b, r.tags.len() as u64);
        for (t, g) in r.tags.iter().zip(&gens) {
            codec::put_str(&mut b, t.as_bytes());
            match g {
                Some(g) => {
                    b.push(1);
                    codec::put_str(&mut b, g);
                }
                None => b.push(0),
            }
        }
        let sum = Sha256::digest(&b);
        let mut key = format!("{}q:", self.opt.prefix);
        for byte in sum {
            key.push_str(&format!("{byte:02x}"));
        }
        Some(key)
    }

    fn query_cached(&self, r: &Read<'_, E, S>, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
        if r.ttl.is_zero() {
            return self.inner.query(sql, args);
        }
        let Some(key) = self.key(r, sql, args) else {
            self.bypassed.fetch_add(1, Ordering::Relaxed);
            return self.inner.query(sql, args);
        };
        match self.store.get(&key) {
            Err(e) => self.fail(CacheError::Store(e)),
            Ok(Some(entry)) => match codec::decode_rows(&entry) {
                Some(rows) => {
                    self.hits.fetch_add(1, Ordering::Relaxed);
                    return Ok(rows);
                }
                None => self.fail(CacheError::Corrupt),
            },
            Ok(None) => {}
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        let rows = self.inner.query(sql, args)?;
        let entry = codec::encode_rows(&rows);
        if entry.len() <= self.opt.max_bytes {
            match self.store.set(&key, &entry, r.ttl) {
                Ok(()) => {
                    self.stores.fetch_add(1, Ordering::Relaxed);
                }
                Err(e) => self.fail(CacheError::Store(e)),
            }
        }
        Ok(rows)
    }
}

/// Everything through the cache itself passes straight through.
impl<E: Executor, S: Store> Executor for Cache<E, S> {
    type Dialect = E::Dialect;

    fn query(&self, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
        self.inner.query(sql, args)
    }

    fn execute(&self, sql: &str, args: &[Value]) -> Result<u64> {
        self.inner.execute(sql, args)
    }

    fn copy_from(&self, table: &str, columns: &[&str], rows: &[Vec<Value>]) -> Result<u64> {
        self.inner.copy_from(table, columns, rows)
    }

    fn insert_keys(&self, sql: &str, args: &[Value], rows: usize) -> Result<Vec<Value>> {
        self.inner.insert_keys(sql, args, rows)
    }
}

/// A transaction begun on a cache is the wrapped pool's own, uncached.
impl<E: Database, S: Store> Database for Cache<E, S> {
    type Tx = E::Tx;

    fn begin(&self) -> Result<E::Tx> {
        self.inner.begin()
    }
}

/// A view of a [`Cache`] whose reads are cached: see [`Cache::read`].
/// Writes through it pass straight through.
pub struct Read<'c, E, S> {
    cache: &'c Cache<E, S>,
    ttl: Duration,
    tags: Vec<String>,
    scope: Option<String>,
}

impl<E, S> fmt::Debug for Read<'_, E, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Read")
            .field("ttl", &self.ttl)
            .field("tags", &self.tags)
            .field("scope", &self.scope)
            .finish()
    }
}

impl<E, S> Read<'_, E, S> {
    /// The tags whose [`Cache::invalidate`] drops these reads.
    pub fn tags<I: IntoIterator<Item = T>, T: Into<String>>(mut self, tags: I) -> Self {
        self.tags.extend(tags.into_iter().map(Into::into));
        self
    }

    /// Who the reads are for, such as a tenant or user id: part of every
    /// key, so one caller never sees rows read for another.
    pub fn scope(mut self, scope: impl Into<String>) -> Self {
        self.scope = Some(scope.into());
        self
    }
}

impl<E: Executor, S: Store> Executor for Read<'_, E, S> {
    type Dialect = E::Dialect;

    fn query(&self, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
        self.cache.query_cached(self, sql, args)
    }

    fn execute(&self, sql: &str, args: &[Value]) -> Result<u64> {
        self.cache.inner.execute(sql, args)
    }

    fn copy_from(&self, table: &str, columns: &[&str], rows: &[Vec<Value>]) -> Result<u64> {
        self.cache.inner.copy_from(table, columns, rows)
    }

    fn insert_keys(&self, sql: &str, args: &[Value], rows: usize) -> Result<Vec<Value>> {
        self.cache.inner.insert_keys(sql, args, rows)
    }
}

/// A [`Store`] in this process's memory: for tests, and for one process
/// that wants the cache without Redis. Expired entries are dropped as they
/// are read.
#[derive(Debug, Default)]
pub struct MemoryStore {
    map: Mutex<HashMap<String, (Vec<u8>, Instant)>>,
}

impl MemoryStore {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// How many live entries it holds.
    pub fn len(&self) -> usize {
        let now = Instant::now();
        self.lock().values().filter(|(_, until)| *until > now).count()
    }

    /// Whether it holds no live entry.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, (Vec<u8>, Instant)>> {
        self.map.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn live(map: &mut HashMap<String, (Vec<u8>, Instant)>, key: &str) -> Option<Vec<u8>> {
        match map.get(key) {
            Some((v, until)) if *until > Instant::now() => Some(v.clone()),
            Some(_) => {
                map.remove(key);
                None
            }
            None => None,
        }
    }
}

impl Store for MemoryStore {
    fn get(&self, key: &str) -> std::result::Result<Option<Vec<u8>>, StoreError> {
        Ok(Self::live(&mut self.lock(), key))
    }

    fn mget(&self, keys: &[String]) -> std::result::Result<Vec<Option<Vec<u8>>>, StoreError> {
        let mut map = self.lock();
        Ok(keys.iter().map(|k| Self::live(&mut map, k)).collect())
    }

    fn set(&self, key: &str, value: &[u8], ttl: Duration) -> std::result::Result<(), StoreError> {
        self.lock()
            .insert(key.to_string(), (value.to_vec(), Instant::now() + ttl));
        Ok(())
    }
}

impl<T: Store + ?Sized> Store for Arc<T> {
    fn get(&self, key: &str) -> std::result::Result<Option<Vec<u8>>, StoreError> {
        (**self).get(key)
    }

    fn mget(&self, keys: &[String]) -> std::result::Result<Vec<Option<Vec<u8>>>, StoreError> {
        (**self).mget(keys)
    }

    fn set(&self, key: &str, value: &[u8], ttl: Duration) -> std::result::Result<(), StoreError> {
        (**self).set(key, value, ttl)
    }
}
