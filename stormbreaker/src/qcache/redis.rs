//! Redis as the cache's store, through dbio-redis.

use std::time::Duration;

use dbio_redis::{Pool, PoolConfig};

use super::{Store, StoreError};

/// A [`Store`] on Redis, or anything that speaks RESP (Valkey, KeyDB,
/// Dragonfly), through a dbio-redis pool.
#[derive(Clone)]
pub struct RedisStore {
    pool: Pool,
}

impl std::fmt::Debug for RedisStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RedisStore(..)")
    }
}

impl RedisStore {
    /// Connects a pool to a URL such as `redis://localhost:6379/0`, opening
    /// the first connection now.
    ///
    /// A slow cache must not make a query slower than having none, so a
    /// URL that sets no `io_timeout` gets `io_timeout=250ms` (and
    /// `connect_timeout=1s` unless it sets one): past that, the read goes to
    /// the database.
    pub fn connect(url: &str) -> crate::Result<Self> {
        Self::connect_with(url, PoolConfig::default())
    }

    /// Connects with your own pool settings.
    pub fn connect_with(url: &str, config: PoolConfig) -> crate::Result<Self> {
        let url = with_timeouts(url);
        let pool = dbio_redis::pool(&url, config).map_err(driver)?;
        pool.get().map_err(|e| driver(e.to_string()))?;
        Ok(RedisStore { pool })
    }

    /// Wraps a pool you configured yourself.
    pub fn from_pool(pool: Pool) -> Self {
        RedisStore { pool }
    }

    /// The underlying dbio pool.
    pub fn pool(&self) -> &Pool {
        &self.pool
    }
}

fn driver(e: impl std::fmt::Display) -> crate::Error {
    crate::Error::Driver(format!("redis: {e}").into())
}

fn with_timeouts(url: &str) -> String {
    let mut out = url.to_string();
    for (name, default) in [("io_timeout", "250ms"), ("connect_timeout", "1s")] {
        if !url.contains(&format!("{name}=")) {
            out.push(if out.contains('?') { '&' } else { '?' });
            out.push_str(&format!("{name}={default}"));
        }
    }
    out
}

impl Store for RedisStore {
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, StoreError> {
        let mut conn = self.pool.get()?;
        Ok(conn.get::<Vec<u8>, _>(key)?)
    }

    fn mget(&self, keys: &[String]) -> Result<Vec<Option<Vec<u8>>>, StoreError> {
        let mut conn = self.pool.get()?;
        Ok(conn.cmd::<Vec<Option<Vec<u8>>>, _>(&("MGET", keys))?)
    }

    fn set(&self, key: &str, value: &[u8], ttl: Duration) -> Result<(), StoreError> {
        let mut conn = self.pool.get()?;
        Ok(conn.set_ex(key, value, ttl)?)
    }
}

#[cfg(test)]
mod tests {
    use super::with_timeouts;

    #[test]
    fn timeouts_are_added_only_where_missing() {
        assert_eq!(
            with_timeouts("redis://h/0"),
            "redis://h/0?io_timeout=250ms&connect_timeout=1s"
        );
        assert_eq!(
            with_timeouts("redis://h/0?io_timeout=2s"),
            "redis://h/0?io_timeout=2s&connect_timeout=1s"
        );
    }
}
