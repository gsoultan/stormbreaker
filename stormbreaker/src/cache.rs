//! The statement-shape cache.
//!
//! storm's first concept: a dynamic query has a bounded set of shapes, so
//! each shape is lowered to SQL once and reused for the life of the process.
//! A shape here is the query's structure with its values left out — which
//! columns, which operators, how many list elements — hashed together with
//! the model and dialect types. A warm shape does no SQL construction; it
//! also maps one-to-one onto the driver's prepared-statement cache, because
//! the text is byte-identical every time.

use std::any::TypeId;
use std::collections::HashMap;
use std::sync::{Arc, OnceLock, RwLock};

type Key = (TypeId, TypeId, u64);

fn cache() -> &'static RwLock<HashMap<Key, Arc<str>>> {
    static CACHE: OnceLock<RwLock<HashMap<Key, Arc<str>>>> = OnceLock::new();
    CACHE.get_or_init(Default::default)
}

/// Returns the SQL cached for `shape`, building it on the first call.
pub(crate) fn sql_for<M: 'static, D: 'static>(shape: u64, build: impl FnOnce() -> String) -> Arc<str> {
    let key = (TypeId::of::<M>(), TypeId::of::<D>(), shape);
    if let Some(s) = cache().read().unwrap_or_else(|e| e.into_inner()).get(&key) {
        return s.clone();
    }
    let sql: Arc<str> = build().into();
    cache()
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .entry(key)
        .or_insert(sql)
        .clone()
}

/// How many statement shapes have been compiled so far, across all models
/// and dialects. For tests and metrics.
pub fn compiled_shapes() -> usize {
    cache().read().unwrap_or_else(|e| e.into_inner()).len()
}

/// How many statement shapes have been compiled for model `M`, across
/// dialects.
pub fn compiled_shapes_of<M: 'static>() -> usize {
    let m = TypeId::of::<M>();
    cache()
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .keys()
        .filter(|k| k.0 == m)
        .count()
}
