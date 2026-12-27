# Porting storm to Rust — the plan

stormbreaker is a Rust port of [storm](https://github.com/gsoultan/storm), the
compile-time ORM for Go. storm is large (about 170k lines of Go across ten
SQL and NoSQL back ends), so the port lands in phases, one pull request each,
with a working, tested core first.

**Standing rule:** storm keeps moving. Every storm improvement is mirrored
here: each phase ports storm's *current* `main`, and a storm change that
touches a phase already ported gets a matching stormbreaker change.
The storm revision each phase was checked against is recorded below.

## How storm's ideas map to Rust

| storm (Go) | stormbreaker (Rust) | Why |
|---|---|---|
| `storm generate` writes a package per table | `#[derive(Model)]` proc macro | Rust's compile-time code generation is the macro system; no separate build step, and the output is checked by the same compiler run. |
| Model + `Schema` method with field pointers | Struct + `#[storm(...)]` attributes | Attributes are the idiomatic way to annotate fields; renames still follow the field because columns are typed constants (`User::EMAIL`). |
| Shape mask → cached statement | Shape hash → cached statement (`cache.rs`) | Same thesis: a dynamic query's text is built once per structure and values are always bound. |
| Dialect is a build-time parameter | Dialect is a zero-sized type parameter | Monomorphisation gives "no dialect branch at run time" for free. |
| `Executor` port, four methods (ADR-0005) | `Executor` trait, two methods, plus `Database`/`Transaction` (ADR-0011) | Object-safe, so it can be decorated (hooks, caching, counting). `CopyFrom` and `Batch` come back with phase 3. |
| caduceus, storm's own pure-Go drivers | [dbio](https://github.com/gsoultan/dbio), caduceus's Rust port | PostgreSQL runs on `dbio-postgres`, and MySQL will run on `dbio-mysql`. dbio has no SQLite driver, so SQLite runs on rusqlite's bundled libsqlite3, as storm reaches SQLite outside caduceus. Only `driver/` names a driver. |
| Blocking `database/sql`-style calls | A blocking port over dbio's blocking connections and pool | Same model as storm in Go. dbio's async API runs on kinetio, a thread-per-core runtime whose connections belong to one core; the async API (`aio`, phase 4c) runs on it behind the `kinetio` feature. From tokio, call the blocking port through `spawn_blocking`. |
| `migrate.Auto` + `DestructiveError` | `migrate::auto` + `Error::Destructive` | Same contract: refuse the whole plan, advisory lock, plan after the lock, one transaction. |
| `AutoOptions.Accept` | `AutoOptions::accept` | Same. |
| SQLite table rebuild | Same, `ChangeKind::RebuildTable` | Same guard, plus `PRAGMA foreign_key_check` before commit. |
| Typed constraint errors | `Error::Constraint(ConstraintError)` | Same: one handler for every engine. |

## Phases

### Phase 1 — core (this PR)

Checked against storm `main` at `ad7b640` (caduceus v0.3.0).

- [x] `#[derive(Model)]`: table definition as a `const`, positional row decoder, typed column constants, `renamed_from`, `unique`, `index`, multi-column `index(...)`, `max_len`, `default`, `skip`.
- [x] Types: `bool`, `i16`, `i32`, `i64`, `f32`, `f64`, `String`, `Vec<u8>`, `Option<T>`.
- [x] Typed query builder: `eq/ne/lt/le/gt/ge/like/is_in/not_in/between/is_null`, `and/or/not`, order, limit/offset (bound), `all/first/count/exists`, filtered `update`/`delete` (unfiltered refused unless `delete_all`).
- [x] Statement-shape cache; `= NULL` lowered to `IS NULL`.
- [x] CRUD by key: `insert` (generated key read back with `RETURNING`), `update`, `delete`, `find`, `get`.
- [x] Dialects: PostgreSQL, SQLite (runtime + migrations); MySQL/MariaDB (SQL and DDL rendering only).
- [x] Migrations: introspection (PostgreSQL, SQLite), diff, `plan`, `auto` with the destructive guard (drops, narrowing, NOT NULL tightening, NOT NULL without default, index drops), `accept`, `declared_only`, PostgreSQL advisory lock, SQLite rebuild.
- [x] Tests: unit tests for the diff, SQL pinned per dialect, end to end on SQLite, end to end on PostgreSQL 16 (including four concurrent migrators).

### Phase 2 — writes and hooks

Checked against storm `main` at `ad7b640` (no storm commits landed between phases 1 and 2).

- [x] Statement hooks: `hooks::Hooked` decorates any executor (database and its transactions) with `before`/`after` around every statement; `before` can refuse.
- [x] Lifecycle hooks: `#[storm(hooks)]` + `impl Hooks`: `before_create`, `after_create`, `before_update`, `after_update`, `before_delete`, `after_delete`, `after_find`, each given the caller's executor so it writes in the caller's transaction.
- [x] Upsert: `upsert(db, OnConflict::columns([...]).update([...]))`, do-nothing or update; the target must be a unique index (partial ones included, with their predicate repeated); `insert_many` with keys written back in order.
- [x] Soft delete: `#[storm(soft_delete)]` on an `Option<DateTime<Utc>>`; every read leaves deleted rows out (`with_deleted`, `only_deleted` to see them), `delete` marks, `force_delete` removes, `restore` clears; unique indexes become partial, scoped to live rows.
- [x] Row locking: `for_update`, `for_share`, `skip_locked`, `no_wait`; refused on SQLite, which has no row locks.
- [x] Foreign keys: `#[storm(references = "t(c)", on_delete = "cascade")]` and composite `#[storm(foreign_key(...))]`; created in dependency order, diffed (dropping one is destructive), rebuilt on SQLite.
- [x] Types: `uuid::Uuid`, `chrono::DateTime<Utc>`, `NaiveDateTime`, `NaiveDate`, `serde_json::Value` (jsonb), `rust_decimal::Decimal`.
- [x] Moved to phase 3: dirty tracking, diffing column defaults, `CHECK` constraints. Arrays moved to phase 4.

### Between phases 2 and 3 — drivers on dbio

- [x] PostgreSQL on `dbio-postgres` (blocking connections and pool), SQLite on rusqlite; the port, CRUD, queries, hooks and migrations are blocking, as storm's are in Go.

### Phase 3 — schema details, search, and reads beyond one table

Checked against storm `main` at `ad7b640` (no storm commits landed since phase 2).

- [x] Column defaults diffed: compared after normalising casts, parentheses and `now()`; PostgreSQL and MySQL `SET`/`DROP DEFAULT` in place (not destructive), SQLite rebuilds.
- [x] `CHECK` constraints: `#[storm(check(name = "...", expr = "..."))]`; created with the table, introspected (`pg_get_constraintdef`, SQLite's CREATE TABLE text), added and dropped by name; dropping one is destructive; SQLite rebuilds.
- [x] Full-text search: `#[storm(fulltext)]` on a text column and `Col::matches(text)`. PostgreSQL: a GIN index over `to_tsvector('simple', col)` and `websearch_to_tsquery`. MySQL: `FULLTEXT` and `MATCH ... AGAINST`. SQLite: an external-content FTS5 table kept in step by triggers, rebuilt with its table; search words are quoted so FTS5 syntax is searched for. A match on a column with no full-text index is refused before it is sent.
- [x] Dirty tracking: `Tracked<M>` remembers the values a row was loaded or saved with, and `save` updates only the columns that changed, so a concurrent change to another column survives. `update_columns(db, &[...])` for a partial update named by hand. (storm keeps a dirty mask on the model; a wrapper does the same without generated setters.)
- [x] Aggregates: `sum`, `avg` (as `f64`), `min`, `max` and `count_by` (`GROUP BY` with counts), over any filter.
- [x] Relations as fetch plans: `with_many(Child::FK)` returns `Vec<(Parent, Vec<Child>)>` and `with_one::<Parent, _>(Child::FK)` returns `Vec<(Child, Option<Parent>)>`, two queries whatever the row count (keys sent in chunks of 1000), with `children(|q| ...)` to filter or order the children.

### Phase 3b — joins, projections, raw SQL and bulk load

Checked against storm `main` at `ad7b640` (still no storm commits since phase 2).

- [x] `copy_from`, the fourth method of the port: `Executor::copy_from(table, columns, rows)` and `Crud::copy_from(&[M], db)`. PostgreSQL streams binary `COPY ... FROM STDIN` through dbio-postgres (in a transaction too); other engines fall back to multi-row `INSERT`s sized under the parameter limit. Statement hooks see one `Kind::Copy`; lifecycle hooks do not run and keys are not read back.
- [x] Joins: `query().join((Child::FK, Parent::ID))` returns `Vec<(Child, Parent)>`, and `left_join` returns `Vec<(Child, Option<Parent>)>`. Tables are aliased `t0`/`t1`, so a self-join works; `filter_other` and `order_by_other` reach the joined table (its conditions go in `ON`, so a left join keeps unmatched rows), and its soft-delete column is honoured. A nullable key may join a non-null one. Row locks on a join are refused.
- [x] Projections: `pluck(db, Col)` returns `Vec<T>`, and `project(db, (A, B, ...))` returns typed tuples of up to six columns, with no model built.
- [x] `sql!`: raw SQL whose values are always bound. The macro checks at compile time that the SQL is a literal, that placeholders and values line up, and that no placeholder sits inside a quoted string; the dialect's placeholders are written in when it runs. `query_as::<(A, B)>`, `models::<M>` and `execute`.

### Phase 3c — grouping, unions, many-to-many, checked raw SQL

Checked against storm `main` at `ad7b640` (still no storm commits since phase 2).

- [x] Grouping with `HAVING`: `query().group_by(Col)` then `count`, `sum`, `avg`, `min` or `max` per group, as `Vec<(key, value)>` in key order. `having(Aggregate::count().ge(2))` and `having(Aggregate::sum(Col).gt(x))` add up with `AND`; compared values are widened to the aggregate's cast type so PostgreSQL sees matching types. `limit` caps the groups. Soft-deleted rows are left out.
- [x] Unions: `a.union(b)`, `a.union_all(b)`, chained, with `order_by`, `limit`, `offset` and `count` over the combined rows. Each side sits in its own subquery, so its own filter, order and limit hold on every engine.
- [x] Many-to-many: `with_many_through(Link::LEFT, Link::RIGHT, Target::KEY)` returns `Vec<(M, Vec<C>)>` in three queries (parents, link pairs only, targets), keys in chunks of 1000, with `children(|q| ...)` to filter or order the targets.
- [x] `sql!` checked at build time: with the `check-sqlite` or `check-postgres` feature and `STORMBREAKER_CHECK_URL` set (`sqlite:dev.db`, relative to the crate, or `postgres://...`), each statement is prepared, never run, on that database. A wrong table or column, a syntax error or a placeholder count the engine disagrees with fails the build. SQLite files are opened read-only. Unset, nothing is checked. Cargo does not see schema changes, so rebuild (`cargo clean -p <crate>` or touch the file) after migrating the dev database.

### Later — reads still to come

- Top-N per group, anti-joins (`NOT EXISTS`) and joins of more than two tables in the builder (until then, `sql!`).
- Result-column checking for `sql!` (the tuple type against the prepared statement's columns), and a `sql!` statement as a join source.
- Pipelined batches.

### Phase 4a — MySQL and MariaDB at run time

Checked against storm `main` at `ad7b640` (still no storm commits since phase 2).

- [x] `driver::mysql::MySqlDb` and `MySqlTx` on dbio-mysql (blocking, pooled; `mysql` feature). Constraint errors (duplicate key, foreign key, NOT NULL, CHECK) map to `Error::Constraint` with the constraint's name.
- [x] Generated keys without `RETURNING`: a new `Executor::insert_keys` reads the connection's last insert id. A multi-row insert's keys are one consecutive run spaced by `auto_increment_increment`, which InnoDB guarantees for a VALUES list. An upsert that updates reports the existing row's key through `LAST_INSERT_ID(key)`, as `RETURNING` does elsewhere.
- [x] Introspection from `information_schema`: columns (display widths dropped, MySQL 8's unquoted and MariaDB's quoted defaults read alike), indexes (the index MySQL adds for a foreign key is the key's, not the model's), foreign keys, CHECK constraints (MariaDB's JSON check is read as the column's type). `migrate::auto` and `plan` work on MySQL.
- [x] Unique indexes over live rows (soft delete) without partial indexes: a virtual column that is 1 where the predicate holds and NULL elsewhere, added to the unique index; read back as the partial index the model declares.
- [x] Migrations hold `GET_LOCK` and release it before the transaction ends, so a pooled connection never keeps it. MySQL commits around each DDL statement, so a failure half way leaves the earlier steps applied; the destructive-step guard still refuses a plan before anything runs.
- [x] UTC throughout: `Timestamp` columns are `DATETIME(6)` (no session time-zone shift, no 2038 limit) and soft delete stamps `UTC_TIMESTAMP(6)`.
- [x] An indexed `String` with no `max_len` is `varchar(255)` on MySQL, which cannot index `LONGTEXT`.
- [x] Full-text search in boolean mode with every word required, matching PostgreSQL and SQLite.
- [x] Every shared suite (phases 2 to 3c and the end-to-end test) runs on MySQL 8.4 and MariaDB 11.4 in CI.

### Phase 4b — array columns

- [x] `Vec<T>` columns for `bool`, `i16`, `i32`, `i64`, `f32`, `f64`, `String` and `Uuid` (`ArrayElem`): native arrays on PostgreSQL (binary encoding both ways), JSON arrays on MySQL and SQLite.
- [x] `Col::contains(v)`: `$1 = ANY (col)` on PostgreSQL, `JSON_CONTAINS(col, ?)` on MySQL, `EXISTS (SELECT 1 FROM json_each(col) ...)` on SQLite.
- [x] Migrations read array columns back as declared (PostgreSQL's `_int8`-style names, MySQL's and MariaDB's JSON), so the plan stays empty.

### Phase 4c — the async API on kinetio

- [x] `aio::AsyncExecutor`, `AsyncDatabase`, `AsyncTransaction`: the port, awaited. Runtime-agnostic traits; the drivers behind the `kinetio` feature are `AsyncPgDb`/`AsyncPgTx` and `AsyncMySqlDb`/`AsyncMySqlTx` on dbio's kinetio API.
- [x] Async terminals for queries (`all`, `first`, `count`, `exists`, `project`, `pluck`, `update`, `delete`, `delete_all`, `force_delete`, `restore`), `AsyncCrud` (insert, insert_many, upsert, update, update_columns, delete, force_delete, restore, find, get), `Tracked::save_async` and raw SQL. Each builds its statement with the blocking call's code: the statements are refactored into shared builders, so the two cannot drift.
- [x] Lifecycle hooks get `aio::Offline`, an executor that refuses statements: hooks that change only the row run unchanged; hooks that query fail the call.
- [x] One suite on PostgreSQL, MySQL 8.4 and MariaDB 11.4, and a recorder test that pins the statements.

Still blocking: migrations, joins, grouping, unions, eager loading and `copy_from`.

### Later — more for MySQL and async

- `sql!` build-time checks against MySQL.
- Async joins, grouping, unions and eager loading; async `copy_from` (PostgreSQL `COPY`).

### Later — more engines

- SQL Server (dbio-mssql), Oracle (experimental), CockroachDB (PostgreSQL client, with its refusals), ClickHouse (emulated keys and counts).
- Functions, views and triggers as part of the model; partitions; range types.

### Phase 5a — the query cache, with Redis as its store

Checked against storm `main` at `ad7b640`.

- [x] `qcache::Cache`, storm's read-through cache, as an `Executor` decorator. Go marks a read through its context; here a read goes through a `Read` view (`cache.read(ttl).tags([..]).scope(tenant)`) that is itself an executor, so nothing else changes. Reads through the cache itself, writes, `copy_from` and transactions pass straight through.
- [x] storm's rules kept: a read with no scope is not cached unless `Options::unscoped`; invalidation writes each tag a fresh generation (no deletes, no race); a failing or slow store costs a miss and an `on_error` call, never an error; an oversized result is returned and not stored; TTLs are capped at `max_ttl`, which an invalidation outlives.
- [x] Keys are a SHA-256 over the scope, the SQL, every argument (type-tagged: `I32(1)` and `I64(1)` differ) and each tag's generation. Entries replay every value exactly, NULL types included; a damaged entry is a miss.
- [x] `RedisStore` on dbio-redis (feature `redis`), with a 250 ms I/O timeout unless the URL sets one; `MemoryStore` for tests and single processes.

### Phase 5b — MongoDB as a back end

Checked against storm `main` at `ad7b640`. storm's `DIALECTS.md` ("MongoDB is a back end, not a dialect") is the reference.

- [x] `mongo::MongoDb` (feature `mongo`) on dbio-mongo's pool: typed queries (`all`, `first`, `count`, `exists`, `project`, `pluck`, `update`, `delete`, `delete_all`, `force_delete`, `restore`) and row CRUD (`insert`, `insert_many` in batches of 1000, `find`, `get`, `update_row`, `update_columns`, `delete_row`, `force_delete_row`, `restore_row`), with lifecycle hooks.
- [x] `MongoDb::transaction(|tx| ..)`: the same methods on `MongoTx`, committed on `Ok`, aborted on an error.
- [x] Filters lowered with SQL's NULL semantics: `ne` → `$nin: [v, null]`, `not_in` adds `$ne: null`, a comparison with NULL matches nothing, `like` → anchored regex over escaped text, `contains` matches an array element. `not` is refused (`$nor` matches NULLs).
- [x] Soft delete stamps `$$NOW`; reads exclude, include or only see deleted documents as in SQL. Paged counts agree with SQL's.
- [x] Types: UUIDs as binary subtype 4, decimals as Decimal128 (scale kept), timestamps as BSON datetimes (milliseconds), dates as midnight UTC, JSON as documents, arrays as arrays.
- [x] `migrate`: a strict `$jsonSchema` validator per collection (types, NOT NULL, `max_len`), `collMod` when it exists; unique indexes partial over live documents and over documents that hold a value, as SQL's UNIQUE admits many NULLs.
- [x] Errors: duplicate keys → `Constraint(Unique)` with the index name; validation failures → `Constraint(Check)`. Generated keys, composite keys, CHECK constraints and full-text indexes are refused with `Unsupported`.
- [ ] Joins (`$lookup`), grouping (`$group`), eager loading, upserts and the async API.

### Phase 5c — Cassandra and ScyllaDB

Checked against storm `main` at `ad7b640`. storm's `DIALECTS.md` ("Cassandra and ScyllaDB run native CQL") and `runtime/caduceusdrv/cqldrv` are the reference.

- [x] `cql::CqlDb` (feature `cassandra`) on dbio-cassandra's pool, with the same typed queries and row CRUD as `mongo::MongoDb`.
- [x] Reads: a filter that pins the key with `eq` or `is_in` reads those partitions alone; any other read is a scan with plain-column equality pushed to the server (`ALLOW FILTERING`), the rest of the filter evaluated in the driver with SQL's three-valued logic (`not` included), then ordered (NULLs last ascending, as on PostgreSQL) and paged.
- [x] Insert is `IF NOT EXISTS`. Update and delete read, then write each row with a lightweight transaction conditioned on every column it held; a row changed in between is read again and written if it still matches. An update never creates a missing row.
- [x] NOT NULL, `max_len` and unique keys (partial over live rows on soft-delete tables) are kept by the driver; the lookup and the write are not locked together, as in storm.
- [x] Native types (boolean, smallint, int, bigint, float, double, text, blob, uuid, timestamp, date, decimal, `list<..>`); JSON as text. storm stores timestamps as text; native timestamps are used here, ordered in the driver.
- [x] `migrate` creates tables and adds missing columns; a column of the wrong type is refused. Unlike storm there is no `_storm_schema` table: the rules come from the compiled model.
- [x] Tested against ScyllaDB 6.2 and Cassandra 5.0, both in CI.
- [ ] Joins, grouping, unions, eager loading, recursive reads, versioned updates and the async API, which storm has.

### Phase 6a — sharding, with the shard key in the type

Checked against storm `main` at `ad7b640`. storm's `runtime/shard` and `docs/API.md` §8c are the reference.

- [x] `#[storm(shard_key)]` on one field (text, integer or UUID; never nullable) makes the model `Sharded` and implements `ShardKeyed` (`SHARD_COLUMN`, `shard_key()`), storm's `ShardKeyOf`.
- [x] Every query, CRUD call, relation loader, join and `Raw::models` on a sharded model needs an executor that `Reaches<Sharded>`: a `Bound` or `BoundTx`. A pool is a compile error with a message that says how to route. Unsharded models run anywhere, a `Bound` included. A relation from an unsharded model into a sharded one needs a `Bound` too.
- [x] `Set` over any executors: `for_key`, `for_row`, `for_id`, `locate`, `each` (serial, no fan-out), `begin`/`transaction` on one shard, `begin_async`. `Bound::pin` for a test or a single database.
- [x] Locators `Jump`, `Modulo` and `Table`, with storm's FNV-1a hash and jump arithmetic, checked against placements computed by storm's Go code.
- [x] MongoDB and Cassandra take unsharded models only (compile error otherwise): they spread data across nodes themselves.
- [ ] storm's `shard.Unit` (a unit of work refused across shards) has no counterpart, since stormbreaker has no unit of work; a `BoundTx` is one shard by construction. Two sharded models in one relation are not yet checked for sharing a shard key.

### Phase 6b — the command line

- [x] `stormbreaker::cli`: `import`, `ddl`, `diff` (to stdout, or a timestamped file with `--out` and `--name`), `verify` (exit 1 on drift) and `migrate`, with `--declared-only` and `--allow-destructive`. Each is also a function (`cli::import`, `cli::ddl`, `cli::run`).
- [x] storm's command is generated per module with its models compiled in; here a two-line `src/bin/stormbreaker.rs` calling `cli::main(&[..])` does the same. The `stormbreaker-cli` crate installs a model-free `stormbreaker` for `import`, and says what to do for the rest.
- [x] `import` maps each column back through the dialect's own type names, keeps index, foreign key and check names, recognises stormbreaker's soft-delete shape, and reports what it cannot carry over (unmapped types, predicates, composite keys). An imported SQLite schema compiles and migrates to a schema `verify` finds identical (`tests/cli.rs`, against a golden file); PostgreSQL and MySQL checked by hand.
- [ ] storm's `explain`, `lint`, `watch`, `portable` and `verify -stale`. On MySQL an array column imports as JSON, since both are stored as `json`.

### Phase 6c — benchmarks

- [x] `stormbreaker-bench`, its own workspace so sqlx, diesel, sea-orm and libpq stay out of every other build: storm's fixture (50,000 users, 100 orgs) and storm's three queries (get by key, 1,000-row scan, six dynamic filters), against sqlx, diesel and sea-orm on PostgreSQL. Every library must return the same rows before anything is timed; allocations are counted per query, as storm's `ALLOCS` does.
- [x] Results in `stormbreaker-bench/RESULTS.md`: fastest with fewest allocations for a single row, level with diesel and well ahead of sqlx and sea-orm on dynamic filters, level with diesel on time and, after streaming, on allocations for 1,000 rows.
- [x] Rows stream from the driver into the model: `Executor::query_each` hands each row's values to `Model::from_values` (generated by the derive) as they are read, so a scan no longer builds a `Vec<Value>` per row. PostgreSQL, MySQL and SQLite stream; any other executor falls back to `query`. A 1,000-row scan now allocates as diesel does (3,019 against 3,018) instead of 4,028, and a single `get` 6 times instead of 8. The async port streams the same way (`AsyncExecutor::query_each`, on AsyncPgDb and AsyncMySqlDb): an async 1,000-row scan went from 5,028 allocations to 3,019.

### Phase 6d — what mimir-server's schema needs

- [x] Composite primary keys: two or more `#[storm(primary_key)]` fields make a `PRIMARY KEY (a, b)` table constraint on every engine, read back and diffed. CRUD by key (`update`, `delete`, `find`) refuses a composite key with `Unsupported` rather than use one of its columns; insert, upsert and queries work as usual.
- [x] Index options on `index(...)`: a column followed by ` DESC`, `predicate = "..."` for a partial index, `using = "brin"` (or `gin`, `hash`, ...) for the method. Descending columns are read back on PostgreSQL, MySQL and SQLite; the method on PostgreSQL only, and the other engines build their default; a plain partial index on MySQL, which has none, is built whole.
- [x] Generated columns: `#[storm(generated = "expr")]` makes `GENERATED ALWAYS AS (expr) STORED`. Inserts, `insert_many`, `copy_from`, updates and upserts leave it out; reads return what the database computed. A changed expression drops and adds the column again (with the indexes over it), which loses nothing; a column turned generated or plain is destructive. SQLite rebuilds leave it out of the copy.
- [x] `stormbreaker::TsVector`, a `tsvector` on PostgreSQL (text elsewhere), for storm's `TSVector` search columns.

## What is not ported, and why

- **storm's own wire-protocol decoders** (`runtime/mydec`, `msdec`, the binary PostgreSQL decoders). dbio, caduceus's Rust port, already decodes the binary protocols.
- **Go-specific tooling**: `tool/discover` (source analysis of a Go module), `cmd/genbench`, the `archcheck` rules about Go files per folder. Rust's module system and `cargo clippy` take their place.
