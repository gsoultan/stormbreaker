# Changelog

All three crates (`stormbreaker`, `stormbreaker-macros`, `stormbreaker-cli`)
share one version and are released together.

## Unreleased

- On dbio 0.2.0 (all six drivers), with kinetio still on the 0.3 line.
- TaloraDB as a back end (feature `talora`, `stormbreaker::talora::TaloraDb`):
  an embedded store for rows written once and read by time, such as an
  audit log. Inserts, filters on fields, time ranges, newest-first reads
  with ties in order, counts, and deletes by age; updates are refused.
  TaloraDB is a git dependency until it is on crates.io, so a release
  with this feature waits for that.

## 0.1.0 — first release on crates.io

The whole port plan in [docs/PORT-PLAN.md](docs/PORT-PLAN.md):

- `#[derive(Model)]` with typed column handles, typed queries and statement
  shapes built once per process.
- PostgreSQL and MySQL/MariaDB on dbio 0.1.1, SQLite on rusqlite, each with
  guarded migrations (`migrate::plan`, `migrate::auto`) that refuse a plan
  which can lose data unless it is allowed.
- Writes, upsert, bulk insert, `copy_from`, soft delete, row locking, hooks,
  dirty tracking, relations, joins, projections, grouping, unions, full-text
  search and raw SQL with `sql!` (optionally checked at build time).
- Composite primary keys, index options, stored generated columns and
  `TsVector`.
- An async API on the kinetio runtime that streams rows into models.
- A query cache with Redis as its store, MongoDB and Cassandra/ScyllaDB as
  back ends, and sharding with the shard key in the type.
- The `stormbreaker` command (`stormbreaker-cli`): `import` writes model
  source from a live database.
