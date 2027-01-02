# stormbreaker

A compile-time ORM for Rust — a port of [storm](https://github.com/gsoultan/storm).

> Every statement shape is built once, every value is bound, every column is
> typed, and no migration can lose data unless you said it may.

- **Model-first.** One struct per table, `#[derive(Model)]`. The table
  definition and typed column handles are generated at compile time; nothing
  is reflected at run time.
- **Typed queries.** `User::query().filter(User::EMAIL.eq("a@b.c"))` — a
  column that does not exist, or a value of the wrong type, does not compile.
- **Statement shapes are cached.** The SQL for a query's structure is built
  once per process; values are always bound, never spliced.
- **The dialect is a type.** PostgreSQL, SQLite and MySQL are zero-sized types
  fixed by the executor, so there is no dialect branch at run time.
- **Guarded migrations.** `migrate::plan` diffs your models against a live
  database. `migrate::auto` applies the plan in one transaction, behind an
  advisory lock, and refuses the **whole** plan if any step can lose data — a
  dropped column, a narrowed type, a column made NOT NULL — unless you allow it.

## Status

**Every phase of the port plan, released as 0.2.0.** PostgreSQL and
MySQL/MariaDB (both on [dbio](https://github.com/gsoultan/dbio)) and SQLite
(on rusqlite) at run time, with guarded migrations on all three; MongoDB,
Cassandra, ScyllaDB and (unreleased) embedded TaloraDB as back ends, Redis as the query cache's store, and
sharding. Upsert, bulk insert, soft delete, row locking, foreign keys,
CHECK constraints and defaults, full-text search, dirty tracking, aggregates,
relations (including many-to-many), two-table joins, projections, grouping
with `HAVING`, unions, raw SQL with `sql!` (optionally checked against a
dev database at build time), bulk load
with `copy_from`, statement and lifecycle hooks, and uuid, time, json, decimal
and array columns. The API is blocking, as storm's is, with an async one
beside it on dbio's kinetio runtime. See [docs/PORT-PLAN.md](docs/PORT-PLAN.md)
for what is ported, what is next, and how storm's design maps to Rust.

## Example

```toml
[dependencies]
stormbreaker = { version = "0.2", features = ["sqlite"] }
```

```rust
use stormbreaker::driver::sqlite::SqliteDb;
use stormbreaker::migrate::{self, AutoOptions};
use stormbreaker::prelude::*;

#[derive(Model, Debug)]
#[storm(table = "users")]
struct User {
    #[storm(primary_key, auto_increment)]
    id: i64,
    #[storm(unique, max_len = 255)]
    email: String,
    #[storm(renamed_from = "nick")] // renamed, not dropped and re-added
    name: Option<String>,
    #[storm(index)]
    age: i32,
}

fn main() -> stormbreaker::Result<()> {
    let db = SqliteDb::connect("sqlite://app.db?mode=rwc")?;
    migrate::auto(&db, &[User::TABLE], AutoOptions::default())?;

    let mut u = User { id: 0, email: "ada@example.com".into(), name: None, age: 36 };
    u.insert(&db)?; // u.id is now set

    let adults = User::query()
        .filter(User::AGE.ge(18).and(User::NAME.eq(None)))
        .order_by(User::ID.desc())
        .limit(20)
        .all(&db)?;

    let tx = db.begin()?;
    User::query().filter(User::ID.is_in(adults.iter().map(|u| u.id))).delete(&tx)?;
    tx.commit()?;
    Ok(())
}
```

### Writes, soft delete and hooks

```rust
use stormbreaker::{Hooks, OnConflict};

#[derive(Model)]
#[storm(table = "posts", hooks)]
struct Post {
    #[storm(primary_key, auto_increment)]
    id: i64,
    #[storm(references = "users(id)", on_delete = "cascade", index)]
    user_id: i64,
    #[storm(unique)]
    slug: String,
    #[storm(soft_delete)] // delete() marks; reads leave deleted rows out
    deleted_at: Option<chrono::DateTime<chrono::Utc>>,
}

impl Hooks for Post {
    fn before_create<E: Executor + ?Sized>(&mut self, _db: &E) -> stormbreaker::Result<()> {
        self.slug = self.slug.to_lowercase();
        Ok(())
    }
}

// Insert, or update the title of the live post with this slug.
post.upsert(&db, OnConflict::columns([Post::SLUG.any()]).update_all())?;

// A queue worker's claim.
let tx = db.begin()?;
let jobs = Job::query().filter(Job::STATE.eq("ready")).limit(10).for_update().skip_locked().all(&tx)?;
```

Wrap any database in `hooks::Hooked` to see (or refuse) every statement it
sends, for logging, tracing and metrics.

### Search, aggregates, relations and dirty tracking

```rust
#[derive(Model, Debug, Clone)]
#[storm(table = "teams", check(name = "teams_size_check", expr = "size >= 0"))]
struct Team {
    #[storm(primary_key, auto_increment)]
    id: i64,
    name: String,
    #[storm(default = "0")]
    size: i32,
}

#[derive(Model, Debug, Clone)]
#[storm(table = "players")]
struct Player {
    #[storm(primary_key, auto_increment)]
    id: i64,
    #[storm(references = "teams(id)", on_delete = "cascade")]
    team_id: i64,
    score: i32,
    #[storm(fulltext)] // GIN on PostgreSQL, FULLTEXT on MySQL, FTS5 on SQLite
    bio: String,
}

let hits = Player::query().filter(Player::BIO.matches("rust compiler")).all(&db)?;
let total: Option<i32> = Player::query().sum(&db, Player::SCORE)?;
let per_team: Vec<(i64, i64)> = Player::query().count_by(&db, Player::TEAM_ID)?;

// Two queries, however many teams.
let teams: Vec<(Team, Vec<Player>)> = Team::query().with_many(Player::TEAM_ID).all(&db)?;

// Only the changed columns are written.
let mut p = Tracked::new(Player::get(&db, 1)?);
p.score += 10;
p.save(&db)?; // UPDATE "players" SET "score" = ? WHERE "id" = ?
```

### Joins, projections, raw SQL and bulk load

```rust
// A join pairs rows; a left join keeps the rows with no match.
let rows: Vec<(Player, Team)> = Player::query()
    .filter(Player::SCORE.gt(10))
    .join((Player::TEAM_ID, Team::ID))
    .filter_other(Team::NAME.eq("Owls"))
    .all(&db)?;
let all: Vec<(Player, Option<Team>)> = Player::query().left_join((Player::TEAM_ID, Team::ID)).all(&db)?;

// Only some columns, typed.
let names: Vec<String> = Player::query().pluck(&db, Player::NAME)?;
let pairs: Vec<(String, i32)> = Player::query().project(&db, (Player::NAME, Player::SCORE))?;

// Raw SQL: values are always bound, and the placeholder count is checked
// when it compiles.
let busy: Vec<(String, i64)> = sql!(
    "SELECT t.name, COUNT(p.id) FROM teams t JOIN players p ON p.team_id = t.id \
     GROUP BY t.name HAVING COUNT(p.id) > {}",
    10i64
)
.query_as(&db)?;

// Bulk load: binary COPY on PostgreSQL, batched INSERTs elsewhere.
Player::copy_from(&players, &db)?;
```

### Grouping, unions and many-to-many

```rust
use stormbreaker::Aggregate;

// Teams with at least 5 players scoring over 100 in total.
let strong: Vec<(i64, Option<i64>)> = Player::query()
    .group_by(Player::TEAM_ID)
    .having(Aggregate::count().ge(5))
    .having(Aggregate::sum(Player::SCORE).gt(100))
    .sum(&db, Player::SCORE)?;

// Each side keeps its own filter, order and limit.
let picks: Vec<Player> = Player::query()
    .filter(Player::SCORE.gt(90))
    .union(Player::query().order_by(Player::NAME.asc()).limit(3))
    .all(&db)?;

// Through a join table: three queries, however many rows.
let posts: Vec<(Post, Vec<Tag>)> = Post::query()
    .with_many_through(PostTag::POST_ID, PostTag::TAG_ID, Tag::ID)
    .all(&db)?;
```

To check every `sql!` statement while it compiles, enable `check-sqlite` or
`check-postgres` and point `STORMBREAKER_CHECK_URL` at a migrated dev
database (`sqlite:dev.db` or `postgres://...`). Statements are prepared,
never run.

### Array columns

```rust
#[derive(Model)]
#[storm(table = "posts")]
struct Post {
    #[storm(primary_key, auto_increment)]
    id: i64,
    tags: Vec<String>,         // text[] on PostgreSQL, JSON on MySQL and SQLite
    scores: Option<Vec<i32>>,
}

let tagged = Post::query().filter(Post::TAGS.contains("rust")).all(&db)?;
```

`Vec<T>` of `bool`, `i16`, `i32`, `i64`, `f32`, `f64`, `String` or `Uuid`.

### Async

With the `kinetio` feature, `AsyncPgDb` and `AsyncMySqlDb` run the same
queries and CRUD awaited, on dbio's thread-per-core kinetio runtime. Each
call is its blocking namesake with `_async`, built by the same code into
the same statements:

```rust
use stormbreaker::aio::{AsyncCrud, AsyncDatabase, AsyncTransaction};
use stormbreaker::driver::postgres::AsyncPgDb;

kinetio::block_on(async {
    let db = AsyncPgDb::connect("postgres://app:secret@localhost/app").await?;
    let tx = db.begin().await?;
    let mut u = User { id: 0, email: "a@example.com".into(), name: None };
    u.insert_async(&tx).await?;
    let n = User::query().filter(User::EMAIL.like("%@example.com")).count_async(&tx).await?;
    tx.commit().await
})?;
```

A connection belongs to the core that opened it, so give each core its own
pool. Migrations, joins, grouping, unions, eager loading and `copy_from`
stay blocking. Lifecycle hooks run under the async API with an executor
that refuses statements: a hook that only changes the row works as before,
and one that queries fails the call.

### Query cache

`qcache::Cache` wraps an executor and answers marked reads from Redis (or
any `Store`), as storm's `qcache` does. Only reads through a `Read` view are
cached, keyed by scope, SQL and arguments; writes name the tags they
invalidate:

```rust
use stormbreaker::qcache::{Cache, Options, RedisStore};

let db = Cache::new(pool, RedisStore::connect("redis://localhost:6379/0")?, Options::default());
let read = db.read(Duration::from_secs(60)).tags(["products"]).scope(tenant_id);
let list = Product::query().filter(Product::ACTIVE.eq(true)).all(&read)?;
p.insert(&db)?;
db.invalidate(["products"])?; // after the commit
```

A store that fails costs a cache miss, never an error.

### MongoDB

`mongo::MongoDb` runs the same models and typed queries against MongoDB
through dbio-mongo. There is no SQL: queries are lowered to filter
documents, with SQL's NULL answers kept (`ne` leaves NULLs out, as SQL's
`<>` does).

```rust
use stormbreaker::mongo::MongoDb;

let db = MongoDb::connect("mongodb://localhost:27017/shop")?;
db.migrate(&[User::TABLE])?; // a $jsonSchema validator and the indexes
db.insert(&mut user)?;
let adults: Vec<User> = db.all(&User::query().filter(User::AGE.ge(18)))?;
db.transaction(|tx| tx.update(&User::query().filter(User::ID.eq(id)), vec![User::NAME.set(name)]))?;
```

The primary key is `_id` and must come from the model (a `Uuid`, say):
MongoDB has no sequence. Unique indexes on soft-delete tables cover live
documents only. Timestamps are kept to the millisecond. CHECK constraints,
full-text search, `not`, joins, grouping and eager loading are refused or
not lowered yet. Transactions need a replica set.

### Sharding

Mark the column that decides which database a row lives in, and the
model's queries stop compiling against a plain pool:

```rust
#[derive(Model)]
struct Order {
    #[storm(primary_key)]
    id: Uuid,
    #[storm(shard_key)]
    tenant_id: Uuid,
    total: i64,
}

let shards = Set::new(Jump(4), vec![db0, db1, db2, db3])?;
let db = shards.for_key(&Key::from(tenant_id))?; // or shards.for_row(&order)?
let open = Order::query().filter(Order::TOTAL.gt(0)).all(&db)?;
// Order::query().all(&db0) does not compile: a pool is not a shard.
shards.transaction(&Key::from(tenant_id), |tx| order.insert(tx))?; // one shard
```

`Jump` (consistent hash), `Modulo` and `Table` (an explicit tenant lookup)
place keys exactly as storm does, so a tenant lands on the same shard from
Go and Rust. There is no fan-out and no cross-shard transaction:
`Set::each` hands you each shard, and combining is yours.

### The `stormbreaker` command

`import` reads a database and writes `#[derive(Model)]` source, reporting
anything a model cannot state:

```text
cargo install stormbreaker-cli
stormbreaker import --url postgres://app@localhost/shop --out src/models.rs
```

`ddl`, `diff`, `verify` and `migrate` need your models, so, as with storm's
generated command, they run from a binary in your project:

```rust
// src/bin/stormbreaker.rs
fn main() -> std::process::ExitCode {
    stormbreaker::cli::main(&[User::TABLE, Order::TABLE])
}
```

```text
cargo run --bin stormbreaker -- ddl --dialect mysql
cargo run --bin stormbreaker -- diff --url $DATABASE_URL --out migrations --name add_status
cargo run --bin stormbreaker -- verify --url $DATABASE_URL   # exit 1 on drift, for CI
```

### Benchmarks

`stormbreaker-bench` runs storm's benchmark fixture and queries against
sqlx, diesel and sea-orm on PostgreSQL; see
[its results](stormbreaker-bench/RESULTS.md). In short, on one 4-core
machine: a row by key in 47 µs with 6 allocations (diesel 64 µs and 12,
sqlx 89 µs and 16, sea-orm 175 µs and 115); 1,000 rows with the same
allocations as diesel, from the blocking and the async API alike; six
dynamic filters level with diesel and ahead of sqlx and sea-orm.

### Cassandra and ScyllaDB

`cql::CqlDb` runs the same models and typed queries against Cassandra 3+
and ScyllaDB through dbio-cassandra, as storm's `cqldrv` does: CQL answers
what it can (a read by key, equality filtered at the server), and the rest
of the filter, the order, the paging and the counts are applied in the
driver with SQL's semantics.

```rust
use stormbreaker::cql::CqlDb;

let db = CqlDb::connect("cassandra://localhost:9042/shop")?; // the keyspace must exist
db.migrate(&[User::TABLE])?;
db.insert(&mut user)?; // IF NOT EXISTS: a duplicate key is an error
let n = db.update(&User::query().filter(User::AGE.lt(18)), vec![User::MINOR.set(true)])?;
```

Inserts are `IF NOT EXISTS`; updates and deletes read their rows, then
write each with a lightweight transaction conditioned on what was read.
NOT NULL, `max_len` and unique keys come from the model and are checked by
the driver (a unique lookup and its write are not locked together). Each row
is atomic; there are no transactions. The key must come from the model.
Timestamps are kept to the millisecond.

### Migrations

```rust
// Review first: the steps and their SQL, nothing applied.
let plan = migrate::plan(&db, &[User::TABLE], &AutoOptions::default())?;
println!("{}", plan.sql()); // destructive steps are marked with a comment

// Apply. A destructive step makes this return Error::Destructive, and
// nothing at all is applied.
migrate::auto(&db, &[User::TABLE], AutoOptions::default())?;

// Allow one kind of destructive step after review, refuse the rest.
use stormbreaker::migrate::Object;
migrate::auto(&db, &[User::TABLE], AutoOptions::default().accept(|c| c.object == Object::Index))?;
```

On SQLite, a change it has no `ALTER` for becomes one table rebuild, copying
the rows (renamed columns from their old names) inside the same transaction,
with foreign keys checked before the commit.

### Composite keys, index options and generated columns

```rust
#[derive(Model)]
#[storm(
    table = "memberships",
    // Columns in descending order, a partial index, and an index method
    // (PostgreSQL; other engines build their default).
    index(name = "ix_memberships_recent", columns("team_id", "joined DESC")),
    index(name = "ix_memberships_admins", columns("user_id"), predicate = "role > 1"),
    index(name = "ix_memberships_joined", columns("joined"), using = "brin")
)]
struct Membership {
    #[storm(primary_key)] // two keys make PRIMARY KEY (team_id, user_id)
    team_id: String,
    #[storm(primary_key)]
    user_id: String,
    role: i32,
    joined: i64,
}

#[derive(Model)]
#[storm(table = "passages", index(name = "ix_passages_search", columns("search"), using = "gin"))]
struct Passage {
    #[storm(primary_key, auto_increment)]
    id: i64,
    text: String,
    // Computed and stored by the database; inserts and updates leave it out.
    #[storm(generated = "to_tsvector('english'::regconfig, text)")]
    search: stormbreaker::TsVector,
}
```

A model with a composite key is inserted, upserted and queried as usual;
`update`, `delete` and the other calls by key need a one-column key, so its
rows are changed through a query. As with checks, write a predicate or a
generated expression the way the database prints it back. Changing a
generated expression makes the column again (nothing is lost); turning a
plain column into a generated one, or back, is destructive.

## Features

| Feature | Default | Enables |
|---|---|---|
| `sqlite` | yes | `driver::sqlite::SqliteDb` (bundled SQLite, no system library) |
| `postgres` | no | `driver::postgres::PgDb` |
| `mysql` | no | `driver::mysql::MySqlDb` (MySQL 8.0.23+ and MariaDB 10.5+) |
| `cassandra` | no | `cql::CqlDb`: Cassandra 3+ and ScyllaDB as a back end |
| `mongo` | no | `mongo::MongoDb`: MongoDB 4.2+ as a back end |
| `redis` | no | `qcache::RedisStore`: Redis or Valkey as the query cache's store |
| `kinetio` | no | The async drivers: `AsyncPgDb` with `postgres`, `AsyncMySqlDb` with `mysql` (Linux, macOS, Windows) |
| `check-sqlite` | no | `sql!` prepared against the SQLite file `STORMBREAKER_CHECK_URL` names, at compile time |
| `check-postgres` | no | `sql!` prepared against the PostgreSQL database `STORMBREAKER_CHECK_URL` names, at compile time |

## Development

```sh
cargo test --all-features                       # unit, SQL and SQLite tests
STORMBREAKER_PG_URL=postgres://user:pass@localhost/db \
  cargo test --all-features --test postgres    # resets that database's current schema
```

## License

MIT — see [LICENSE](LICENSE).
