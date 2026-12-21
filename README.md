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

**Phases 1 and 2 of the port.** PostgreSQL and SQLite at run time, with
guarded migrations; MySQL SQL and DDL rendering. Upsert, bulk insert, soft
delete, row locking, foreign keys, statement and lifecycle hooks, and uuid,
time, json and decimal columns. See [docs/PORT-PLAN.md](docs/PORT-PLAN.md)
for what is ported, what is next, and how storm's design maps to Rust.

## Example

```toml
[dependencies]
stormbreaker = { git = "https://github.com/gsoultan/stormbreaker", features = ["sqlite"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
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

#[tokio::main]
async fn main() -> stormbreaker::Result<()> {
    let db = SqliteDb::connect("sqlite://app.db?mode=rwc").await?;
    migrate::auto(&db, &[User::TABLE], AutoOptions::default()).await?;

    let mut u = User { id: 0, email: "ada@example.com".into(), name: None, age: 36 };
    u.insert(&db).await?; // u.id is now set

    let adults = User::query()
        .filter(User::AGE.ge(18).and(User::NAME.eq(None)))
        .order_by(User::ID.desc())
        .limit(20)
        .all(&db)
        .await?;

    let tx = db.begin().await?;
    User::query().filter(User::ID.is_in(adults.iter().map(|u| u.id))).delete(&tx).await?;
    tx.commit().await?;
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
    async fn before_create<E: Executor + ?Sized>(&mut self, _db: &E) -> stormbreaker::Result<()> {
        self.slug = self.slug.to_lowercase();
        Ok(())
    }
}

// Insert, or update the title of the live post with this slug.
post.upsert(&db, OnConflict::columns([Post::SLUG.any()]).update_all()).await?;

// A queue worker's claim.
let tx = db.begin().await?;
let jobs = Job::query().filter(Job::STATE.eq("ready")).limit(10).for_update().skip_locked().all(&tx).await?;
```

Wrap any database in `hooks::Hooked` to see (or refuse) every statement it
sends, for logging, tracing and metrics.

### Migrations

```rust
// Review first: the steps and their SQL, nothing applied.
let plan = migrate::plan(&db, &[User::TABLE], &AutoOptions::default()).await?;
println!("{}", plan.sql()); // destructive steps are marked with a comment

// Apply. A destructive step makes this return Error::Destructive, and
// nothing at all is applied.
migrate::auto(&db, &[User::TABLE], AutoOptions::default()).await?;

// Allow one kind of destructive step after review, refuse the rest.
use stormbreaker::migrate::Object;
migrate::auto(&db, &[User::TABLE], AutoOptions::default().accept(|c| c.object == Object::Index)).await?;
```

On SQLite, a change it has no `ALTER` for becomes one table rebuild, copying
the rows (renamed columns from their old names) inside the same transaction,
with foreign keys checked before the commit.

## Features

| Feature | Default | Enables |
|---|---|---|
| `sqlite` | yes | `driver::sqlite::SqliteDb` (bundled SQLite, no system library) |
| `postgres` | no | `driver::postgres::PgDb` |

## Development

```sh
cargo test --all-features                       # unit, SQL and SQLite tests
STORMBREAKER_PG_URL=postgres://user:pass@localhost/db \
  cargo test --all-features --test postgres    # resets that database's current schema
```

## License

MIT — see [LICENSE](LICENSE).
