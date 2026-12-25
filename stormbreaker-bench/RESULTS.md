# stormbreaker against sqlx, diesel and sea-orm

> Re-run with `STORMBREAKER_BENCH_URL=postgres://... cargo bench` in this
> folder. Do not quote these numbers from memory, and do not compare them with
> storm's `bench/RESULTS.md`: different machine, different database.

**Environment.** 2026-12-25 · 4 vCPU Intel Xeon @ 2.10 GHz, a shared cloud
container (load average 1.7 to 2.3 during the run) · rustc 1.97.0 ·
PostgreSQL 16.15 on the same host over TCP · stormbreaker on dbio-postgres,
sqlx 0.8.6, diesel 2.4.1, sea-orm 1.1.20 (on sqlx), tokio 1.55 · 50,000 users
across 100 orgs, about 14% of `age` NULL · median of 10 samples of 200 ms.

## What is measured

The fixture and the three queries are storm's (`bench/schema.sql`,
`BenchmarkGet_*`, `BenchmarkScan1000_*`, `BenchmarkDynamic6_*`):

- **get**: one row by primary key, cycling through all 50,000 ids.
- **scan1000**: `status = 'active' ORDER BY created_at DESC, id LIMIT 1000`.
- **dynamic6**: six filters assembled at run time (org, email, `LIKE`, age,
  status, created since), ordered, `LIMIT 50`, written the way each
  library's users write a search form: stormbreaker's builder, sqlx's
  `QueryBuilder`, diesel's `into_boxed()`, sea-orm's `filter`.

Before anything is timed, every library must read exactly the same rows for
each query; the run stops if one doesn't.

stormbreaker and diesel are called directly. sqlx and sea-orm are async, so
each call goes through `block_on` on a current-thread tokio runtime: what a
blocking caller pays for them. Allocations are every allocation in the
process during the timed samples, divided by the number of calls, so the
async libraries' background work is charged to them.

## Numbers

| query | library | median | fastest – slowest | allocations | bytes |
|---|---|---:|---:|---:|---:|
| get | **stormbreaker** | **56.5 µs** | 52.5 µs – 64.5 µs | **8** | 493 |
| get | sqlx | 169.9 µs | 121.7 µs – 193.6 µs | 16 | 4,819 |
| get | diesel | 83.0 µs | 71.5 µs – 88.2 µs | 12 | 349 |
| get | sea-orm | 221.3 µs | 175.2 µs – 258.3 µs | 115 | 14,601 |
| scan1000 | **stormbreaker** | **7.35 ms** | 6.98 ms – 7.93 ms | 4,028 | 699,343 |
| scan1000 | sqlx | 8.18 ms | 7.47 ms – 8.69 ms | 4,031 | 458,191 |
| scan1000 | diesel | 7.28 ms | 6.96 ms – 7.88 ms | 3,018 | 330,273 |
| scan1000 | sea-orm | 9.15 ms | 8.56 ms – 9.56 ms | 4,328 | 731,881 |
| dynamic6 | **stormbreaker** | **652.2 µs** | 563.0 µs – 724.5 µs | 31 | 3,329 |
| dynamic6 | sqlx | 1.06 ms | 985.7 µs – 1.22 ms | 30 | 7,177 |
| dynamic6 | diesel | 703.7 µs | 609.4 µs – 830.6 µs | 69 | 4,251 |
| dynamic6 | sea-orm | 1.16 ms | 1.07 ms – 1.32 ms | 246 | 24,238 |

## Verdict

- **Single row:** stormbreaker is the fastest and allocates least: 8
  allocations against diesel's 12, sqlx's 16 and sea-orm's 115. Its statement
  text and shape are cached after the first call, as storm's are.
- **Dynamic filters:** stormbreaker and diesel are within each other's spread;
  both are clearly ahead of sqlx and sea-orm. Assembling six filters costs
  stormbreaker 31 allocations against diesel's 69 and sea-orm's 246.
- **1,000 rows:** stormbreaker and diesel tie on time, but diesel allocates
  one less per row (3,018 against 4,028) and half the bytes. The three per row
  are the three `String` columns, which every library pays. stormbreaker's
  fourth is its driver interface: `Executor::query` returns each row as a
  `Vec<Value>` before the model takes the values out. storm decodes straight
  into the struct; matching that needs a row-streaming `Executor`, which is
  the next performance item rather than part of this phase.

On a 4-core shared container the round trip dominates the single-row and
dynamic cases, so treat differences smaller than the fastest–slowest spread
as noise.
