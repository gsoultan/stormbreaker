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

Re-measured after rows began streaming straight into the model
(`Executor::query_each`), same machine, load average 1.8 to 2.1:

| query | library | median | fastest – slowest | allocations | bytes |
|---|---|---:|---:|---:|---:|
| get | **stormbreaker** | **65.3 µs** | 58.2 µs – 72.7 µs | **6** | **77** |
| get | sqlx | 191.6 µs | 149.5 µs – 241.2 µs | 16 | 4,821 |
| get | diesel | 93.0 µs | 80.1 µs – 100.0 µs | 12 | 349 |
| get | sea-orm | 219.5 µs | 158.8 µs – 262.6 µs | 115 | 14,599 |
| scan1000 | **stormbreaker** | **7.27 ms** | 6.46 ms – 8.62 ms | 3,019 | 330,287 |
| scan1000 | sqlx | 9.20 ms | 8.48 ms – 9.82 ms | 4,031 | 458,074 |
| scan1000 | diesel | 7.79 ms | 7.16 ms – 9.25 ms | 3,018 | 330,273 |
| scan1000 | sea-orm | 9.40 ms | 8.73 ms – 9.99 ms | 4,329 | 734,098 |
| dynamic6 | **stormbreaker** | **725.3 µs** | 580.0 µs – 773.5 µs | **29** | **2,913** |
| dynamic6 | sqlx | 1.13 ms | 964.7 µs – 1.23 ms | 30 | 7,167 |
| dynamic6 | diesel | 799.1 µs | 674.8 µs – 1.04 ms | 69 | 4,251 |
| dynamic6 | sea-orm | 1.12 ms | 1.00 ms – 1.20 ms | 246 | 24,248 |

Before streaming, on 2026-12-25, stormbreaker's lines were: get 56.5 µs, 8
allocations, 493 B; scan1000 7.35 ms, 4,028 allocations, 699,343 B;
dynamic6 652.2 µs, 31 allocations, 3,329 B. The wall-clock difference
between the two runs is within their spread; the allocation difference is
not noise.

## Verdict

- **Single row:** stormbreaker is the fastest and allocates least: 6
  allocations and 77 bytes against diesel's 12 and 349, sqlx's 16 and
  sea-orm's 115. Its statement text and shape are cached after the first
  call, as storm's are.
- **1,000 rows:** stormbreaker now matches diesel allocation for allocation,
  3 per row (the three `String` columns, which every library pays) plus one,
  and byte for byte, and ties it on time. Rows go from the wire into the
  model through `Executor::query_each` with no `Vec<Value>` per row, as
  storm decodes straight into the struct.
- **Dynamic filters:** stormbreaker and diesel are within each other's spread;
  both are clearly ahead of sqlx and sea-orm. Assembling six filters costs
  stormbreaker 29 allocations against diesel's 69 and sea-orm's 246.

On a 4-core shared container the round trip dominates the single-row and
dynamic cases, so treat differences smaller than the fastest–slowest spread
as noise.
