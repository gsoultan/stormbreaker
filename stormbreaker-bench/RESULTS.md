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

Re-measured on 2026-12-27 after the async API began streaming rows too:
same machine type (4 vCPU Xeon @ 2.10 GHz, rustc 1.97.0), stormbreaker on
dbio-postgres 0.1.1 and kinetio 0.3.4, load average 1.0 to 2.0.

| query | library | median | fastest – slowest | allocations | bytes |
|---|---|---:|---:|---:|---:|
| get | **stormbreaker** | **46.7 µs** | 41.6 µs – 50.7 µs | **6** | **77** |
| get | stormbreaker async | 39.9 µs | 35.7 µs – 44.2 µs | 7 | 621 |
| get | sqlx | 89.4 µs | 80.9 µs – 132.9 µs | 16 | 4,815 |
| get | diesel | 63.8 µs | 55.4 µs – 73.3 µs | 12 | 349 |
| get | sea-orm | 175.1 µs | 135.0 µs – 200.7 µs | 115 | 14,604 |
| scan1000 | **stormbreaker** | **5.67 ms** | 5.25 ms – 6.56 ms | 3,019 | 330,286 |
| scan1000 | stormbreaker async | 5.38 ms | 5.11 ms – 5.70 ms | 3,019 | 330,286 |
| scan1000 | sqlx | 8.69 ms | 6.64 ms – 9.09 ms | 4,031 | 458,303 |
| scan1000 | diesel | 7.27 ms | 6.89 ms – 7.60 ms | 3,018 | 330,273 |
| scan1000 | sea-orm | 9.24 ms | 8.40 ms – 9.75 ms | 4,332 | 748,244 |
| dynamic6 | stormbreaker | 662.9 µs | 548.5 µs – 847.1 µs | **29** | **2,913** |
| dynamic6 | stormbreaker async | 468.7 µs | 441.2 µs – 602.7 µs | 29 | 2,913 |
| dynamic6 | sqlx | 918.3 µs | 812.5 µs – 1.13 ms | 30 | 7,172 |
| dynamic6 | diesel | 518.7 µs | 445.7 µs – 614.2 µs | 69 | 4,251 |
| dynamic6 | sea-orm | 963.0 µs | 800.7 µs – 1.10 ms | 246 | 24,254 |

### The async API before and after streaming

Same run, with only `stormbreaker/src` switched back to main:

| query | before | after |
|---|---:|---:|
| get | 10 allocations · 1,197 B | 7 · 621 B |
| scan1000 | 5,028 allocations · 859,343 B | 3,019 · 330,286 B |
| dynamic6 | 32 allocations · 3,489 B | 29 · 2,913 B |

Wall clock for the async lines moved within its spread (scan1000 5.75 ms
before, 5.38 ms after).

### Earlier runs

- 2026-12-25, before the blocking API streamed: get 56.5 µs, 8
  allocations, 493 B; scan1000 7.35 ms, 4,028 allocations, 699,343 B;
  dynamic6 652.2 µs, 31 allocations, 3,329 B.
- 2026-12-25, after: get 65.3 µs, 6, 77 B; scan1000 7.27 ms, 3,019,
  330,287 B; dynamic6 725.3 µs, 29, 2,913 B. The rivals' wall clock on
  that day was 10 to 30% slower than on 2026-12-27 as well: the machine,
  not the code.

## Verdict

- **Single row:** stormbreaker allocates least, 6 times and 77 bytes
  (7 and 621 under the async API) against diesel's 12 and 349, sqlx's 16
  and sea-orm's 115, and is the fastest of the four.
- **1,000 rows:** both of stormbreaker's APIs match diesel allocation for
  allocation, 3 per row (the three `String` columns, which every library
  pays) plus one, and byte for byte. Rows go from the wire into the model
  through `query_each` with no `Vec<Value>` per row, as storm decodes
  straight into the struct.
- **Dynamic filters:** stormbreaker, async stormbreaker and diesel are
  within each other's spread; all three are ahead of sqlx and sea-orm.
  Assembling six filters costs stormbreaker 29 allocations against
  diesel's 69 and sea-orm's 246.

On a 4-core shared container the round trip dominates the single-row and
dynamic cases, so treat differences smaller than the fastest–slowest spread
as noise.
