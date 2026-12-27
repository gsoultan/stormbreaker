//! stormbreaker against sqlx, diesel and sea-orm, measured the way storm's
//! `bench/` measures itself against pgx, sqlc, Bun, Ent and GORM: the same
//! 50,000-row table, the same three queries, every implementation checked
//! to return the same rows before anything is timed, and allocations
//! counted per query alongside the wall clock.
//!
//! ```text
//! STORMBREAKER_BENCH_URL=postgres://sb:sb@localhost/sb cargo bench
//! STORMBREAKER_BENCH_URL=... cargo bench -- scan1000      # one case
//! ```
//!
//! The table is `stormbreaker_bench_users`, created and filled on the first
//! run and reused after that. Nothing else in the database is touched (storm
//! learned that one the hard way, with a table called `users`).
//!
//! `BENCH_SAMPLES` (default 10) and `BENCH_SAMPLE_MS` (default 200) set how
//! many timed samples each line takes and how long each runs; the table shows
//! the median and the spread between the fastest and slowest sample.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use uuid::Uuid;

// ---------------------------------------------------------------------------
// Allocation counting: every allocation in the process, on any thread, so the
// async drivers' background work is charged to them as well.

struct Counting;

static ALLOCS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Relaxed);
        BYTES.fetch_add(l.size() as u64, Relaxed);
        System.alloc(l)
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Relaxed);
        BYTES.fetch_add(l.size() as u64, Relaxed);
        System.alloc_zeroed(l)
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
        ALLOCS.fetch_add(1, Relaxed);
        BYTES.fetch_add(new as u64, Relaxed);
        System.realloc(p, l, new)
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        System.dealloc(p, l)
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

// ---------------------------------------------------------------------------
// The fixture, as storm's bench/schema.sql and seed() build it.

const TABLE: &str = "stormbreaker_bench_users";
const USERS: usize = 50_000;
const ORGS: usize = 100;

fn org_id(i: usize) -> Uuid {
    let mut b = [0u8; 16];
    b[0] = i as u8;
    b[1] = (i >> 8) as u8;
    b[15] = 0xAA;
    Uuid::from_bytes(b)
}

fn user_id(i: usize) -> Uuid {
    let mut b = [0u8; 16];
    b[..4].copy_from_slice(&(i as u32).to_le_bytes());
    b[15] = 0xBB;
    Uuid::from_bytes(b)
}

/// Fixed rather than taken from the clock, so a reused table still matches.
fn base_time() -> DateTime<Utc> {
    DateTime::from_timestamp(1_767_225_600, 0).unwrap() // 2026-01-01
}

fn since() -> DateTime<Utc> {
    base_time() - chrono::Duration::days(35)
}

async fn seed(pool: &sqlx::PgPool) {
    let have: Option<i64> = sqlx::query_scalar(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = $1",
    )
    .bind(TABLE)
    .fetch_one(pool)
    .await
    .ok();
    if have == Some(1) {
        let rows: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM {TABLE}"))
            .fetch_one(pool)
            .await
            .unwrap();
        if rows == USERS as i64 {
            return;
        }
    }
    eprintln!("seeding {TABLE} with {USERS} rows");
    for stmt in [
        format!("DROP TABLE IF EXISTS {TABLE}"),
        format!(
            "CREATE TABLE {TABLE} (
                id uuid PRIMARY KEY, org_id uuid NOT NULL, email text NOT NULL, name text NOT NULL,
                age int4, status text NOT NULL, created_at timestamptz NOT NULL, updated_at timestamptz NOT NULL)"
        ),
        format!("CREATE INDEX {TABLE}_org_created ON {TABLE} (org_id, created_at DESC)"),
        format!("CREATE INDEX {TABLE}_status ON {TABLE} (status)"),
    ] {
        sqlx::query(&stmt).execute(pool).await.unwrap();
    }
    let statuses = ["active", "pending", "suspended"];
    for chunk in (0..USERS).collect::<Vec<_>>().chunks(5_000) {
        let (mut id, mut org, mut email, mut name, mut age, mut status, mut at) =
            (vec![], vec![], vec![], vec![], vec![], vec![], vec![]);
        for &i in chunk {
            id.push(user_id(i));
            org.push(org_id(i % ORGS));
            email.push(format!("user{i:06}@corp.com"));
            name.push(format!("User {i:06}"));
            // About 14% NULL, so the nullable path is exercised.
            age.push((i % 7 != 0).then_some(18 + (i % 60) as i32));
            status.push(statuses[i % 3].to_string());
            at.push(base_time() - chrono::Duration::minutes((USERS - i) as i64));
        }
        sqlx::query(&format!(
            "INSERT INTO {TABLE} SELECT * FROM UNNEST($1::uuid[], $2::uuid[], $3::text[], $4::text[], $5::int4[], $6::text[], $7::timestamptz[], $7::timestamptz[])"
        ))
        .bind(id)
        .bind(org)
        .bind(email)
        .bind(name)
        .bind(age)
        .bind(status)
        .bind(at)
        .execute(pool)
        .await
        .unwrap();
    }
    sqlx::query(&format!("ANALYZE {TABLE}")).execute(pool).await.unwrap();
}

// ---------------------------------------------------------------------------
// The same row, declared the way each library wants it.

mod sb {
    use stormbreaker::prelude::*;

    #[derive(Model, Debug, Clone)]
    #[storm(table = "stormbreaker_bench_users")]
    pub struct User {
        #[storm(primary_key)]
        pub id: uuid::Uuid,
        pub org_id: uuid::Uuid,
        pub email: String,
        pub name: String,
        pub age: Option<i32>,
        pub status: String,
        pub created_at: chrono::DateTime<chrono::Utc>,
        pub updated_at: chrono::DateTime<chrono::Utc>,
    }
}

#[derive(sqlx::FromRow, Debug)]
#[allow(dead_code)]
struct SqlxUser {
    id: Uuid,
    org_id: Uuid,
    email: String,
    name: String,
    age: Option<i32>,
    status: String,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

mod ds {
    diesel::table! {
        stormbreaker_bench_users (id) {
            id -> Uuid,
            org_id -> Uuid,
            email -> Text,
            name -> Text,
            age -> Nullable<Int4>,
            status -> Text,
            created_at -> Timestamptz,
            updated_at -> Timestamptz,
        }
    }

    #[derive(diesel::Queryable, diesel::Selectable, Debug)]
    #[diesel(table_name = stormbreaker_bench_users, check_for_backend(diesel::pg::Pg))]
    #[allow(dead_code)]
    pub struct User {
        pub id: uuid::Uuid,
        pub org_id: uuid::Uuid,
        pub email: String,
        pub name: String,
        pub age: Option<i32>,
        pub status: String,
        pub created_at: chrono::DateTime<chrono::Utc>,
        pub updated_at: chrono::DateTime<chrono::Utc>,
    }
}

mod so {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "stormbreaker_bench_users")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: Uuid,
        pub org_id: Uuid,
        pub email: String,
        pub name: String,
        pub age: Option<i32>,
        pub status: String,
        pub created_at: DateTimeUtc,
        pub updated_at: DateTimeUtc,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

// ---------------------------------------------------------------------------
// The contenders. Each case returns the ids it read, which is what the
// correctness pass compares; the timed loop ignores them.

struct Ctx {
    rt: tokio::runtime::Runtime,
    sb: stormbreaker::driver::postgres::PgDb,
    sqlx: sqlx::PgPool,
    diesel: std::cell::RefCell<diesel::PgConnection>,
    sea: sea_orm::DatabaseConnection,
}

macro_rules! cols {
    () => {
        "SELECT id, org_id, email, name, age, status, created_at, updated_at FROM stormbreaker_bench_users"
    };
}

mod get {
    use super::*;

    pub fn stormbreaker(c: &Ctx, id: Uuid) -> Vec<Uuid> {
        use stormbreaker::prelude::*;
        vec![sb::User::get(&c.sb, id).unwrap().id]
    }

    pub fn sqlx(c: &Ctx, id: Uuid) -> Vec<Uuid> {
        let q = sqlx::query_as::<_, SqlxUser>(concat!(cols!(), " WHERE id = $1")).bind(id);
        vec![c.rt.block_on(q.fetch_one(&c.sqlx)).unwrap().id]
    }

    pub fn diesel(c: &Ctx, key: Uuid) -> Vec<Uuid> {
        use diesel::prelude::*;
        use ds::stormbreaker_bench_users::dsl::*;
        let u: ds::User = stormbreaker_bench_users
            .find(key)
            .select(ds::User::as_select())
            .first(&mut *c.diesel.borrow_mut())
            .unwrap();
        vec![u.id]
    }

    pub fn sea_orm(c: &Ctx, id: Uuid) -> Vec<Uuid> {
        use sea_orm::EntityTrait;
        vec![
            c.rt.block_on(so::Entity::find_by_id(id).one(&c.sea))
                .unwrap()
                .unwrap()
                .id,
        ]
    }
}

mod scan {
    use super::*;

    pub fn stormbreaker(c: &Ctx) -> Vec<Uuid> {
        use sb::User;
        use stormbreaker::prelude::*;
        let rows = User::query()
            .filter(User::STATUS.eq("active"))
            .order_by(User::CREATED_AT.desc())
            .order_by(User::ID.asc())
            .limit(1000)
            .all(&c.sb)
            .unwrap();
        rows.into_iter().map(|u| u.id).collect()
    }

    pub fn sqlx(c: &Ctx) -> Vec<Uuid> {
        let q = sqlx::query_as::<_, SqlxUser>(concat!(
            cols!(),
            " WHERE status = $1 ORDER BY created_at DESC, id LIMIT $2"
        ))
        .bind("active")
        .bind(1000i64);
        let rows = c.rt.block_on(q.fetch_all(&c.sqlx)).unwrap();
        rows.into_iter().map(|u| u.id).collect()
    }

    pub fn diesel(c: &Ctx) -> Vec<Uuid> {
        use diesel::prelude::*;
        use ds::stormbreaker_bench_users::dsl::*;
        let rows: Vec<ds::User> = stormbreaker_bench_users
            .filter(status.eq("active"))
            .order((created_at.desc(), id.asc()))
            .limit(1000)
            .select(ds::User::as_select())
            .load(&mut *c.diesel.borrow_mut())
            .unwrap();
        rows.into_iter().map(|u| u.id).collect()
    }

    pub fn sea_orm(c: &Ctx) -> Vec<Uuid> {
        use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect};
        use so::Column;
        let q = so::Entity::find()
            .filter(Column::Status.eq("active"))
            .order_by_desc(Column::CreatedAt)
            .order_by_asc(Column::Id)
            .limit(1000);
        let rows = c.rt.block_on(q.all(&c.sea)).unwrap();
        rows.into_iter().map(|u| u.id).collect()
    }
}

/// storm's Dynamic6: six optional filters assembled at run time, written the
/// way each library's users write a search form.
mod dynamic6 {
    use super::*;

    pub fn stormbreaker(c: &Ctx) -> Vec<Uuid> {
        use sb::User;
        use stormbreaker::prelude::*;
        let rows = User::query()
            .filter(User::ORG_ID.eq(org_id(3)))
            .filter(User::EMAIL.eq("user000003@corp.com"))
            .filter(User::NAME.like("User %"))
            .filter(User::AGE.ge(21))
            .filter(User::STATUS.eq("active"))
            .filter(User::CREATED_AT.ge(since()))
            .order_by(User::CREATED_AT.desc())
            .order_by(User::ID.asc())
            .limit(50)
            .all(&c.sb)
            .unwrap();
        rows.into_iter().map(|u| u.id).collect()
    }

    pub fn sqlx(c: &Ctx) -> Vec<Uuid> {
        let mut b = sqlx::QueryBuilder::<sqlx::Postgres>::new(cols!());
        b.push(" WHERE org_id = ").push_bind(org_id(3));
        b.push(" AND email = ").push_bind("user000003@corp.com");
        b.push(" AND name LIKE ").push_bind("User %");
        b.push(" AND age >= ").push_bind(21i32);
        b.push(" AND status = ").push_bind("active");
        b.push(" AND created_at >= ").push_bind(since());
        b.push(" ORDER BY created_at DESC, id LIMIT ").push_bind(50i64);
        let rows =
            c.rt.block_on(b.build_query_as::<SqlxUser>().fetch_all(&c.sqlx))
                .unwrap();
        rows.into_iter().map(|u| u.id).collect()
    }

    pub fn diesel(c: &Ctx) -> Vec<Uuid> {
        use diesel::prelude::*;
        use ds::stormbreaker_bench_users::dsl::*;
        let rows: Vec<ds::User> = stormbreaker_bench_users
            .into_boxed()
            .filter(org_id.eq(super::org_id(3)))
            .filter(email.eq("user000003@corp.com"))
            .filter(name.like("User %"))
            .filter(age.ge(21))
            .filter(status.eq("active"))
            .filter(created_at.ge(since()))
            .order((created_at.desc(), id.asc()))
            .limit(50)
            .select(ds::User::as_select())
            .load(&mut *c.diesel.borrow_mut())
            .unwrap();
        rows.into_iter().map(|u| u.id).collect()
    }

    pub fn sea_orm(c: &Ctx) -> Vec<Uuid> {
        use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect};
        use so::Column;
        let q = so::Entity::find()
            .filter(Column::OrgId.eq(org_id(3)))
            .filter(Column::Email.eq("user000003@corp.com"))
            .filter(Column::Name.like("User %"))
            .filter(Column::Age.gte(21))
            .filter(Column::Status.eq("active"))
            .filter(Column::CreatedAt.gte(since()))
            .order_by_desc(Column::CreatedAt)
            .order_by_asc(Column::Id)
            .limit(50);
        let rows = c.rt.block_on(q.all(&c.sea)).unwrap();
        rows.into_iter().map(|u| u.id).collect()
    }
}

// ---------------------------------------------------------------------------
// The harness.

struct Line {
    case: &'static str,
    lib: &'static str,
    median: Duration,
    lo: Duration,
    hi: Duration,
    allocs: f64,
    bytes: f64,
}

fn measure(case: &'static str, lib: &'static str, samples: usize, sample: Duration, mut f: impl FnMut(usize)) -> Line {
    let mut i = 0usize;
    for _ in 0..50 {
        f(i);
        i += 1;
    }
    // Calibrate: how many calls fill one sample.
    let mut n = 1usize;
    loop {
        let t = Instant::now();
        for _ in 0..n {
            f(i);
            i += 1;
        }
        let took = t.elapsed();
        if took >= sample / 4 {
            n = ((n as f64) * sample.as_secs_f64() / took.as_secs_f64()).max(1.0) as usize;
            break;
        }
        n *= 2;
    }
    let (a0, b0) = (ALLOCS.load(Relaxed), BYTES.load(Relaxed));
    let mut per = Vec::with_capacity(samples);
    for _ in 0..samples {
        let t = Instant::now();
        for _ in 0..n {
            f(i);
            i += 1;
        }
        per.push(t.elapsed() / n as u32);
    }
    let calls = (samples * n) as f64;
    let allocs = (ALLOCS.load(Relaxed) - a0) as f64 / calls;
    let bytes = (BYTES.load(Relaxed) - b0) as f64 / calls;
    per.sort();
    Line {
        case,
        lib,
        median: per[per.len() / 2],
        lo: per[0],
        hi: per[per.len() - 1],
        allocs,
        bytes,
    }
}

/// [`measure`] for an async call, run inside one kinetio runtime so the
/// pool's connections stay on the core that opened them.
async fn measure_async<F, Fut>(
    case: &'static str,
    lib: &'static str,
    samples: usize,
    sample: Duration,
    mut f: F,
) -> Line
where
    F: FnMut(usize) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let mut i = 0usize;
    for _ in 0..50 {
        f(i).await;
        i += 1;
    }
    let mut n = 1usize;
    loop {
        let t = Instant::now();
        for _ in 0..n {
            f(i).await;
            i += 1;
        }
        let took = t.elapsed();
        if took >= sample / 4 {
            n = ((n as f64) * sample.as_secs_f64() / took.as_secs_f64()).max(1.0) as usize;
            break;
        }
        n *= 2;
    }
    let (a0, b0) = (ALLOCS.load(Relaxed), BYTES.load(Relaxed));
    let mut per = Vec::with_capacity(samples);
    for _ in 0..samples {
        let t = Instant::now();
        for _ in 0..n {
            f(i).await;
            i += 1;
        }
        per.push(t.elapsed() / n as u32);
    }
    let calls = (samples * n) as f64;
    let allocs = (ALLOCS.load(Relaxed) - a0) as f64 / calls;
    let bytes = (BYTES.load(Relaxed) - b0) as f64 / calls;
    per.sort();
    Line {
        case,
        lib,
        median: per[per.len() / 2],
        lo: per[0],
        hi: per[per.len() - 1],
        allocs,
        bytes,
    }
}

/// stormbreaker's async API on dbio's kinetio runtime: the same three
/// queries, checked against the blocking API's rows first.
mod sb_async {
    use super::*;
    use sb::User;
    use stormbreaker::aio::AsyncCrud;
    use stormbreaker::driver::postgres::AsyncPgDb;
    use stormbreaker::prelude::*;

    pub async fn get(db: &AsyncPgDb, id: Uuid) -> Vec<Uuid> {
        vec![User::get_async(db, id).await.unwrap().id]
    }

    pub async fn scan(db: &AsyncPgDb) -> Vec<Uuid> {
        let rows = User::query()
            .filter(User::STATUS.eq("active"))
            .order_by(User::CREATED_AT.desc())
            .order_by(User::ID.asc())
            .limit(1000)
            .all_async(db)
            .await
            .unwrap();
        rows.into_iter().map(|u| u.id).collect()
    }

    pub async fn dynamic6(db: &AsyncPgDb) -> Vec<Uuid> {
        let rows = User::query()
            .filter(User::ORG_ID.eq(org_id(3)))
            .filter(User::EMAIL.eq("user000003@corp.com"))
            .filter(User::NAME.like("User %"))
            .filter(User::AGE.ge(21))
            .filter(User::STATUS.eq("active"))
            .filter(User::CREATED_AT.ge(since()))
            .order_by(User::CREATED_AT.desc())
            .order_by(User::ID.asc())
            .limit(50)
            .all_async(db)
            .await
            .unwrap();
        rows.into_iter().map(|u| u.id).collect()
    }
}

fn fmt_dur(d: Duration) -> String {
    let ns = d.as_nanos() as f64;
    if ns >= 1e6 {
        format!("{:.2} ms", ns / 1e6)
    } else {
        format!("{:.1} µs", ns / 1e3)
    }
}

fn main() {
    let Ok(url) = std::env::var("STORMBREAKER_BENCH_URL") else {
        eprintln!("set STORMBREAKER_BENCH_URL to a PostgreSQL database, e.g. postgres://sb:sb@localhost/sb");
        return;
    };
    let only: Vec<String> = std::env::args().skip(1).filter(|a| !a.starts_with("--")).collect();
    let samples: usize = std::env::var("BENCH_SAMPLES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(10);
    let sample = Duration::from_millis(
        std::env::var("BENCH_SAMPLE_MS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(200),
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let sqlx = rt
        .block_on(sqlx::postgres::PgPoolOptions::new().max_connections(8).connect(&url))
        .expect("connect with sqlx");
    rt.block_on(seed(&sqlx));
    let mut opts = sea_orm::ConnectOptions::new(url.clone());
    opts.max_connections(8).sqlx_logging(false);
    let sea = rt
        .block_on(sea_orm::Database::connect(opts))
        .expect("connect with sea-orm");
    let diesel = {
        use diesel::Connection;
        diesel::PgConnection::establish(&url).expect("connect with diesel")
    };
    let sb = stormbreaker::driver::postgres::PgDb::connect(&url).expect("connect with stormbreaker");
    let c = Ctx {
        rt,
        sb,
        sqlx,
        diesel: diesel.into(),
        sea,
    };

    // Correctness first: every library reads the same rows, or nothing is timed.
    let probe = user_id(12_345);
    let gets = [
        get::stormbreaker(&c, probe),
        get::sqlx(&c, probe),
        get::diesel(&c, probe),
        get::sea_orm(&c, probe),
    ];
    let scans = [
        scan::stormbreaker(&c),
        scan::sqlx(&c),
        scan::diesel(&c),
        scan::sea_orm(&c),
    ];
    let dyns = [
        dynamic6::stormbreaker(&c),
        dynamic6::sqlx(&c),
        dynamic6::diesel(&c),
        dynamic6::sea_orm(&c),
    ];
    for (case, got, want) in [("get", &gets, 1), ("scan1000", &scans, 1000), ("dynamic6", &dyns, 1)] {
        assert_eq!(got[0].len(), want, "{case}: stormbreaker read {} rows", got[0].len());
        for (lib, g) in ["sqlx", "diesel", "sea-orm"].iter().zip(&got[1..]) {
            assert_eq!(&got[0], g, "{case}: {lib} read different rows from stormbreaker");
        }
    }

    type Case<'a> = (&'static str, &'static str, Box<dyn FnMut(usize) + 'a>);
    let ids: Vec<Uuid> = (0..USERS).map(user_id).collect();
    let ids = &ids;
    let c = &c;
    let cases: Vec<Case> = vec![
        (
            "get",
            "stormbreaker",
            Box::new(move |i| drop(get::stormbreaker(c, ids[i % USERS]))),
        ),
        ("get", "sqlx", Box::new(move |i| drop(get::sqlx(c, ids[i % USERS])))),
        ("get", "diesel", Box::new(move |i| drop(get::diesel(c, ids[i % USERS])))),
        (
            "get",
            "sea-orm",
            Box::new(move |i| drop(get::sea_orm(c, ids[i % USERS]))),
        ),
        (
            "scan1000",
            "stormbreaker",
            Box::new(move |_| drop(scan::stormbreaker(c))),
        ),
        ("scan1000", "sqlx", Box::new(move |_| drop(scan::sqlx(c)))),
        ("scan1000", "diesel", Box::new(move |_| drop(scan::diesel(c)))),
        ("scan1000", "sea-orm", Box::new(move |_| drop(scan::sea_orm(c)))),
        (
            "dynamic6",
            "stormbreaker",
            Box::new(move |_| drop(dynamic6::stormbreaker(c))),
        ),
        ("dynamic6", "sqlx", Box::new(move |_| drop(dynamic6::sqlx(c)))),
        ("dynamic6", "diesel", Box::new(move |_| drop(dynamic6::diesel(c)))),
        ("dynamic6", "sea-orm", Box::new(move |_| drop(dynamic6::sea_orm(c)))),
    ];

    println!("| query | library | median | fastest – slowest | allocations | bytes |");
    println!("|---|---|---:|---:|---:|---:|");
    for (case, lib, mut f) in cases {
        if !only.is_empty()
            && !only
                .iter()
                .any(|o| case.contains(o.as_str()) || lib.contains(o.as_str()))
        {
            continue;
        }
        let l = measure(case, lib, samples, sample, &mut f);
        println!(
            "| {} | {} | {} | {} – {} | {:.0} | {:.0} |",
            l.case,
            l.lib,
            fmt_dur(l.median),
            fmt_dur(l.lo),
            fmt_dur(l.hi),
            l.allocs,
            l.bytes
        );
    }

    // The async API, all three queries in one kinetio runtime.
    let want = (gets[0].clone(), scans[0].clone(), dyns[0].clone());
    let wanted = |case: &str| {
        ["get", "scan1000", "dynamic6"].contains(&case)
            && (only.is_empty()
                || only
                    .iter()
                    .any(|o| case.contains(o.as_str()) || "stormbreaker async".contains(o.as_str())))
    };
    let run = [wanted("get"), wanted("scan1000"), wanted("dynamic6")];
    let url2 = url.clone();
    let lines = kinetio::block_on(async move {
        let db = stormbreaker::driver::postgres::AsyncPgDb::connect(&url2)
            .await
            .expect("connect async");
        assert_eq!(
            sb_async::get(&db, probe).await,
            want.0,
            "get: async read different rows"
        );
        assert_eq!(sb_async::scan(&db).await, want.1, "scan1000: async read different rows");
        assert_eq!(
            sb_async::dynamic6(&db).await,
            want.2,
            "dynamic6: async read different rows"
        );
        let db = &db;
        let mut lines = Vec::new();
        if run[0] {
            lines.push(
                measure_async("get", "stormbreaker async", samples, sample, |i| async move {
                    drop(sb_async::get(db, user_id(i % USERS)).await)
                })
                .await,
            );
        }
        if run[1] {
            lines.push(
                measure_async("scan1000", "stormbreaker async", samples, sample, |_| async move {
                    drop(sb_async::scan(db).await)
                })
                .await,
            );
        }
        if run[2] {
            lines.push(
                measure_async("dynamic6", "stormbreaker async", samples, sample, |_| async move {
                    drop(sb_async::dynamic6(db).await)
                })
                .await,
            );
        }
        lines
    });
    for l in lines {
        println!(
            "| {} | {} | {} | {} – {} | {:.0} | {:.0} |",
            l.case,
            l.lib,
            fmt_dur(l.median),
            fmt_dur(l.lo),
            fmt_dur(l.hi),
            l.allocs,
            l.bytes
        );
    }
}
