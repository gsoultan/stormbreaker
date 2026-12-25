//! The `stormbreaker` command: ddl, diff, verify, migrate and import, on
//! SQLite files. `import` is checked twice: against a golden file, and by
//! compiling that file (below) and migrating it into a fresh database that
//! `verify` then finds identical to the original models.

#![cfg(feature = "sqlite")]

use stormbreaker::cli;
use stormbreaker::prelude::*;
use stormbreaker::schema::TableDef;

#[allow(dead_code)]
mod imported {
    include!("golden/cli_import.rs");
}

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "teams")]
struct Team {
    #[storm(primary_key, auto_increment)]
    id: i64,
    #[storm(unique, max_len = 80)]
    name: String,
}

#[derive(Model, Debug, Clone, PartialEq)]
#[storm(table = "members")]
#[storm(index(name = "members_team_role", columns("team_id", "role")))]
#[storm(check(name = "members_age_ok", expr = "age >= 0"))]
struct Member {
    #[storm(primary_key)]
    id: uuid::Uuid,
    #[storm(references = "teams(id)", on_delete = "cascade")]
    team_id: i64,
    #[storm(unique)]
    email: String,
    #[storm(column = "type", default = "'member'")]
    kind: String,
    #[storm(index)]
    role: Option<String>,
    age: i32,
    balance: rust_decimal::Decimal,
    profile: serde_json::Value,
    joined: chrono::DateTime<chrono::Utc>,
    birthday: Option<chrono::NaiveDate>,
    #[storm(soft_delete)]
    deleted_at: Option<chrono::DateTime<chrono::Utc>>,
}

const MODELS: &[&TableDef] = &[Team::TABLE, Member::TABLE];

fn run(models: &[&'static TableDef], args: &[&str]) -> (stormbreaker::Result<u8>, String) {
    let argv: Vec<String> = args.iter().map(|s| s.to_string()).collect();
    let mut out = Vec::new();
    let r = cli::run(models, &argv, &mut out);
    (r, String::from_utf8(out).unwrap())
}

struct TempDir(std::path::PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let p = std::env::temp_dir().join(format!("sb-cli-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        TempDir(p)
    }

    fn file(&self, name: &str) -> String {
        self.0.join(name).to_string_lossy().into_owned()
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn ddl_prints_create_statements() {
    let (r, out) = run(MODELS, &["ddl", "--dialect", "postgres"]);
    assert_eq!(r.unwrap(), 0);
    assert!(out.contains("CREATE TABLE \"teams\""), "{out}");
    assert!(out.contains("CREATE TABLE \"members\""), "{out}");
    let (r, _) = run(MODELS, &["ddl", "--dialect", "oracle"]);
    assert!(r.is_err());
    let (r, _) = run(&[], &["ddl"]);
    assert!(r.unwrap_err().to_string().contains("src/bin/stormbreaker.rs"));
}

#[test]
fn diff_verify_and_migrate() {
    let dir = TempDir::new("diff");
    let db = dir.file("app.db");
    let (r, out) = run(MODELS, &["verify", "--url", &db]);
    assert_eq!(r.unwrap(), 1, "an empty database differs: {out}");
    let (r, out) = run(
        MODELS,
        &["diff", "--url", &db, "--out", &dir.file("migrations"), "--name", "init"],
    );
    assert_eq!(r.unwrap(), 0);
    let written = std::fs::read_to_string(out.trim()).unwrap();
    assert!(written.contains("CREATE TABLE"), "{written}");
    assert!(out.trim().ends_with("_init.sql"), "{out}");
    let (r, _) = run(MODELS, &["migrate", "--url", &format!("sqlite:{db}")]);
    assert_eq!(r.unwrap(), 0);
    let (r, out) = run(MODELS, &["verify", "--url", &db]);
    assert_eq!(r.unwrap(), 0, "{out}");
    let (r, out) = run(MODELS, &["diff", "--url", &db]);
    assert_eq!(r.unwrap(), 0);
    assert!(out.contains("matches"), "{out}");
}

#[test]
fn import_round_trips() {
    let dir = TempDir::new("import");
    let db = dir.file("source.db");
    run(MODELS, &["migrate", "--url", &db]).0.unwrap();
    let (r, src) = run(&[], &["import", "--url", &db]);
    assert_eq!(r.unwrap(), 0);
    let golden = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/golden/cli_import.rs");
    if std::env::var_os("STORMBREAKER_UPDATE_GOLDEN").is_some() {
        std::fs::write(golden, &src).unwrap();
    }
    assert_eq!(src, std::fs::read_to_string(golden).unwrap(), "import output changed");

    // The imported models, compiled above, build the same schema.
    let fresh = dir.file("fresh.db");
    run(
        &[imported::Teams::TABLE, imported::Members::TABLE],
        &["migrate", "--url", &fresh],
    )
    .0
    .unwrap();
    let (r, out) = run(MODELS, &["verify", "--url", &fresh]);
    assert_eq!(r.unwrap(), 0, "{out}");
}
