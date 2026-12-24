//! Checking `sql!` statements against a dev database while they compile.
//!
//! With `STORMBREAKER_CHECK_URL` set, each statement is prepared (never
//! run) on that database: a typo in a table or column name, a syntax error
//! or a wrong placeholder count becomes a compile error. SQLite files are
//! opened read-only. Unset, nothing is checked.

/// The variable naming the database to check against.
pub(crate) const VAR: &str = "STORMBREAKER_CHECK_URL";

/// Checks the statement whose text is `parts` split at its placeholders.
pub(crate) fn check(parts: &[String]) -> Result<(), String> {
    match std::env::var(VAR) {
        Ok(url) if !url.trim().is_empty() => check_against(url.trim(), parts),
        _ => Ok(()),
    }
}

/// The statement with each placeholder written by `ph`.
fn render(parts: &[String], ph: impl Fn(usize) -> String) -> String {
    let mut s = String::new();
    for (i, p) in parts.iter().enumerate() {
        if i > 0 {
            s.push_str(&ph(i));
        }
        s.push_str(p);
    }
    s
}

pub(crate) fn check_against(url: &str, parts: &[String]) -> Result<(), String> {
    let holes = parts.len() - 1;
    if let Some(path) = url.strip_prefix("sqlite:") {
        let path = path.trim_start_matches("//");
        return sqlite(path, &render(parts, |n| format!("?{n}")), holes);
    }
    if url.starts_with("postgres://") || url.starts_with("postgresql://") {
        return postgres(url, &render(parts, |n| format!("${n}")), holes);
    }
    Err(format!("{VAR} must start with sqlite: or postgres://"))
}

#[cfg(any(feature = "check-sqlite", feature = "check-postgres"))]
fn count_mismatch(engine: &str, expected: usize, found: usize) -> String {
    format!("{engine} reads {found} placeholder(s) in this statement, but sql! has {expected}")
}

#[cfg(feature = "check-sqlite")]
fn sqlite(path: &str, sql: &str, holes: usize) -> Result<(), String> {
    use rusqlite::{Connection, OpenFlags};
    // A relative path is taken from the crate being compiled.
    let mut full = std::path::PathBuf::from(path);
    if full.is_relative() {
        if let Ok(dir) = std::env::var("CARGO_MANIFEST_DIR") {
            full = std::path::Path::new(&dir).join(full);
        }
    }
    let conn = Connection::open_with_flags(
        &full,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|e| format!("{VAR}: cannot open {}: {e}", full.display()))?;
    let stmt = conn
        .prepare(sql)
        .map_err(|e| format!("SQLite ({}) refused this statement: {e}", full.display()))?;
    if stmt.parameter_count() != holes {
        return Err(count_mismatch("SQLite", holes, stmt.parameter_count()));
    }
    Ok(())
}

#[cfg(not(feature = "check-sqlite"))]
fn sqlite(_: &str, _: &str, _: usize) -> Result<(), String> {
    Err(format!(
        "{VAR} names a SQLite database, but stormbreaker was built without its check-sqlite feature"
    ))
}

#[cfg(feature = "check-postgres")]
fn postgres(url: &str, sql: &str, holes: usize) -> Result<(), String> {
    use std::cell::RefCell;
    // One connection for every statement the compiler expands.
    thread_local! {
        static CONN: RefCell<Option<(String, dbio_postgres::Conn)>> = const { RefCell::new(None) };
    }
    CONN.with(|cell| {
        let mut slot = cell.borrow_mut();
        if slot.as_ref().is_none_or(|(u, c)| u != url || c.is_closed()) {
            let conn = dbio_postgres::Conn::connect(url).map_err(|e| format!("{VAR}: cannot connect: {e}"))?;
            *slot = Some((url.to_string(), conn));
        }
        let (_, conn) = slot.as_mut().expect("connected above");
        let stmt = conn
            .prepare(sql)
            .map_err(|e| format!("PostgreSQL refused this statement: {e}"))?;
        let params = conn.describe_statement(stmt).map(|(p, _)| p.len()).unwrap_or(holes);
        let _ = conn.deallocate(stmt);
        if params != holes {
            return Err(count_mismatch("PostgreSQL", holes, params));
        }
        Ok(())
    })
}

#[cfg(not(feature = "check-postgres"))]
fn postgres(_: &str, _: &str, _: usize) -> Result<(), String> {
    Err(format!(
        "{VAR} names a PostgreSQL database, but stormbreaker was built without its check-postgres feature"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parts(s: &[&str]) -> Vec<String> {
        s.iter().map(|p| p.to_string()).collect()
    }

    #[test]
    fn unknown_schemes_are_refused() {
        assert!(check_against("mysql://x", &parts(&["SELECT 1"]))
            .unwrap_err()
            .contains("must start"));
    }

    #[cfg(feature = "check-sqlite")]
    #[test]
    fn sqlite_prepares_without_running() {
        let dir = std::env::temp_dir().join(format!("sb-check-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("dev.db");
        let _ = std::fs::remove_file(&file);
        {
            let c = rusqlite::Connection::open(&file).unwrap();
            c.execute_batch("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT)")
                .unwrap();
        }
        let url = format!("sqlite:{}", file.display());
        check_against(&url, &parts(&["SELECT id FROM users WHERE email = ", ""])).unwrap();
        let e = check_against(&url, &parts(&["SELECT nope FROM users WHERE id = ", ""])).unwrap_err();
        assert!(e.contains("no such column"), "{e}");
        let e = check_against(&url, &parts(&["SELECT id FROM missing"])).unwrap_err();
        assert!(e.contains("no such table"), "{e}");
        // Read-only: a write is prepared, not run.
        check_against(&url, &parts(&["DELETE FROM users WHERE id = ", ""])).unwrap();
        let c = rusqlite::Connection::open(&file).unwrap();
        c.execute("INSERT INTO users (email) VALUES ('a')", []).unwrap();
        check_against(&url, &parts(&["DELETE FROM users"])).unwrap();
        let n: i64 = c.query_row("SELECT COUNT(*) FROM users", [], |r| r.get(0)).unwrap();
        assert_eq!(n, 1);
    }

    #[cfg(feature = "check-postgres")]
    #[test]
    fn postgres_prepares_without_running() {
        let Ok(url) = std::env::var("STORMBREAKER_PG_URL") else {
            eprintln!("STORMBREAKER_PG_URL not set; skipping");
            return;
        };
        check_against(&url, &parts(&["SELECT ", "::int + 1"])).unwrap();
        let e = check_against(&url, &parts(&["SELECT * FROM stormbreaker_no_such_table"])).unwrap_err();
        assert!(e.contains("refused"), "{e}");
        let e = check_against(&url, &parts(&["SELEKT 1"])).unwrap_err();
        assert!(e.contains("refused"), "{e}");
    }
}
