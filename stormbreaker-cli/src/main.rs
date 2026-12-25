//! `stormbreaker`, with no models compiled in: `import` reads a database's
//! tables and writes `#[derive(Model)]` source for them.
//!
//! ```text
//! cargo install --path stormbreaker-cli
//! stormbreaker import --url postgres://app@localhost/shop --out src/models.rs
//! ```
//!
//! `ddl`, `diff`, `verify` and `migrate` read your models, so they run from
//! a binary in your own project that calls `stormbreaker::cli::main` with
//! them; this one says so.

fn main() -> std::process::ExitCode {
    stormbreaker::cli::main(&[])
}
