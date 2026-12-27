# Releasing

The three crates share the workspace version and are published together.
`stormbreaker` depends on `stormbreaker-macros`, and `stormbreaker-cli` on
`stormbreaker`, so they go up in that order; `cargo publish --workspace`
works the order out and waits for each crate to reach the index before the
next.

1. Bump `version` in `[workspace.package]` in `Cargo.toml`, and the
   `version = "..."` on the path dependencies in `stormbreaker/Cargo.toml`
   (`stormbreaker-macros`) and `stormbreaker-cli/Cargo.toml`
   (`stormbreaker`) to match.
2. Add the release to `CHANGELOG.md`.
3. Check that everything packages and builds from the packaged sources alone:

       cargo publish --workspace --dry-run

   CI runs the same check on every push.
4. Merge to `main`, then from a clean checkout of `main`:

       cargo login            # once, with a crates.io API token
       cargo publish --workspace
       git tag v<version> && git push origin v<version>

A published version cannot be replaced or deleted, only yanked
(`cargo yank --version 0.1.0 stormbreaker`), so step 3 must pass first.
