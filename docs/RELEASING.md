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
4. Merge to `main`, then tag the merge commit and push the tag:

       git tag v<version> && git push origin v<version>

   The `release` workflow (`.github/workflows/release.yml`) checks that the
   tag matches the workspace version and is on `main`, runs the dry run
   again, and publishes the three crates in order.

A published version cannot be replaced or deleted, only yanked
(`cargo yank --version <version> stormbreaker`), so step 3 must pass first.

## One-time setup

- **Trusted publishing.** The workflow holds no crates.io token: it gets a
  short-lived one through GitHub's OIDC. On crates.io, for each of
  `stormbreaker-macros`, `stormbreaker` and `stormbreaker-cli`, open the
  crate's Settings → Trusted Publishing → Add, and enter:

  | field | value |
  | :--- | :--- |
  | Publisher | GitHub |
  | Repository owner | `gsoultan` |
  | Repository name | `stormbreaker` |
  | Workflow filename | `release.yml` |
  | Environment | `crates-io` |

  A brand-new crate cannot have a trusted publisher until it exists, so a
  new crate added to the workspace needs its first version published by hand
  (`cargo publish -p <crate>` with a personal token) before this works.
- **Optional approval gate.** The workflow runs in the `crates-io`
  environment, which GitHub creates on its first run. Under Settings →
  Environments → crates-io you can add yourself as a required reviewer, so
  every publish waits for a click, and limit it to `v*` tags.

## By hand

If the workflow is unavailable, from a clean checkout of the tagged commit:

    cargo login
    cargo publish --workspace
