# Contributing to realtime-rs

Thanks for helping! For anything larger than a fix, please open an issue first
so we can agree on the approach.

## Running the tests

The core is Sans-IO: its tests need no network and no Supabase stack.

```sh
cargo test --all-features
```

The tests of `tests/live.rs` run against a real Realtime server, the local
stack of the [Supabase CLI](https://supabase.com/docs/guides/local-development),
and are ignored by default. With Docker running:

```sh
cd tests
supabase start -x studio,imgproxy,mailpit,storage-api,edge-runtime,logflare,vector,postgres-meta,supavisor,gotrue
cd ..
cargo test --test live -- --ignored
```

CI also runs the tests on wasm32, in Node 22 or later and in Chrome. Install
the test runner with the wasm-bindgen version of `Cargo.lock`, then:

```sh
cargo install wasm-bindgen-cli --version <version>
cargo test --target wasm32-unknown-unknown --lib --tests --all-features
WASM_BINDGEN_USE_BROWSER=1 cargo test --target wasm32-unknown-unknown --lib --tests --all-features
```

The browser run needs Chrome and the chromedriver of its version, on the
`PATH` or in `CHROMEDRIVER`. With the stack started, `tests/web.rs` runs the
live tests on wasm32: add `--test web -- --include-ignored`. In a browser,
the runner stops the whole suite after 20 seconds by default, which the live
tests outlast: set `WASM_BINDGEN_TEST_TIMEOUT=120`, as CI does.

## Before you open a PR

These come from the `lint` job in `.github/workflows/ci.yml`, the source of
truth. They should pass locally too:

```sh
cargo fmt --all -- --check
scripts/check-docs.sh
cargo clippy --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features
cargo check --all-targets --no-default-features
cargo clippy --target wasm32-unknown-unknown --lib --tests --all-features -- -D warnings
```

CI also runs [cargo-deny](https://github.com/EmbarkStudios/cargo-deny) and,
on the minimum supported Rust version (`rust-version` in `Cargo.toml`), checks
every target and runs the unit tests and doctests.

Every public item needs a doc comment (`#![warn(missing_docs)]`).
`scripts/check-docs.sh` keeps the comments in plain present tense: no "will",
"should", "e.g.", "just", "simply", "Note that", contraction, em dash or
bold, and no line over 100 characters that could wrap. A change in
the core needs a scenario test that drives it event by event.

CI also runs [cargo-mutants](https://mutants.rs) on the code that a push or a
pull request changes: each mutant must fail a test. To run it on what your
branch changes since it left `main`:

```sh
git diff main... > ../change.diff
cargo mutants --in-diff ../change.diff --all-features --jobs 1
```

## Commit messages

We use [Conventional Commits](https://www.conventionalcommits.org/). The
release tooling ([release-plz](https://release-plz.dev)) reads them to pick the
next version, and groups them in the changelog as set in `release-plz.toml`:

- `feat: ...` a new feature (minor release). Raising the MSRV is a `feat`.
- `fix: ...` a bug fix (patch release).
- `docs: ...` a change to the docs, listed in the changelog.
- A breaking change gets a `!` (`feat!: ...`).
- `test:`, `ci:`, `refactor:` and `chore:` commits do not show up in the
  changelog.

A message is one line of `type: subject`, with no scope and no body: the
subject is in lowercase, has no final period, and the line is 72 characters
at most. CI checks the commits of each push and pull request with
`scripts/check-commits.sh <range>`. A hook runs the same check on each
message you write with `git commit`; git does not run it for a
cherry-pick or an unedited squash, so CI stays the final check. Turn it on
once per clone:

```sh
git config core.hooksPath .githooks
```

## License

Contributions are dual licensed as described in the [README](README.md#license).
