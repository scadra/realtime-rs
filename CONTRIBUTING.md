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
supabase start -x studio,imgproxy,mailpit,storage-api,edge-runtime,logflare,vector,postgres-meta,supavisor,gotrue,postgrest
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
live tests on wasm32: add `--test web -- --include-ignored`.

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

## Commit messages

We use [Conventional Commits](https://www.conventionalcommits.org/). The
release tooling ([release-plz](https://release-plz.dev)) reads them to pick the
next version, and groups them in the changelog as set in `release-plz.toml`:

- `feat: ...` a new feature (minor release). Raising the MSRV is a `feat`.
- `fix: ...` a bug fix (patch release).
- A breaking change gets a `!` (`feat!: ...`) or a `BREAKING CHANGE:` footer.
- `test:`, `ci:`, `refactor:` and `chore:` commits do not show up in the
  changelog.

## License

Contributions are dual licensed as described in the [README](README.md#license).
