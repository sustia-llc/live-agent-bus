# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) for code in this repository.

`live_agent_bus` is a library crate (`src/lib.rs`). It has no binary.

## Build & Test

- Toolchain: `rust-toolchain.toml` pins `1.100.1`; `rust-version = "1.100"`.
- Gates, each its own command: `cargo fmt --all --check`, `cargo clippy --all-targets --locked -- -D warnings`, `cargo nextest run --all-targets --locked`, `cargo build --examples --locked`.
- WASM gate, compile-only and on the library alone (`--lib`; never `--all-targets` on a wasm target), each its own command: `cargo check --lib --locked --target wasm32-wasip1`, `cargo check --lib --locked --target wasm32-wasip1-threads`, `cargo check --lib --locked --target wasm32-unknown-unknown`. The targets are installed with `rustup target add wasm32-wasip1 wasm32-wasip1-threads wasm32-unknown-unknown`. CI runs it in the job `wasm-check`.
- Doc examples are off (`[lib] doctest = false`). Usage examples go in `examples/`. This check, which CI runs, must print nothing: ``grep -rnE '(///|//!|/\*\*|/\*!|#\[doc).*(`{3}|~{3})' src/``. It matches a ```` ``` ```` or `~~~` fence on a line that opens a doc comment (`///`, `//!`, `/**`, `/*!`) or a `#[doc` attribute; a fence on a later line of a block doc comment is not matched.
- The `thiserror` derive of `crate::error::Error` has a check, which CI runs and which must print `1`: ``grep -Pzc '(?m)^#\[derive\([^)]*\bthiserror::Error\b[^)]*\)\][^;{}]*\npub enum Error\b' src/error.rs``. It matches a `#[derive(…)]` that starts a line and names the path `thiserror::Error`, followed by a line that starts with `pub enum Error`, with no `;`, `{` or `}` between the two. A derive through an imported `Error` macro is not matched; text inside a comment is matched.
- The print macros have a check, which CI runs and which must print nothing: ``grep -rnE '\b(e?print(ln)?|dbg)!' src tests examples``. It matches `println!`, `eprintln!`, `print!`, `eprint!` and `dbg!`, in a comment too.
- CI runs every cargo step with `CARGO_BUILD_WARNINGS=deny`.

## Conventions

- Library code returns a typed `thiserror` enum: `crate::error::Error` / `crate::error::Result`.
- `anyhow` is used only in `examples/` and `tests/`.
- No `.unwrap()` in library code. `.expect("invariant: …")` is allowed only where a precondition makes the other branch unreachable; the message states that precondition.
- Library code must not install signal handling, create a runtime, hold statics or set a global `tracing` subscriber.
- Every target reports through `tracing`. No `println!`, `eprintln!`, `print!`, `eprint!` or `dbg!` in `src/`, `tests/` or `examples/`; an example installs a `tracing_subscriber::fmt` subscriber.
- No blocking `std::sync` primitive and no `std::thread` in any target, tests included; `clippy.toml` lists the disallowed types and functions. `Arc` and atomics are allowed.
- Docstrings state what an item does over what input space. No code in docstrings.
- Code comments, docs, the CHANGELOG, PR bodies and issues name no private notes, plans, ledgers or probes.
- Each change lands by a pull request on `main`.
