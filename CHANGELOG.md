# Changelog

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

## [0.1.2] - 2026-12-24

### Added

- The CI job `wasm-check`, which compiles the library with `cargo check --lib --locked` for `wasm32-wasip1`, `wasm32-wasip1-threads` and `wasm32-unknown-unknown`. No test runs on a wasm target.

## [0.1.1] - 2026-12-23

### Changed

- The tokio requirement is `1.55.0`, from `1.54.1`.
- `Cargo.lock` holds tokio `1.55.0`, thiserror `2.0.24`, tracing `0.1.45`, tracing-subscriber `0.3.24` and trybuild `1.0.128`.

## [0.1.0] - 2026-12-03

### Added

- The `Agent` trait with the phases `setup` and `run`, and `Context` with the agent's name and cancellation token.
- `Coalition::builder` and `CoalitionBuilder` with `agent`, `timeouts`, `parent` and `build`. `build` starts every agent, waits until each has finished `setup`, then opens the start gate.
- `Timeouts` with the fields `ready` (default 30 s) and `stop_grace` (default 10 s), and the constant `Timeouts::MAX`.
- `Coalition::cancellation_token` and `Coalition::shutdown`. `shutdown` aborts a task that has not ended within `stop_grace` and returns a `ShutdownReport` with the exit of each agent that was live when the drain began. Dropping a `Coalition` cancels every agent.
- `AgentState`, `Exit` and `AgentHandle`; `Coalition::agent` and `Coalition::agent_names`.
- `ExitPolicy` with `Isolate` and `FailFast`, and `CoalitionBuilder::agent_with_policy`.
- `Coalition::stop_agent`, which cancels one agent and aborts its task after `stop_grace`.
- `Coalition::spawn_agent`, which starts one agent in a running coalition and returns its handle once the agent has finished `setup`.
- The `Error` enum with `DuplicateAgentName`, `Setup`, `ReadyTimeout`, `AgentDropped`, `Cancelled`, `ShuttingDown`, `UnknownAgent`, `AgentLost` and `InvalidTimeout`; the `Result` and `SharedError` aliases.
- The examples `minimal`, `production_shutdown`, `parent_token` and `dynamic_membership`. Each logs through `tracing`.
