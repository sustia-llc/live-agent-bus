# live-agent-bus

`live_agent_bus` runs a set of named agents on the caller's tokio runtime. In a build, each agent finishes its setup before any agent runs, and a failed or cancelled build ends every agent. One agent can be added to a running coalition, and one can be stopped by name; each agent's state and exit can be read through a handle; shutdown cancels every agent, aborts a task that has not ended within a grace period, and reports how each agent exited.

## Status

Version `0.1.2`, tagged `v0.1.2`. The crate is not published to crates.io. Changes are listed in [CHANGELOG.md](CHANGELOG.md).

```toml
[dependencies]
live_agent_bus = { git = "https://github.com/sustia-llc/live-agent-bus", tag = "v0.1.2" }
```

## Agents

An agent implements the `Agent` trait, which has two phases and one associated `Error` type.

| Method | When it runs | Result |
|---|---|---|
| `setup(&mut self, &Context)` | Before the agent counts as ready. The coalition races it against the agent's token. | `Ok` reports the agent ready. |
| `run(self, Context)` | After the start gate of the agent's own start is open: for an agent of a build, after every agent of the build is ready; for an agent started by `spawn_agent`, after its own `setup`. | Returns when the agent finishes or observes its token cancelled. |

`Context` holds the agent's name and its `CancellationToken`: `name()`, `token()`, `cancelled()` and `is_cancelled()`.

## Coalition

`Coalition::builder()` returns a `CoalitionBuilder`.

| Method | Effect |
|---|---|
| `agent(name, agent)` | Adds an agent under `name` with the policy `ExitPolicy::Isolate`. Agents start in the order they are added. |
| `agent_with_policy(name, agent, policy)` | Adds an agent under `name` with the given `ExitPolicy`. |
| `timeouts(Timeouts)` | Sets `Timeouts::ready`, the time each agent has to finish `setup` (default 30 s), and `Timeouts::stop_grace`, the time an agent's task has to end after its token was cancelled (default 10 s). The largest accepted value of each is `Timeouts::MAX`, 365 days. |
| `parent(&token)` | Makes the coalition's token a child of `token`, so that cancelling `token` cancels the coalition. |
| `build().await` | Starts every agent, waits until each has finished `setup`, then opens the start gate and returns the `Coalition`. |

`build` holds to three rules:

- No agent's `run` starts unless `build` returns `Ok`.
- When `build` returns `Err`, every agent's task has ended.
- Dropping the `build` future before it completes cancels every agent.

A `Coalition` is a running set of agents.

| Operation | Effect |
|---|---|
| `cancellation_token()` | Returns the root token. Cancelling it cancels every agent. |
| `agent(name)` | Returns an `AgentHandle` for a live agent, or `None`. An agent is live from its spawn until its task has been joined. |
| `agent_names()` | Returns the names of the live agents, in name order. |
| `spawn_agent(name, agent, policy).await` | Starts one agent in the running coalition, waits until it has finished `setup` within `Timeouts::ready`, opens its start gate and returns its `AgentHandle`. The other agents keep running. When it returns an error after the name was claimed, the agent's task has ended and the name is free. Dropping the future after its first poll stops the agent. |
| `stop_agent(name).await` | Cancels that agent's token and returns its `Exit`. A task that has not ended `Timeouts::stop_grace` after the first stop is aborted. Once the future has been polled, the stop goes on when the future is dropped. |
| `shutdown().await` | Cancels every agent, waits until every task has ended, and returns a `ShutdownReport`. Every task has ended at most `Timeouts::stop_grace` after the cancel, except a task that never yields. Every call returns the same report. |
| drop | Cancels every agent and does not wait for them. |

## State and exits

An `AgentHandle` has `name()`, `state()`, `subscribe()` and `exited().await`. `subscribe()` returns a `tokio::sync::watch::Receiver<AgentState>`; it holds the newest state only and never skips `Exited`.

| `AgentState` | Meaning |
|---|---|
| `Starting` | The agent's name is claimed and `setup` has not returned `Ok`. |
| `Ready` | `setup` returned `Ok` and `run` has not started. |
| `Running` | `run` has started. |
| `Stopping` | The coalition cancelled the agent's token and the task has not been joined. |
| `Exited(Exit)` | The task ended and was joined. |

| `Exit` | Meaning |
|---|---|
| `Completed` | The task returned `Ok` while its token was not cancelled. |
| `Cancelled` | The task returned `Ok` while its token was cancelled. |
| `Failed(error)` | `setup` or `run` returned the error; it downcasts to the agent's error type. |
| `Panicked { message }` | The task panicked. `message` is the payload when it is a `&str` or a `String`. |
| `Aborted` | The task was aborted at its grace deadline. |

| `ExitPolicy` | Effect of the agent's exit |
|---|---|
| `Isolate` (default) | No other agent is affected. |
| `FailFast` | An exit as `Completed`, `Failed` or `Panicked` after `run` started cancels every agent, unless a stop of that agent was requested. |

With a `stop_grace` of zero the abort follows the cancel at once, so an agent that would have returned can exit as `Aborted`.

A `ShutdownReport` holds the exit of each agent that was live when the coalition's token was seen cancelled: `exits()` iterates in name order and `get(name)` returns one exit.

`AgentState`, `Exit` and `ExitPolicy` are non-exhaustive.

## Errors

`build`, `spawn_agent`, `stop_agent` and `shutdown` return `live_agent_bus::Error`, a non-exhaustive `thiserror` enum.

| Variant | Returned when |
|---|---|
| `DuplicateAgentName { agent }` | A builder holds a name more than once, or `spawn_agent` was called with the name of a live agent. No agent is started. |
| `InvalidTimeout { field, value }` | A `Timeouts` field is above `Timeouts::MAX`. No agent is started. |
| `Setup { agent, source }` | The agent's `setup` returned an error. `source` downcasts to the agent's error type. |
| `ReadyTimeout { agent, timeout }` | The agent did not finish `setup` within `Timeouts::ready`. |
| `AgentDropped { agent }` | The agent's task ended without a setup result, for example because `setup` panicked. |
| `Cancelled { agent }` | The coalition's token was cancelled during a build or a `spawn_agent` call, or `stop_agent` stopped an agent during its spawn. |
| `UnknownAgent { agent }` | `stop_agent` was called with a name that no live agent has. |
| `ShuttingDown` | `spawn_agent` was called after the coalition's token was cancelled, or `stop_agent` was called after the token was cancelled and no agent is live. |
| `AgentLost { agent }` | `shutdown` or `stop_agent` found an agent whose task ended with no recorded exit. `shutdown` names the first such agent in name order. |

## Examples

| Example | Shows |
|---|---|
| `minimal` | Two agents that run until Ctrl-C, then `shutdown` and each agent's exit. |
| `production_shutdown` | SIGTERM and SIGINT raced against `build`, `Timeouts`, a `FailFast` agent, and a shutdown that aborts an agent which ignores its token. Unix only. |
| `parent_token` | A coalition whose token is a child of a token the program owns: cancelling that token ends both agents, and `shutdown` returns each agent's exit. |
| `dynamic_membership` | `spawn_agent` and `stop_agent` on a running coalition, a name used again after its agent was stopped, and the two refused calls. |

Each example installs a `tracing_subscriber::fmt` subscriber and logs through `tracing` to standard output. `parent_token` and `dynamic_membership` end by themselves; `minimal` and `production_shutdown` end at a signal.

```sh
cargo run --example minimal
```

## Requirements

- Rust `1.100` or later.
- tokio `1.55.0` with the time driver enabled, and tokio-util `0.7.20`.
- The test suite runs on the current-thread, multi-thread and local runtime flavors.

The library creates no runtime, installs no signal handling, holds no statics and sets no global `tracing` subscriber. It emits `tracing` events.

## Development

CI runs these gates:

```sh
cargo fmt --all --check
cargo clippy --all-targets --locked -- -D warnings
cargo nextest run --all-targets --locked
cargo build --examples --locked
cargo check --lib --locked --target wasm32-wasip1
cargo check --lib --locked --target wasm32-wasip1-threads
cargo check --lib --locked --target wasm32-unknown-unknown
```

The three `cargo check` lines compile the library for each target. No test runs on a wasm target.

## License

MIT. See [LICENSE](LICENSE).
