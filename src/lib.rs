//! Runs a set of named agents on the caller's tokio runtime. In a build, each agent finishes
//! `setup` before any agent's `run` starts, and a failed build ends every agent. `spawn_agent`
//! adds one agent to a running coalition: its `setup` runs while the other agents run, its `run`
//! starts after its own `setup`, and a failed `spawn_agent` ends that one agent. Shutdown ends
//! every agent's task within `Timeouts::stop_grace`, except a task that never yields, and
//! reports each agent's exit.

mod agent;
mod coalition;
mod error;
mod lifecycle;
mod state;

pub use agent::{Agent, Context};
pub use coalition::{Coalition, CoalitionBuilder, Timeouts};
pub use error::{Error, Result, SharedError};
pub use state::{AgentHandle, AgentState, Exit, ExitPolicy, ShutdownReport};
