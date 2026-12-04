//! The crate's error type.

use std::sync::Arc;
use std::time::Duration;

/// An agent's error after erasure: one value that several owners can hold.
pub type SharedError = Arc<dyn std::error::Error + Send + Sync + 'static>;

/// The errors the crate's fallible operations return.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// A builder holds an agent name more than once, or `Coalition::spawn_agent` was called with
    /// the name of a live agent; `agent` is the builder's first repeated name, or the live
    /// agent's name.
    #[error("agent name {agent:?} is already in use")]
    DuplicateAgentName {
        /// The name that is already taken.
        agent: String,
    },
    /// The agent's `setup` returned an error.
    #[error("setup of agent {agent:?} failed")]
    Setup {
        /// The agent's name.
        agent: String,
        /// The error `setup` returned; it downcasts to the agent's error type through this field.
        #[source]
        source: SharedError,
    },
    /// The agent did not finish `setup` within the ready timeout.
    #[error("agent {agent:?} was not ready within {timeout:?}")]
    ReadyTimeout {
        /// The agent's name.
        agent: String,
        /// The ready timeout that passed.
        timeout: Duration,
    },
    /// The agent's task ended without reporting a setup result while the coalition was not cancelled.
    #[error("agent {agent:?} ended without reporting a setup result")]
    AgentDropped {
        /// The agent's name.
        agent: String,
    },
    /// The coalition's token was cancelled during a build or during a `Coalition::spawn_agent`
    /// call, or `Coalition::stop_agent` stopped an agent during its spawn; `agent` names the
    /// agent the start was waiting on, if any.
    #[error("the start was cancelled (agent: {agent:?})")]
    Cancelled {
        /// The agent the start was waiting on when the cancel was seen.
        agent: Option<String>,
    },
    /// The coalition's token is cancelled. `Coalition::stop_agent` returns it when, in addition,
    /// no agent is live; `Coalition::spawn_agent` returns it whenever the token is cancelled at
    /// the call.
    #[error("the coalition is shutting down")]
    ShuttingDown,
    /// No live agent has this name; `Coalition::stop_agent` returns it.
    #[error("no live agent is named {agent:?}")]
    UnknownAgent {
        /// The name that was asked for.
        agent: String,
    },
    /// The agent's task ended and no exit was recorded for it; `Coalition::shutdown` and
    /// `Coalition::stop_agent` return it.
    #[error("agent {agent:?} ended and no exit was recorded for it")]
    AgentLost {
        /// The agent's name.
        agent: String,
    },
    /// A `Timeouts` field is above `Timeouts::MAX`.
    #[error("timeout {field} is {value:?}, above the maximum")]
    InvalidTimeout {
        /// The field's name.
        field: &'static str,
        /// The rejected value.
        value: Duration,
    },
}

/// The crate's result type.
pub type Result<T> = std::result::Result<T, Error>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duplicate_agent_name_and_cancelled_display_fit_a_build_and_a_spawn() {
        let duplicate = Error::DuplicateAgentName {
            agent: "a".to_owned(),
        }
        .to_string();
        assert_eq!(
            duplicate, r#"agent name "a" is already in use"#,
            "the display of DuplicateAgentName for the agent a"
        );

        let waiting = Error::Cancelled {
            agent: Some("a".to_owned()),
        }
        .to_string();
        assert_eq!(
            waiting, r#"the start was cancelled (agent: Some("a"))"#,
            "the display of Cancelled for the agent Some(a)"
        );

        let no_agent = Error::Cancelled { agent: None }.to_string();
        assert_eq!(
            no_agent, "the start was cancelled (agent: None)",
            "the display of Cancelled for no agent"
        );
    }
}
