//! Wire types for opt-in content turns. Keep existing text Updates unchanged.
use crate::{TurnInput, UserContent};
use serde::{Deserialize, Serialize};

#[doc(hidden)]
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ContentTurnInput {
    pub(super) request_id: String,
    pub(super) content: UserContent,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) timeout_ms: Option<u64>,
}

pub(super) enum TurnRequest {
    Text(TurnInput),
    Content {
        request_id: String,
        content: UserContent,
    },
}

impl TurnRequest {
    pub fn id(&self) -> &str {
        match self {
            Self::Text(request) => &request.request_id,
            Self::Content { request_id, .. } => request_id,
        }
    }

    pub fn display_text(&self) -> String {
        match self {
            Self::Text(request) => request.text.clone(),
            Self::Content { content, .. } => content.display_text(),
        }
    }

    pub fn begin(self, run_id: String) -> rusty_bot_session::SessionChange {
        use rusty_bot_session::SessionChange;
        match self {
            Self::Text(TurnInput { request_id, text }) => SessionChange::Begin {
                run_id,
                request_id,
                text,
            },
            Self::Content {
                request_id,
                content,
            } => SessionChange::BeginContent {
                run_id,
                request_id,
                content,
            },
        }
    }
}

impl From<TurnInput> for TurnRequest {
    fn from(input: TurnInput) -> Self {
        Self::Text(input)
    }
}
