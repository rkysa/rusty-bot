//! Redacted operational evidence, separate from the authoritative request ticket.
use rusty_bot_session::{SessionChange, SessionStorage};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use temporalio_sdk::activities::ActivityError;
use tokio::sync::watch;

/// A storage failure's operational class, without backend error text.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum StorageIssue {
    Transient,
    UnknownCommit,
    Permanent,
    Rejected,
}

impl StorageIssue {
    pub(crate) fn from_error(error: &rusty_bot_session::StorageError) -> Self {
        use rusty_bot_session::StorageFailureKind as Kind;
        match error.backend_kind() {
            Some(Kind::Transient) => Self::Transient,
            Some(Kind::UnknownCommit) => Self::UnknownCommit,
            Some(_) => Self::Permanent,
            None => Self::Rejected,
        }
    }

    pub(crate) fn activity_type(self) -> &'static str {
        match self {
            Self::Transient => "storage.transient",
            Self::UnknownCommit => "storage.unknown_commit",
            Self::Permanent => "storage.permanent",
            Self::Rejected => "storage.rejected",
        }
    }

    fn from_activity_type(name: &str) -> Option<Self> {
        if name == "storage.not_found" {
            return Some(Self::Rejected);
        }
        [
            Self::Transient,
            Self::UnknownCommit,
            Self::Permanent,
            Self::Rejected,
        ]
        .into_iter()
        .find(|issue| issue.activity_type() == name)
    }
}

/// Approximate worker-side evidence. Absence does not imply that the request
/// settled, and even an acknowledged tool result may not be durable yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct PendingSettlement {
    pub stage: SettlementStage,
    pub turn_id: u64,
    /// Approximate elapsed time since the tool acknowledgment or storage scheduling.
    pub age: Duration,
    pub attempt: u32,
    pub storage_issue: Option<StorageIssue>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum SettlementStage {
    SavingReceipt,
    CheckingReceipt,
    CommittingTurn,
}

/// Heartbeats carry no IDs, tool arguments, results or driver messages.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(crate) struct ReceiptPhase {
    pub(crate) since_ms: u64,
    pub(crate) issue: Option<StorageIssue>,
}

pub(crate) struct ReceiptStatus(watch::Sender<Option<ReceiptPhase>>);

impl ReceiptStatus {
    pub(crate) fn new() -> (Self, watch::Receiver<Option<ReceiptPhase>>) {
        let (tx, rx) = watch::channel(None);
        (Self(tx), rx)
    }

    pub(crate) fn acknowledged(&self) {
        self.0.send_replace(Some(ReceiptPhase {
            since_ms: crate::request_status::now_ms(),
            issue: None,
        }));
    }

    fn blocked(&self, issue: StorageIssue) {
        let changed = self.0.send_if_modified(|phase| {
            let Some(phase) = phase else { return false };
            if phase.issue == Some(issue) {
                return false;
            }
            phase.issue = Some(issue);
            true
        });
        if changed {
            tracing::warn!(
                failure_type = issue.activity_type(),
                "tool receipt settlement blocked"
            );
        }
    }
}

/// The invocation and presentation are outside this loop. Retry only the
/// already-constructed change, including when a commit reply was lost.
pub(crate) async fn save_receipt(
    storage: &dyn SessionStorage,
    session: &str,
    change: SessionChange,
    status: &ReceiptStatus,
) -> Result<(), ActivityError> {
    let mut backoff = Duration::from_millis(250);
    loop {
        let write = tokio::time::timeout(
            Duration::from_secs(15),
            storage.change_summary(session, change.clone()),
        );
        let issue = match write.await {
            Ok(Ok(_)) => return Ok(()),
            Ok(Err(error)) if error.backend_kind().is_some() => StorageIssue::from_error(&error),
            Ok(Err(error)) => return Err(crate::persistence::storage_error(error)),
            Err(_) => StorageIssue::UnknownCommit,
        };
        status.blocked(issue);
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(5));
    }
}

pub(crate) fn activity_id(
    turn: u64,
    stage: SettlementStage,
    plan: usize,
    ordinal: usize,
    scheduled_ms: u64,
) -> String {
    let phase = match stage {
        SettlementStage::SavingReceipt => "save",
        SettlementStage::CheckingReceipt => "check",
        SettlementStage::CommittingTurn => "finish",
    };
    format!("rb-settlement:{turn}:{phase}:{plan}:{ordinal}:{scheduled_ms}")
}

fn activity_scope(id: &str) -> Option<(u64, u64)> {
    let (turn, rest) = id.strip_prefix("rb-settlement:")?.split_once(':')?;
    let (_, scheduled_ms) = rest.rsplit_once(':')?;
    Some((turn.parse().ok()?, scheduled_ms.parse().ok()?))
}

pub(crate) async fn observe(
    pending: &[temporalio_common::protos::temporal::api::workflow::v1::PendingActivityInfo],
    converter: &temporalio_common::data_converters::DataConverter,
    now_ms: u64,
    turn: Option<u64>,
) -> Vec<PendingSettlement> {
    use crate::runtime::RuntimeActivities;
    use temporalio_common::{
        data_converters::{ActivitySerializationContext, SerializationContextData},
        protos::temporal::api::failure::v1::failure::FailureInfo,
    };
    let mut observations = Vec::new();
    for activity in pending {
        let Some((turn_id, scheduled_ms)) = activity_scope(&activity.activity_id) else {
            continue;
        };
        if turn.is_some_and(|turn| turn_id != turn) {
            continue;
        }
        let Some(kind) = &activity.activity_type else {
            continue;
        };
        let attempt = u32::try_from(activity.attempt).unwrap_or_default();
        if kind.name == RuntimeActivities::guarded_effect.name() {
            if let Some(details) = &activity.heartbeat_details {
                let ctx = SerializationContextData::Activity(ActivitySerializationContext::new());
                if let Ok(Some(phase)) = converter
                    .from_payloads::<Option<ReceiptPhase>>(&ctx, details.payloads.clone())
                    .await
                {
                    observations.push(PendingSettlement {
                        stage: SettlementStage::SavingReceipt,
                        turn_id,
                        age: Duration::from_millis(now_ms.saturating_sub(phase.since_ms)),
                        attempt,
                        storage_issue: phase.issue,
                    });
                }
            }
            continue;
        }
        let stage = if kind.name == RuntimeActivities::guarded_has_receipt.name() {
            SettlementStage::CheckingReceipt
        } else if kind.name == RuntimeActivities::guarded_finish.name() {
            SettlementStage::CommittingTurn
        } else {
            continue;
        };
        let storage_issue = activity
            .last_failure
            .as_ref()
            .and_then(|f| match &f.failure_info {
                Some(FailureInfo::ApplicationFailureInfo(info)) => {
                    StorageIssue::from_activity_type(&info.r#type)
                }
                Some(FailureInfo::TimeoutFailureInfo(_)) => Some(match stage {
                    SettlementStage::CommittingTurn => StorageIssue::UnknownCommit,
                    _ => StorageIssue::Transient,
                }),
                _ => None,
            });
        observations.push(PendingSettlement {
            stage,
            turn_id,
            age: Duration::from_millis(now_ms.saturating_sub(scheduled_ms)),
            attempt,
            storage_issue,
        });
    }
    observations
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::RuntimeActivities;
    use temporalio_common::{
        data_converters::DataConverter,
        protos::temporal::api::{
            common::v1::ActivityType,
            failure::v1::{ApplicationFailureInfo, Failure, failure::FailureInfo},
            workflow::v1::PendingActivityInfo,
        },
    };

    #[tokio::test]
    async fn settlement_age_survives_retries_and_diagnostics_hide_driver_text() {
        let stage = SettlementStage::CommittingTurn;
        let pending = PendingActivityInfo {
            activity_id: activity_id(2, stage, 0, 0, 100),
            activity_type: Some(ActivityType {
                name: RuntimeActivities::guarded_finish.name().into(),
            }),
            attempt: 8,
            last_failure: Some(Failure {
                message: "sensitive backend connection string".into(),
                failure_info: Some(FailureInfo::ApplicationFailureInfo(
                    ApplicationFailureInfo {
                        r#type: StorageIssue::Permanent.activity_type().into(),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            }),
            ..Default::default()
        };
        let converter = DataConverter::default();
        assert!(
            observe(std::slice::from_ref(&pending), &converter, 1_600, Some(1))
                .await
                .is_empty()
        );
        let observed = observe(&[pending], &converter, 1_600, Some(2)).await;
        assert_eq!(
            observed,
            [PendingSettlement {
                stage,
                turn_id: 2,
                age: Duration::from_millis(1_500),
                attempt: 8,
                storage_issue: Some(StorageIssue::Permanent),
            }]
        );
    }
}
