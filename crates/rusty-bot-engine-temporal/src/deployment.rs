//! Opt-in pinned routing. The caller, not the SDK, manages release promotion.

use serde::{Deserialize, Serialize};
use temporalio_client::VersioningOverride;
use temporalio_common::worker::{
    VersioningBehavior, WorkerDeploymentOptions, WorkerDeploymentVersion,
};

/// The deployment and immutable build identity shared by one release's workers and clients.
/// Use non-secret labels. Reusing a build ID for different code or incompatible configuration
/// defeats the isolation provided by versioning.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "(String, String)", into = "(String, String)")]
pub struct WorkerDeployment(WorkerDeploymentVersion);

impl TryFrom<(String, String)> for WorkerDeployment {
    type Error = String;

    fn try_from((deployment, build): (String, String)) -> Result<Self, String> {
        Self::new(deployment, build)
    }
}

impl From<WorkerDeployment> for (String, String) {
    fn from(deployment: WorkerDeployment) -> Self {
        (deployment.0.deployment_name, deployment.0.build_id)
    }
}

impl WorkerDeployment {
    /// Deployment names and build IDs use 1–128 ASCII letters, digits, hyphens, or underscores.
    /// Both start and end with a letter or digit. Dots are also allowed inside build IDs
    /// (e.g. `v1.2.3`), but not in deployment names.
    pub fn new(deployment: impl Into<String>, build_id: impl Into<String>) -> Result<Self, String> {
        let deployment = deployment.into();
        let build_id = build_id.into();
        if !valid_label(&deployment, false) {
            return Err("invalid worker deployment name".into());
        }
        if !valid_label(&build_id, true) {
            return Err("invalid worker build ID".into());
        }
        Ok(Self(
            WorkerDeploymentVersion::builder()
                .deployment_name(deployment)
                .build_id(build_id)
                .build(),
        ))
    }

    pub fn deployment_name(&self) -> &str {
        &self.0.deployment_name
    }

    pub fn build_id(&self) -> &str {
        &self.0.build_id
    }

    pub(crate) fn worker_options(&self) -> WorkerDeploymentOptions {
        WorkerDeploymentOptions::new(self.0.clone())
            .use_worker_versioning(true)
            .default_versioning_behavior(VersioningBehavior::Pinned)
            .build()
    }

    pub(crate) fn start_override(&self) -> VersioningOverride {
        VersioningOverride::Pinned(self.0.clone())
    }
}

pub(super) fn valid_label(label: &str, allow_dot: bool) -> bool {
    // Require alphanumeric edges, so punctuation alone cannot be a release identity.
    (1..=128).contains(&label.len())
        && label.as_bytes()[0].is_ascii_alphanumeric()
        && label.as_bytes()[label.len() - 1].is_ascii_alphanumeric()
        && label.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(byte, b'-' | b'_')
                || (allow_dot && byte == b'.')
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_validated_identity_configures_the_worker_and_the_start_pin() {
        let deployment = WorkerDeployment::new("agents-main", "v1.2.3-rc_1").unwrap();
        assert_eq!(deployment.deployment_name(), "agents-main");
        assert_eq!(deployment.build_id(), "v1.2.3-rc_1");
        let worker = deployment.worker_options();
        assert!(worker.use_worker_versioning);
        assert_eq!(
            worker.default_versioning_behavior,
            Some(VersioningBehavior::Pinned)
        );
        assert_eq!(
            deployment.start_override(),
            VersioningOverride::Pinned(worker.version)
        );
    }

    #[test]
    fn refuses_ambiguous_or_oversized_labels_without_echoing_them() {
        for label in [
            "",
            "-release",
            "release-",
            "a b",
            "a/b",
            "v🚫",
            "line\nbreak",
            &"a".repeat(129),
        ] {
            assert_eq!(
                WorkerDeployment::new(label, "v1").unwrap_err(),
                "invalid worker deployment name"
            );
            assert_eq!(
                WorkerDeployment::new("agent", label).unwrap_err(),
                "invalid worker build ID"
            );
        }
        assert!(WorkerDeployment::new("agent.v1", "v1").is_err());
        assert!(WorkerDeployment::new("agent", "a".repeat(128)).is_ok());
    }
}
