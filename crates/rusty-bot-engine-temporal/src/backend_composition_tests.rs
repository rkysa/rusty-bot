//! Exercise component registrations through the same registry dispatch as ToolActivities.
#[path = "../examples/backend_composition.rs"]
#[allow(dead_code)]
mod fixture;

use crate::{
    Components, ContentBlock, PingTool, Tool, ToolActivityInput, ToolContext, ToolError,
    ToolInvocation, ToolOutput, WorkspaceBinding, WorkspaceRequirement, tools::Registry,
};
use fixture::{MemoryObjects, MemoryResolver, ReadExtension, ReadObjectTool};
use rusty_bot_providers::ToolSpec;
use rusty_bot_workspace::WorkspaceRef;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio_util::sync::CancellationToken;

fn setup() -> (
    Arc<MemoryResolver>,
    Arc<MemoryObjects>,
    Arc<MemoryObjects>,
    Arc<ReadObjectTool>,
) {
    let one = Arc::new(MemoryObjects {
        objects: HashMap::from([("same-key".into(), b"first".to_vec())]),
        reads: AtomicUsize::new(0),
    });
    let two = Arc::new(MemoryObjects {
        objects: HashMap::from([("same-key".into(), b"second".to_vec())]),
        reads: AtomicUsize::new(0),
    });
    let resolver = Arc::new(MemoryResolver {
        resources: HashMap::from([(id("one"), one.clone()), (id("two"), two.clone())]),
    });
    (
        resolver,
        one,
        two,
        Arc::new(ReadObjectTool {
            calls: AtomicUsize::new(0),
        }),
    )
}
fn id(resource: &str) -> WorkspaceRef {
    WorkspaceRef::new("memory", resource).unwrap()
}
fn input(
    registry: &Registry,
    workspace: Option<WorkspaceRef>,
    name: &str,
    args: Value,
) -> ToolActivityInput {
    ToolActivityInput {
        workspace,
        session_id: "session".into(),
        turn_id: 1,
        call: ToolInvocation {
            id: "call".into(),
            name: name.into(),
            arguments: args,
        },
        specs: registry.specs(),
        versions: registry.versions(),
        requirements: registry.requirements(),
    }
}

#[tokio::test]
async fn extension_and_direct_registration_dispatch_and_isolate_resources() {
    let (resolver, one, two, tool) = setup();
    for (resource, expected) in [("one", "first"), ("two", "second")] {
        let binding = WorkspaceBinding::new(id(resource), resolver.clone()).unwrap();
        let mut direct = Components::default();
        direct.set_workspace(binding.clone()).unwrap();
        direct.add_tools(vec![tool.clone()]).unwrap();
        let extension = ReadExtension {
            binding,
            tool: tool.clone(),
        };
        let bundled = Components::default().with_extension(&extension).unwrap();
        for components in [direct, bundled] {
            let registry = Registry::new(components.tools).unwrap();
            let binding = components.workspace.unwrap();
            let result = registry
                .execute(
                    &input(
                        &registry,
                        Some(binding.reference),
                        "read_object",
                        json!({"key":"same-key"}),
                    ),
                    CancellationToken::new(),
                    Some(binding.resolver.as_ref()),
                )
                .await;
            assert_eq!(result, Ok((vec![ContentBlock::text(expected)], false)));
        }
    }
    assert_eq!(one.reads.load(Ordering::SeqCst), 2);
    assert_eq!(two.reads.load(Ordering::SeqCst), 2);
    assert_eq!(tool.calls.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn missing_object_returns_sanitized_tool_error() {
    let (resolver, one, _, tool) = setup();
    let mut components = Components::default();
    components
        .add_extension(&ReadExtension {
            binding: WorkspaceBinding::new(id("one"), resolver).unwrap(),
            tool: tool.clone(),
        })
        .unwrap();
    let registry = Registry::new(components.tools).unwrap();
    let binding = components.workspace.unwrap();
    let result = registry
        .execute(
            &input(
                &registry,
                Some(binding.reference),
                "read_object",
                json!({"key":"missing"}),
            ),
            CancellationToken::new(),
            Some(binding.resolver.as_ref()),
        )
        .await;
    assert_eq!(
        result,
        Ok((vec![ContentBlock::text("Tool execution failed")], true))
    );
    assert_eq!(tool.calls.load(Ordering::SeqCst), 1);
    assert_eq!(one.reads.load(Ordering::SeqCst), 1);
}

struct SandboxTool(AtomicUsize);
#[async_trait::async_trait]
impl Tool for SandboxTool {
    fn spec(&self) -> ToolSpec {
        let mut spec = PingTool.spec();
        spec.name = "needs_sandbox".into();
        spec
    }
    fn workspace_requirement(&self) -> WorkspaceRequirement {
        WorkspaceRequirement::Sandbox
    }
    async fn execute(&self, _: Value, _: &ToolContext) -> Result<ToolOutput, ToolError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(ToolOutput {
            content: vec![ContentBlock::text("unexpected")],
            details: None,
            is_error: false,
        })
    }
}
#[tokio::test]
async fn wrong_capability_refuses_before_tool_or_backend_operations() {
    let (resolver, one, two, _) = setup();
    let tool = Arc::new(SandboxTool(AtomicUsize::new(0)));
    let mut components = Components::default();
    components
        .set_workspace(WorkspaceBinding::new(id("one"), resolver).unwrap())
        .unwrap();
    components.add_tools(vec![tool.clone()]).unwrap();
    let registry = Registry::new(components.tools).unwrap();
    let binding = components.workspace.unwrap();
    assert!(
        registry
            .execute(
                &input(
                    &registry,
                    Some(binding.reference),
                    "needs_sandbox",
                    json!({})
                ),
                CancellationToken::new(),
                Some(binding.resolver.as_ref())
            )
            .await
            .is_err()
    );
    assert_eq!(tool.0.load(Ordering::SeqCst), 0);
    assert_eq!(one.reads.load(Ordering::SeqCst), 0);
    assert_eq!(two.reads.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn ping_works_without_workspace() {
    let mut components = Components::default();
    components.add_tools(vec![Arc::new(PingTool)]).unwrap();
    let registry = Registry::new(components.tools).unwrap();
    assert_eq!(
        registry
            .execute(
                &input(&registry, None, "ping", json!({})),
                CancellationToken::new(),
                None
            )
            .await,
        Ok((vec![ContentBlock::text("pong")], false))
    );
}
