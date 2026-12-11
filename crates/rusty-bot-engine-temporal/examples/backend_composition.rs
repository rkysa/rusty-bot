//! Offline, low-level composition example. This does not start an Engine or Workflow.
use async_trait::async_trait;
use rusty_bot_engine_temporal::{
    Components, ContentBlock, Extension, Tool, ToolContext, ToolError, ToolOutput,
    WorkspaceBinding, WorkspaceRequirement,
    rusty_bot_workspace::{
        ObjectStorage, ObjectWorkspace, Workspace, WorkspaceError, WorkspaceRef, WorkspaceResolver,
        WorkspaceResult,
    },
};
use rusty_bot_providers::ToolSpec;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio_util::sync::CancellationToken;

// A deliberately read-only fixture. Unsupported operations refuse rather than pretending
// to mutate storage. Real adapters must implement their own scoping and security policy.
pub(crate) struct MemoryObjects {
    pub(crate) objects: HashMap<String, Vec<u8>>,
    pub(crate) reads: AtomicUsize,
}
#[async_trait]
impl ObjectStorage for MemoryObjects {
    async fn get(
        &self,
        key: &str,
        max_bytes: usize,
        cancel: CancellationToken,
    ) -> WorkspaceResult<Vec<u8>> {
        if cancel.is_cancelled() {
            return Err(WorkspaceError::Cancelled);
        }
        self.reads.fetch_add(1, Ordering::SeqCst);
        let value = self.objects.get(key).ok_or(WorkspaceError::NotFound)?;
        if value.len() > max_bytes {
            return Err(WorkspaceError::Refused);
        }
        Ok(value.clone())
    }
    async fn put(&self, _: &str, _: Vec<u8>, cancel: CancellationToken) -> WorkspaceResult<()> {
        if cancel.is_cancelled() {
            return Err(WorkspaceError::Cancelled);
        }
        Err(WorkspaceError::Refused)
    }
    async fn list(
        &self,
        _: &str,
        _: usize,
        cancel: CancellationToken,
    ) -> WorkspaceResult<Vec<String>> {
        if cancel.is_cancelled() {
            return Err(WorkspaceError::Cancelled);
        }
        Err(WorkspaceError::Refused)
    }
    async fn delete(&self, _: &str, cancel: CancellationToken) -> WorkspaceResult<()> {
        if cancel.is_cancelled() {
            return Err(WorkspaceError::Cancelled);
        }
        Err(WorkspaceError::Refused)
    }
}
pub(crate) struct MemoryResolver {
    pub(crate) resources: HashMap<WorkspaceRef, Arc<MemoryObjects>>,
}
#[async_trait]
impl WorkspaceResolver for MemoryResolver {
    async fn resolve(
        &self,
        reference: &WorkspaceRef,
        cancel: CancellationToken,
    ) -> WorkspaceResult<Arc<dyn Workspace>> {
        if cancel.is_cancelled() {
            return Err(WorkspaceError::Cancelled);
        }
        let backend = self
            .resources
            .get(reference)
            .ok_or(WorkspaceError::NotFound)?;
        Ok(Arc::new(ObjectWorkspace::new(
            reference.clone(),
            backend.clone(),
        )?))
    }
}
pub(crate) struct ReadObjectTool {
    pub(crate) calls: AtomicUsize,
}
#[async_trait]
impl Tool for ReadObjectTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "read_object".into(),
            description: "Read a UTF-8 object".into(),
            parameters: json!({"type":"object","properties":{"key":{"type":"string"}},"required":["key"],"additionalProperties":false}),
        }
    }
    fn workspace_requirement(&self) -> WorkspaceRequirement {
        WorkspaceRequirement::ObjectStorage
    }
    async fn execute(
        &self,
        arguments: Value,
        context: &ToolContext,
    ) -> Result<ToolOutput, ToolError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let key = arguments
            .get("key")
            .and_then(Value::as_str)
            .ok_or(ToolError::Failed)?;
        let backend = context
            .workspace
            .as_ref()
            .and_then(|w| w.object_storage())
            .ok_or(ToolError::Failed)?;
        let bytes = backend
            .get(key, 4096, context.cancellation.clone())
            .await
            .map_err(|_| ToolError::Failed)?;
        let text = String::from_utf8(bytes).map_err(|_| ToolError::Failed)?;
        Ok(ToolOutput {
            content: vec![ContentBlock::text(text)],
            details: None,
            is_error: false,
        })
    }
}
pub(crate) struct ReadExtension {
    pub(crate) binding: WorkspaceBinding,
    pub(crate) tool: Arc<ReadObjectTool>,
}
impl Extension for ReadExtension {
    fn apply(&self, components: &mut Components) -> Result<(), String> {
        components.set_workspace(self.binding.clone())?;
        components.add_tools(vec![self.tool.clone()])
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let reference = WorkspaceRef::new("memory", "demo")?;
    let backend = Arc::new(MemoryObjects {
        objects: HashMap::from([("greeting".into(), b"Hello from memory!".to_vec())]),
        reads: AtomicUsize::new(0),
    });
    let resolver = Arc::new(MemoryResolver {
        resources: HashMap::from([(reference.clone(), backend)]),
    });
    let binding = WorkspaceBinding::new(reference, resolver)?;
    let tool = Arc::new(ReadObjectTool {
        calls: AtomicUsize::new(0),
    });
    let extension = ReadExtension {
        binding: binding.clone(),
        tool: tool.clone(),
    };
    let _components = Components::default().with_extension(&extension)?;

    // Components has no public getters: keep our own handles for this low-level
    // demonstration. Engine's activity path does its own validation and dispatch.
    let cancellation = CancellationToken::new();
    let workspace = binding
        .resolver
        .resolve(&binding.reference, cancellation.clone())
        .await?;
    if workspace.reference() != &binding.reference || workspace.object_storage().is_none() {
        return Err("resolved workspace does not match binding or support object storage".into());
    }
    let context = ToolContext {
        session_id: "demo".into(),
        turn_id: 1,
        call_id: "call-1".into(),
        idempotency_key: "demo-key".into(),
        cancellation,
        workspace: Some(workspace),
        progress: None,
    };
    let output = tool
        .execute(json!({"key":"greeting"}), &context)
        .await
        .map_err(|_| "object read failed")?;
    println!("{:?}", output.content);
    Ok(())
}
