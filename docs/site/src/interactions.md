# Durable tool interactions

Suppose someone asks an agent to order 50 boxes. The tool can pause before placing the order and ask **“Place an order for 50 boxes?”** The CLI can keep accepting input while the message request is pending. If the CLI disconnects, a fresh client can read the open question from session storage and answer it. The reply is **not** another chat message and does **not** confirm that an order was placed.

## Wire the client separately from the worker

| Action | SDK call |
|---|---|
| Send the chat message | `session.send_request(turn_request_id, text)` |
| Open or reconnect the UI | `session.history_with_cursor()` or `session.snapshot_with_cursor()` |
| Watch for changes independently of the send | `session.events(Some(&cursor), limit)` |
| Load one question | `session.interaction(&interaction_id)` |
| Answer a question | `session.respond_interaction(&interaction_id, response_id, reply_json)` |
| Check whether the order request finished | `session.request_status(&turn_request_id)` |

If you no longer have a handle, use a compatible `SessionClient` and `resume_session` with the original logical session ID; this attaches to a live run instead of replacing it. Render the initial transcript and fetch the IDs in its `pending_interactions` list (an absent JSON field means no pending cards). Then poll the **same session event feed** for `InteractionOpened` and `InteractionResolved`, alongside the normal model and tool events. On open, fetch the card by ID and render it only if it is still `Pending`. On resolution, remove it. Apply events in order and save the page cursor; on `ResyncRequired`, take a fresh baseline and replace the pending cards too. Events are bounded notifications, not transcript entries. The baseline's transcript, pending IDs and cursor come from one storage read.

In a CLI, `/answer <interaction-id> true` can call `respond_interaction` while the original send is still pending. In a web app, use a separate answer endpoint (for example, `POST /sessions/:id/interactions/:interaction_id/replies`); the browser keeps polling independently of `POST /messages`. The app chooses how to render `request.kind()` and `request.display()`. Treat display fields as data, not HTML or instructions, and authenticate and authorize every read and reply. IDs are addresses, not credentials. Keep Temporal and storage credentials on the backend.

Generate a **response ID per answer** before sending (a UUID works). After an ambiguous error, retry the same interaction, response ID, and JSON body. The first valid reply committed by the workflow wins; the SDK checks storage before reporting a result:

| Reply result | Meaning |
|---|---|
| `Accepted` | This exact answer is durable, including on an exact retry after the card closes. Check the original turn for execution. |
| `Closed { outcome }` | Another answer won, the wait expired, or the turn ended. Do not send it as chat. |
| `Conflict` | The response ID was already used with a different body. |
| `InvalidReply`, `NotFound`, `StagingFull` | The reply did not pass the schema or size checks, the card doesn't exist in this session, or the bounded staging area is full. A staged reply can be retried with its original ID and body. |

A saved answer can still lead to no action: the turn may stop, the tool may return a conversational result, or the application may deny the final arguments. Dropping the send or event poller does not stop the turn. To stop a waiting turn use `cancel_turn(turn_request_id)`; session close is graceful and waits for active turns to settle. The workflow decides between the reply, expiry, and stop. An answer selected before the deadline can finish saving after it. A stop accepted while that answer is saving still prevents new tool work. If storage is unavailable, settlement may have to wait for the backend to recover.

## Implement an interactive tool

Register a normal `Tool` and return an `InteractiveTool` from its `interaction()` method. The contract lives in `rusty-bot-durable-tool` and can be implemented without importing Temporal. For example, a tool whose ordinary schema requires an integer `boxes` field can use this approval component:

```rust
use rusty_bot_durable_tool::{ContentBlock, InteractionRequest, InteractiveTool, Preparation,
    PreparationContext, PreparationError, ToolOutput, ToolPreparation};
use serde_json::{Value, json};
use std::time::Duration;

struct OrderApproval;

#[async_trait::async_trait]
impl InteractiveTool for OrderApproval {
    async fn prepare(
        &self,
        arguments: &Value,
        state: Preparation<'_>,
        _: &PreparationContext,
    ) -> Result<ToolPreparation, PreparationError> {
        match state {
            Preparation::Start => {
                let boxes = arguments["boxes"].as_u64().ok_or(PreparationError)?;
                Ok(ToolPreparation::Wait {
                    request: InteractionRequest::new(
                        "order.approval",
                        json!({"question": format!("Place an order for {boxes} boxes?")}),
                        json!({"type": "boolean"}),
                        Duration::from_secs(300),
                    )?,
                    checkpoint: json!({"boxes": boxes}),
                })
            }
            Preparation::Resume { checkpoint, reply } => match reply.as_bool() {
                Some(true) => Ok(ToolPreparation::Ready { arguments: checkpoint.clone() }),
                Some(false) => Ok(ToolPreparation::Complete {
                    output: ToolOutput {
                        content: vec![ContentBlock::text("Order declined; no order was placed.")],
                        details: None,
                        is_error: false,
                    },
                }),
                None => Err(PreparationError),
            },
        }
    }
}
```

For a `PlaceOrder` tool with an `approval: OrderApproval` field, implement `fn interaction(&self) -> Option<&dyn InteractiveTool> { Some(&self.approval) }` in its normal `Tool` implementation. Put the external write in `Tool::execute`, not `prepare`. Register the tool, then configure `Engine::with_agent_runtime(...)` and `Engine::with_admission_limits(...)` before creating new sessions. An interactive registry changes the runtime pin; use compatible clients and workers, and bump the tool version if the form or preparation behavior changes. This does not change existing sessions into interactive ones.

- **`Wait`** saves a display request and a private continuation. You may return another `Wait` after a reply. There is one open interaction at a time, at most four waits per call, and at most 32 per turn. Interactive calls are barriers even in a parallel tool plan. A wait timeout is 1 ms–24 hours, measured from when its preparation starts in the workflow; the turn's own deadline can stop it sooner.
- **`Complete`** saves a normal model-visible observation marked `not_executed`, without admitting an effect. Expiry also produces a not-executed observation. This is distinct from an effect receipt.
- **`Ready`** returns the exact arguments to execute. Schema checks and application policy still apply, and a policy rewrite that would change these arguments is rejected. Bind approved details to the checkpoint as in the example; do not substitute a different order after approval. Once admitted, the existing guarded start/receipt path handles execution and uncertain outcomes.

`prepare` may be retried. Keep it effect-free and reconstruct from its inputs, not process-local state. Display data, reply schemas, and reply bodies are limited to 8 KiB each; the checkpoint is limited to 16 KiB, prepared arguments to 64 KiB, and there are at most eight staged replies per question. Reply schemas can describe scalar JSON and cannot fetch external references. The runtime sends references, not staged bodies or checkpoints, to Temporal. Interaction events carry only IDs, turn position and (on resolution) the outcome; the card is a separate storage read. Storage drops raw continuation data once consumed or the turn ends, retaining the winning reply fingerprint for exact retries. Backups may retain earlier revisions. Do not collect passwords or credentials in a card, and deliberately choose what (if anything) you put from the reply into model-visible output or executed arguments.

For deployment and recovery, see [Operate Temporal workers](operations.md). Use a shared adapter: memory only survives a worker change while the process owning the store remains alive. The interaction checks use a disposable loopback Temporal server, a scripted model, and a temporary artifact; they do not use a real order service.
