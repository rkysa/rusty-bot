# Rusty Bot SDK

Rusty Bot is an embeddable Rust SDK for building AI agents. Your application chooses the model, session storage, tools, and optional workspace. Rusty Bot coordinates model and tool calls, records the conversation, and lets clients reconnect to a running session.

| If you want to… | Start here |
|---|---|
| Run your first durable agent turn | [Installation and first turn](quickstart.md) |
| See everything the SDK supports | [Feature index](features.md) |
| Add tools, a workspace, or reusable skills | [Tools](tools.md), [workspaces](workspaces.md), and [skills](skills.md) |
| Handle long sessions or require proof before accepting an answer | [Context management](context.md) and [reliability middleware](reliability.md) |
| Call models from Rust without running an agent or Temporal | [Standalone providers](providers.md) |
| Maintain an integration with the original local SDK | [Local compatibility](compatibility.md) |

The durable engine uses Temporal for execution and your chosen storage for the transcript. A tool can run without a workspace. An agent with only file access does not need a shell. Optional capabilities are registered by the host; the model cannot install them or grant itself access.

This guide describes the current workspace. The standalone messages and providers are separate libraries; an example using the Temporal engine or a workspace adapter uses crates from the Rusty Bot source checkout. See [installation](quickstart.md) for that distinction.
