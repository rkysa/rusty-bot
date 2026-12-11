# Feature index

This lists the capabilities in the current Rusty Bot source. Each row links to the corresponding guide. Optional features are installed by the host application; see each guide for setup and compatibility requirements.

| Feature | Guide |
|---|---|
| Durable agent sessions | [Start, resume, and close](sessions.md#session-lifecycle) |
| Session listing, history, and branching | [List and branch](sessions.md#list-page-import-and-branch) |
| Pluggable session storage | [Choose a store](sessions.md#choose-a-session-store) |
| Worker restart and recovery | [Worker loss and uncertain effects](operations.md#recovery-and-uncertain-effects) |
| Cancellation and deadlines | [Stop a turn](turns.md#cancel-or-set-a-deadline) |
| Workflow rollover and upgrades | [Rollover and replay](operations.md#rollover-and-safe-upgrades) |
| Temporal connections | [Connect securely](operations.md#connect-to-temporal) |
| Reconnectable progress | [Build a reconnecting client](turns.md#reconnect-to-progress) |
| Durable tool interactions | [Ask and resume before an effect](interactions.md) |
| Large inputs and results | [Storage-backed payloads](turns.md#large-inputs-and-results) |
| Long-conversation context | [Budgeting and compaction](context.md#choose-a-context-policy) |
| Project instructions and templates | [Project instructions](context.md#add-project-instructions), [prompt templates](messages.md#render-reusable-prompts) |
| Runtime hooks | [Install runtime hooks](reliability.md#runtime-hooks) |
| Reliability middleware | [Middleware boundaries](reliability.md#reliability-middleware) |
| Evidence-based completion | [Require verification](reliability.md#require-evidence-before-completion) |
| Run limits and repair | [Bound work and repair](reliability.md#limits-and-bounded-repair) |
| Provider retries and fallback | [Transport retries](providers.md#retries-and-timeouts), [runtime recovery and fallback](reliability.md#model-recovery-and-fallback) |
| Provider diagnostics | [Observe errors and attempts](providers.md#diagnostics-and-observation) |
| Custom tools and authorization | [Implement a tool](tools.md#define-a-tool), [authorize calls](tools.md#authorize-before-executing) |
| Parallel tools and ordered results | [Schedule independent tools](tools.md#run-independent-tools-in-parallel) |
| Deferred tool discovery and MCP | [Deferred tools](tools.md#defer-tools-until-needed), [MCP adapter](tools.md#connect-allowlisted-mcp-tools) |
| Multimodal turns | [Text and images](turns.md#send-text-and-images) |
| Structured and typed answers | [Typed turns](turns.md#request-a-typed-answer), [standalone parsers](messages.md#parse-a-completed-answer) |
| Workspace backends | [Choose and attach a backend](workspaces.md#choose-a-workspace) |
| Built-in file and shell tools | [Tool reference](workspaces.md#built-in-tools) |
| Streaming object and artifact I/O | [Page, stream, and publish](objects.md) |
| Isolated JavaScript eval | [Using and extending eval](eval.md) |
| Portable skill bundles | [Catalog sources and revision pins](skills.md#register-and-retain-a-catalog) |
| Skill discovery and execution | [Tool actions](skills.md#skills-tool-actions), [runners](skills.md#run-the-same-module-three-ways) |
| Standalone messages and streaming | [Rich history and stream contract](messages.md#model-messages-and-streams) |
| Standalone model providers | [Provider adapters and controls](providers.md#choose-a-provider) |
| Prompt caching and tokens | [Cache settings and token counts](providers.md#prompt-caching-and-token-accounting) |
| Native batch jobs and embeddings | [Batch and embedding APIs](batch-embeddings.md) |
| Local compatibility SDK and CLI | [Local integration and CLI](compatibility.md) |
