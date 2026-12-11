# Sandbox tools design

Implemented in `rusty-bot-sandbox-tools`: the seven tools use only the caller's
workspace Sandbox. Rich reads, structured search, directory creation, keyed writes,
and execution are adapter capabilities with explicit unsupported defaults; no tool
assumes a host filesystem or executable. Legacy formatting and matching algorithms
are copied while backend adapters own path scope, pagination, process lifecycle,
and spill storage. Results retain known error status and structured details.
Unknown side effects stop the turn; backend idempotency is required, not provided
by the tool layer. Tests use deterministic in-memory adapters and do not contact
services. See the sandbox-tools README for registration and explicit resource bounds.
