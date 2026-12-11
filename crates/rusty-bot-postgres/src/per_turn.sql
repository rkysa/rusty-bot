-- The existing sessions row is the lock and ID reservation for both layouts.
-- No existing session is copied or converted by this migration.
-- Keep canonical JSON number spelling for exact decoding and page sizing;
-- JSONB can turn a provider's floating-point Value into an integer Value.
CREATE TABLE IF NOT EXISTS rusty_bot_session_initial_v1 (
    session_id TEXT PRIMARY KEY REFERENCES rusty_bot_sessions(id) ON DELETE CASCADE,
    history JSON NOT NULL CHECK (jsonb_typeof(history::jsonb) = 'object')
);

CREATE TABLE IF NOT EXISTS rusty_bot_session_turns_v1 (
    session_id TEXT NOT NULL REFERENCES rusty_bot_sessions(id) ON DELETE CASCADE,
    turn_id BIGINT NOT NULL CHECK (turn_id > 0),
    request_key BYTEA,
    successful BOOLEAN NOT NULL,
    settled BOOLEAN NOT NULL CHECK (NOT successful OR settled),
    document JSON NOT NULL CHECK (jsonb_typeof(document::jsonb) = 'object'),
    PRIMARY KEY (session_id, turn_id)
);
CREATE INDEX IF NOT EXISTS rusty_bot_session_turn_request_v1_idx
    ON rusty_bot_session_turns_v1 (session_id, request_key) WHERE request_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS rusty_bot_session_turn_success_v1_idx
    ON rusty_bot_session_turns_v1 (session_id, turn_id) WHERE successful;

CREATE TABLE IF NOT EXISTS rusty_bot_session_retired_v1 (
    session_id TEXT NOT NULL REFERENCES rusty_bot_sessions(id) ON DELETE CASCADE,
    ordinal BIGINT NOT NULL CHECK (ordinal > 0),
    run_id TEXT NOT NULL,
    PRIMARY KEY (session_id, ordinal),
    UNIQUE (session_id, run_id)
);

-- Only initial history and successful, sealed turns contribute prior call IDs.
-- Index fixed-width digests, then compare original bytes for exact equality.
CREATE TABLE IF NOT EXISTS rusty_bot_session_call_ids_v1 (
    session_id TEXT NOT NULL REFERENCES rusty_bot_sessions(id) ON DELETE CASCADE,
    turn_id BIGINT NOT NULL CHECK (turn_id >= 0),
    ordinal BIGINT NOT NULL CHECK (ordinal >= 0),
    call_id BYTEA NOT NULL,
    call_hash BYTEA GENERATED ALWAYS AS (sha256(call_id)) STORED,
    PRIMARY KEY (session_id, turn_id, ordinal)
);
CREATE INDEX IF NOT EXISTS rusty_bot_session_call_lookup_v1_idx
    ON rusty_bot_session_call_ids_v1 (session_id, call_hash, turn_id);

-- Metadata-only lookahead. Initial entries and canonical steps/finals remain
-- in their original row; only synthetic display entries have an inline body.
CREATE TABLE IF NOT EXISTS rusty_bot_session_history_v1 (
    session_id TEXT NOT NULL REFERENCES rusty_bot_sessions(id) ON DELETE CASCADE,
    turn_id BIGINT NOT NULL CHECK (turn_id >= 0),
    entry_index INTEGER NOT NULL CHECK (entry_index >= 0),
    entry_id TEXT NOT NULL,
    byte_len BIGINT NOT NULL CHECK (byte_len > 0),
    inline_entry JSON CHECK (jsonb_typeof(inline_entry::jsonb) = 'object'),
    PRIMARY KEY (session_id, turn_id, entry_index)
);
