-- Store just the metadata used by list(). Generated fields stay consistent with
-- writes from older application binaries as well as the current adapter.
ALTER TABLE rusty_bot_sessions
    ADD COLUMN IF NOT EXISTS list_namespace TEXT COLLATE "C"
        GENERATED ALWAYS AS (document #>> '{config,namespace}') STORED,
    ADD COLUMN IF NOT EXISTS list_task_queue TEXT COLLATE "C"
        GENERATED ALWAYS AS (document #>> '{config,task_queue}') STORED,
    ADD COLUMN IF NOT EXISTS list_model TEXT
        GENERATED ALWAYS AS (document #>> '{config,model}') STORED,
    ADD COLUMN IF NOT EXISTS list_closed BOOLEAN
        GENERATED ALWAYS AS ((document ->> 'closed')::boolean) STORED,
    ADD COLUMN IF NOT EXISTS list_has_owner BOOLEAN
        GENERATED ALWAYS AS ((document ->> 'owner_run') IS NOT NULL) STORED,
    ADD COLUMN IF NOT EXISTS list_last_turn TEXT
        GENERATED ALWAYS AS (document #>> '{turns,-1,id}') STORED,
    ADD COLUMN IF NOT EXISTS list_branch JSONB
        GENERATED ALWAYS AS (NULLIF(document -> 'branch', 'null'::jsonb)) STORED;

CREATE INDEX rusty_bot_session_list_idx
    ON rusty_bot_sessions (list_namespace, list_task_queue, id COLLATE "C");
