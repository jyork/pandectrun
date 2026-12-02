CREATE TABLE workflow_definitions (
    workflow_id TEXT NOT NULL CHECK (workflow_id <> ''),
    version INTEGER NOT NULL CHECK (version > 0),
    name TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (workflow_id, version)
);

CREATE TABLE step_definitions (
    workflow_id TEXT NOT NULL,
    workflow_version INTEGER NOT NULL,
    step_id TEXT NOT NULL CHECK (step_id <> ''),
    step_type TEXT NOT NULL CHECK (step_type <> ''),
    position INTEGER NOT NULL CHECK (position >= 0),
    config JSONB,
    max_attempts INTEGER NOT NULL CHECK (max_attempts >= 0),
    base_delay_ns BIGINT NOT NULL CHECK (base_delay_ns >= 0),
    max_delay_ns BIGINT NOT NULL CHECK (max_delay_ns >= 0),
    CHECK (max_delay_ns = 0 OR base_delay_ns <= max_delay_ns),
    PRIMARY KEY (workflow_id, workflow_version, step_id),
    UNIQUE (workflow_id, workflow_version, position),
    FOREIGN KEY (workflow_id, workflow_version)
        REFERENCES workflow_definitions (workflow_id, version) ON DELETE RESTRICT
);

CREATE TABLE step_dependencies (
    workflow_id TEXT NOT NULL,
    workflow_version INTEGER NOT NULL,
    step_id TEXT NOT NULL,
    depends_on_step_id TEXT NOT NULL,
    position INTEGER NOT NULL CHECK (position >= 0),
    CHECK (step_id <> depends_on_step_id),
    PRIMARY KEY (workflow_id, workflow_version, step_id, depends_on_step_id),
    UNIQUE (workflow_id, workflow_version, step_id, position),
    FOREIGN KEY (workflow_id, workflow_version, step_id)
        REFERENCES step_definitions (workflow_id, workflow_version, step_id) ON DELETE RESTRICT,
    FOREIGN KEY (workflow_id, workflow_version, depends_on_step_id)
        REFERENCES step_definitions (workflow_id, workflow_version, step_id) ON DELETE RESTRICT
);
