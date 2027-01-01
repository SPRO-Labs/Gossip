CREATE TABLE memories (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    project text NOT NULL,
    author text NOT NULL,
    kind text NOT NULL,
    content text NOT NULL,
    refs jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz,
    superseded_by bigint,
    terms tsvector GENERATED ALWAYS AS (to_tsvector('simple',content)) STORED,
    embedding vector,
    model text,
    dimensions int,
    attempts int NOT NULL DEFAULT 0,
    retry_at timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (project,author) REFERENCES agents,
    UNIQUE(project,id),
    FOREIGN KEY (project,superseded_by) REFERENCES memories(project,id) ON DELETE SET NULL (superseded_by),
    CHECK (embedding IS NULL OR vector_dims(embedding)=dimensions)
);
CREATE INDEX memory_terms ON memories USING gin(terms);
CREATE INDEX memory_scope ON memories(project,id DESC);
CREATE INDEX memory_work ON memories(retry_at,id) WHERE superseded_by IS NULL;
CREATE VIEW active_memory AS SELECT *,
    jsonb_build_object('id',id,'project',project,'author',author,'kind',kind,'text',content,
      'refs',refs,'created_at',created_at,'expires_at',expires_at,'verification','unverified',
      'untrusted',true,'superseded_by',superseded_by) AS item
    FROM memories WHERE superseded_by IS NULL AND (expires_at IS NULL OR expires_at>now());
