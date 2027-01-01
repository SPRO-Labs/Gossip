ALTER TABLE memories ADD COLUMN conflicts_with bigint,
    ADD FOREIGN KEY (project,conflicts_with) REFERENCES memories(project,id)
        ON DELETE SET NULL (conflicts_with),
    ADD CHECK (conflicts_with < id);
CREATE INDEX reported_conflicts ON memories(project,conflicts_with,id DESC)
    WHERE conflicts_with IS NOT NULL;

-- Keep only the attribution and replacement pointer after the old text is pruned.
CREATE TABLE memory_replacements (
    project text NOT NULL,
    old_id bigint NOT NULL,
    author text NOT NULL,
    replacement bigint NOT NULL,
    PRIMARY KEY (project,old_id),
    FOREIGN KEY (project,replacement) REFERENCES memories(project,id) ON DELETE CASCADE
);
CREATE INDEX replacement_target ON memory_replacements(project,replacement);
INSERT INTO memory_replacements
    SELECT project,id,author,superseded_by FROM memories WHERE superseded_by IS NOT NULL;

-- Preserve column order for the original view. Present one explicit report
-- per hit, preferring its own report, then the newest active incoming one.
CREATE OR REPLACE VIEW active_memory AS
SELECT m.id,m.project,m.author,m.kind,m.content,m.refs,m.created_at,m.expires_at,
    m.superseded_by,m.terms,m.embedding,m.model,m.dimensions,m.attempts,m.retry_at,
    jsonb_build_object('id',m.id,'project',m.project,'author',m.author,'kind',m.kind,
        'text',m.content,'refs',m.refs,'created_at',m.created_at,'expires_at',m.expires_at,
        'verification','unverified','untrusted',true,'superseded',false,'superseded_by',NULL)
    || coalesce(
        (SELECT jsonb_build_object('conflict',true,'report_id',m.id,
            'reported_by',m.author,'target_id',t.id)
         FROM memories t WHERE t.project=m.project AND t.id=m.conflicts_with
            AND t.superseded_by IS NULL AND (t.expires_at IS NULL OR t.expires_at>now())),
        (SELECT jsonb_build_object('conflict',true,'report_id',r.id,
            'reported_by',r.author,'target_id',m.id)
         FROM memories r WHERE r.project=m.project AND r.conflicts_with=m.id
            AND r.superseded_by IS NULL AND (r.expires_at IS NULL OR r.expires_at>now())
         ORDER BY r.id DESC LIMIT 1),
        '{"conflict":false}'::jsonb) AS item
FROM memories m WHERE m.superseded_by IS NULL AND (m.expires_at IS NULL OR m.expires_at>now());
