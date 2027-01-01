ALTER TABLE projects ADD COLUMN pruned_through bigint NOT NULL DEFAULT 0;
CREATE INDEX event_age ON events(created_at,seq);
CREATE INDEX memory_age ON memories(expires_at) WHERE expires_at IS NOT NULL;
CREATE INDEX audit_age ON audit(occurred);
ALTER TABLE offsets ADD COLUMN updated_at timestamptz NOT NULL DEFAULT now();
