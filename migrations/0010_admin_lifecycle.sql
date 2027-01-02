ALTER TABLE projects ADD COLUMN display_name text CHECK (length(display_name) BETWEEN 1 AND 120);
ALTER TABLE projects ADD COLUMN archived boolean NOT NULL DEFAULT false;
ALTER TABLE agents ADD COLUMN removed boolean NOT NULL DEFAULT false;
ALTER TABLE agents ADD CONSTRAINT removed_agents_revoked CHECK (NOT removed OR revoked);
ALTER TABLE admin_audit ADD COLUMN project text;
ALTER TABLE admin_audit ADD COLUMN agent text;
CREATE TABLE admin_settings (
    id boolean PRIMARY KEY DEFAULT true CHECK (id),
    config jsonb NOT NULL
);
