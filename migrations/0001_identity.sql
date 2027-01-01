CREATE EXTENSION IF NOT EXISTS vector;
CREATE TABLE projects (
    project text PRIMARY KEY CHECK (project ~ '^[A-Za-z0-9_-]{1,64}/[A-Za-z0-9_.-]{1,100}$'),
    head bigint NOT NULL DEFAULT 0
);
CREATE TABLE agents (
    project text REFERENCES projects,
    agent text CHECK (agent ~ '^[A-Za-z0-9_-]{1,64}$'),
    token_hash bytea UNIQUE NOT NULL CHECK (length(token_hash)=32),
    channels text[] NOT NULL CHECK (cardinality(channels) BETWEEN 1 AND 32),
    revoked boolean NOT NULL DEFAULT false,
    capabilities text[] NOT NULL DEFAULT '{}',
    seen timestamptz,
    PRIMARY KEY (project, agent)
);
CREATE TABLE audit (
    occurred timestamptz NOT NULL DEFAULT now(),
    project text NOT NULL,
    agent text NOT NULL,
    action text NOT NULL
);
CREATE FUNCTION audit_access() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO audit(project,agent,action) VALUES(NEW.project,NEW.agent,
        CASE WHEN NEW.revoked THEN 'revoked' ELSE 'provisioned' END);
    RETURN NEW;
END $$;
CREATE TRIGGER access_changes AFTER INSERT OR UPDATE OF channels,token_hash,revoked ON agents
FOR EACH ROW EXECUTE FUNCTION audit_access();
