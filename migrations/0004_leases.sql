CREATE SEQUENCE fence;
CREATE TABLE leases (
    project text NOT NULL,
    resource text NOT NULL,
    owner text NOT NULL,
    token bigint NOT NULL DEFAULT nextval('fence'),
    expires_at timestamptz NOT NULL,
    PRIMARY KEY(project,resource),
    FOREIGN KEY(project,owner) REFERENCES agents
);
CREATE INDEX lease_expiry ON leases(expires_at);
