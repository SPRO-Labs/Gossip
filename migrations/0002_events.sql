CREATE TABLE events (
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    project text NOT NULL,
    sender text NOT NULL,
    channel text NOT NULL,
    idem text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY(project,sender) REFERENCES agents,
    UNIQUE(project,sender,idem)
);
CREATE INDEX event_scope ON events(project,seq);
CREATE VIEW envelopes AS SELECT project,channel,seq,
    payload || jsonb_build_object('v',1,'id',seq::text,'seq',seq,'project',project,
    'channel',channel,'sender',sender,'created_at',created_at,'untrusted',true) AS event
    FROM events;
CREATE TABLE offsets (
    project text NOT NULL,
    agent text NOT NULL,
    channels text[] NOT NULL,
    cursor bigint NOT NULL,
    PRIMARY KEY(project,agent,channels),
    FOREIGN KEY(project,agent) REFERENCES agents
);
