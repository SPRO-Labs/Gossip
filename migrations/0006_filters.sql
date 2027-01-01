-- Existing subscriptions retain their unfiltered positions.
ALTER TABLE offsets
    ADD COLUMN kind text NOT NULL DEFAULT '',
    ADD COLUMN capability text NOT NULL DEFAULT '',
    DROP CONSTRAINT offsets_pkey,
    ADD PRIMARY KEY (project,agent,channels,kind,capability);

-- Expose routing columns without building the full JSON envelope to filter it.
CREATE OR REPLACE VIEW envelopes AS SELECT project,channel,seq,
    payload || jsonb_build_object('v',1,'id',seq::text,'seq',seq,'project',project,
    'channel',channel,'sender',sender,'created_at',created_at,'untrusted',true) AS event,
    payload->>'kind' AS kind, payload->>'capability' AS capability
    FROM events;
