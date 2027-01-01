-- One delivery per destination across every path from a durable root.
-- Ordinary events, including older records, have no root_seq.
CREATE UNIQUE INDEX forwarded_destination
    ON events(project, (payload->>'root_seq'), channel)
    WHERE payload ? 'root_seq';
