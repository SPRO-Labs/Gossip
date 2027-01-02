CREATE TABLE admin_account (
    id boolean PRIMARY KEY DEFAULT true CHECK (id),
    password_hash text NOT NULL,
    must_change boolean NOT NULL DEFAULT true,
    bootstrap_proof bytea
);
CREATE TABLE admin_sessions (
    digest bytea PRIMARY KEY,
    csrf bytea NOT NULL,
    expires_at timestamptz NOT NULL
);
CREATE TABLE admin_audit (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    occurred timestamptz NOT NULL DEFAULT now(),
    action text NOT NULL
);
