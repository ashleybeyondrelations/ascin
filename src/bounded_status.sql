-- One replaceable observation per case. Reads do not create calls or packets.
CREATE TABLE IF NOT EXISTS compact_flow_status(
    issue TEXT PRIMARY KEY REFERENCES calls(id),
    job TEXT NOT NULL REFERENCES jobs(id),
    revision TEXT NOT NULL,
    summary TEXT NOT NULL CHECK(length(CAST(summary AS BLOB))<=16384),
    touched_ms INTEGER NOT NULL
);
-- A retired observational payload remains an identity, not an empty outcome.
CREATE TABLE IF NOT EXISTS retired_observations(
    invocation TEXT PRIMARY KEY REFERENCES calls(id),
    attempt TEXT NOT NULL,
    outcome_sha256 TEXT NOT NULL CHECK(length(outcome_sha256)=64),
    retired_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS retired_call_identities(
    id TEXT PRIMARY KEY,tool TEXT NOT NULL,job TEXT,caller TEXT,
    input_sha256 TEXT NOT NULL,state TEXT NOT NULL,retired_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS retired_job_identities(id TEXT PRIMARY KEY,retired_ms INTEGER NOT NULL);
PRAGMA user_version=48;
