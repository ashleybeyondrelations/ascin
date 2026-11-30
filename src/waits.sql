CREATE TABLE invocation_waits (
    id TEXT PRIMARY KEY, owner TEXT NOT NULL, job TEXT NOT NULL REFERENCES jobs(id),
    dependency TEXT NOT NULL REFERENCES calls(id), policy TEXT NOT NULL,
    lease_until_ms INTEGER NOT NULL, state TEXT NOT NULL DEFAULT 'held',
    continuation TEXT REFERENCES calls(id)
);
CREATE INDEX wait_expiry ON invocation_waits(state,lease_until_ms);
CREATE TABLE assignment_wait_options(
 assignment TEXT PRIMARY KEY REFERENCES assignments(invocation), spec TEXT NOT NULL
);
PRAGMA user_version=22;
