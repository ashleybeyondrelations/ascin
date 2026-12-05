-- An additive outbox: no historical reports or case records are rewritten or backfilled.
CREATE TABLE mediator_log_events (
    id TEXT PRIMARY KEY,
    assignment TEXT NOT NULL,
    phase TEXT NOT NULL,
    body TEXT NOT NULL,
    exported INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX mediator_log_pending ON mediator_log_events(exported);
CREATE INDEX mediator_log_assignment ON mediator_log_events(assignment,phase);
PRAGMA user_version=49;
