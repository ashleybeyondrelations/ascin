CREATE TABLE grant_managers(
    id TEXT PRIMARY KEY, participant TEXT NOT NULL REFERENCES participants(id),
    role TEXT NOT NULL REFERENCES agent_roles(id), receiver TEXT NOT NULL,
    tool TEXT NOT NULL REFERENCES tools(id), active INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE grants(
    id TEXT PRIMARY KEY, recipient TEXT NOT NULL REFERENCES participants(id),
    tool TEXT NOT NULL REFERENCES tools(id), job TEXT REFERENCES jobs(id),
    input TEXT, expires INTEGER, single_use INTEGER NOT NULL,
    issued_by TEXT NOT NULL, authority TEXT REFERENCES grant_managers(id),
    revoked_by TEXT, used_by TEXT REFERENCES calls(id)
);
CREATE INDEX grants_recipient ON grants(recipient,tool);
CREATE TABLE grant_requests(
    id TEXT PRIMARY KEY, recipient TEXT NOT NULL REFERENCES participants(id),
    spec TEXT NOT NULL, decision TEXT, decided_by TEXT
);
CREATE TABLE kinds(kind TEXT NOT NULL,revision INTEGER NOT NULL,schema TEXT NOT NULL,writer_role TEXT NOT NULL REFERENCES agent_roles(id),PRIMARY KEY(kind,revision));
CREATE TABLE kind_defaults(kind TEXT PRIMARY KEY,revision INTEGER NOT NULL,FOREIGN KEY(kind,revision) REFERENCES kinds(kind,revision));
CREATE TABLE instances(id TEXT PRIMARY KEY,kind TEXT NOT NULL,schema_revision INTEGER NOT NULL,revision INTEGER NOT NULL,owner TEXT NOT NULL,fields TEXT NOT NULL,FOREIGN KEY(kind,schema_revision) REFERENCES kinds(kind,revision));
CREATE TABLE cancelled_jobs(job TEXT PRIMARY KEY REFERENCES jobs(id),actor TEXT NOT NULL);
CREATE TABLE call_lifetimes(invocation TEXT PRIMARY KEY REFERENCES calls(id),accepted_ms INTEGER NOT NULL,deadline_ms INTEGER,started_ms INTEGER,ended_ms INTEGER,cancel_requested INTEGER NOT NULL DEFAULT 0);
CREATE INDEX unstarted_deadlines ON call_lifetimes(deadline_ms) WHERE started_ms IS NULL AND deadline_ms IS NOT NULL;
CREATE TRIGGER call_accepted AFTER INSERT ON calls BEGIN
 INSERT INTO call_lifetimes(invocation,accepted_ms) VALUES(new.id,CAST(unixepoch('subsec')*1000 AS INTEGER)); END;
CREATE TRIGGER call_started AFTER UPDATE OF state ON calls WHEN new.state IN('running','remote-running','handoff') BEGIN
 UPDATE call_lifetimes SET started_ms=coalesce(started_ms,CAST(unixepoch('subsec')*1000 AS INTEGER)) WHERE invocation=new.id; END;
CREATE TRIGGER call_ended AFTER UPDATE OF state ON calls WHEN new.state IN('succeeded','interrupted','failed','cancelled','expired') BEGIN
 UPDATE call_lifetimes SET ended_ms=coalesce(ended_ms,CAST(unixepoch('subsec')*1000 AS INTEGER)) WHERE invocation=new.id; END;
PRAGMA user_version=14;