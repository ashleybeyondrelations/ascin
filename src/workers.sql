CREATE TABLE worker_pools(receiver TEXT NOT NULL,tool TEXT NOT NULL REFERENCES tools(id),PRIMARY KEY(receiver,tool));
CREATE TABLE workers(id TEXT PRIMARY KEY,receiver TEXT NOT NULL,tool TEXT NOT NULL,token_sha256 TEXT NOT NULL UNIQUE,
 slots INTEGER NOT NULL,available_until INTEGER NOT NULL DEFAULT 0,enabled INTEGER NOT NULL DEFAULT 1,
 FOREIGN KEY(receiver,tool) REFERENCES worker_pools(receiver,tool));
CREATE TABLE worker_ready(worker TEXT REFERENCES workers(id),revision TEXT REFERENCES tool_revisions(id),PRIMARY KEY(worker,revision));
CREATE TABLE pool_calls(invocation TEXT PRIMARY KEY REFERENCES calls(id),receiver TEXT NOT NULL);
CREATE TABLE worker_claims(worker TEXT REFERENCES workers(id),request TEXT NOT NULL,invocation TEXT NOT NULL REFERENCES calls(id),
 lease_until INTEGER NOT NULL,ended INTEGER NOT NULL DEFAULT 0,result TEXT,bytes INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(worker,request));
CREATE UNIQUE INDEX one_live_worker_claim ON worker_claims(invocation) WHERE ended=0;
CREATE INDEX available_work ON calls(state,tool_revision);
PRAGMA user_version=17;