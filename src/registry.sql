ALTER TABLE grant_managers ADD COLUMN input TEXT;
CREATE TABLE queue_defaults(tool TEXT PRIMARY KEY REFERENCES tools(id),default_start_ms INTEGER NOT NULL CHECK(default_start_ms BETWEEN 1 AND 2147483647));
ALTER TABLE call_lifetimes ADD COLUMN requested_ms INTEGER;
UPDATE call_lifetimes SET requested_ms=deadline_ms WHERE deadline_ms IS NOT NULL;
CREATE TRIGGER contract_deadline AFTER INSERT ON call_lifetimes BEGIN
 UPDATE call_lifetimes SET deadline_ms=new.accepted_ms+(SELECT d.default_start_ms FROM calls c JOIN queue_defaults d ON d.tool=c.tool WHERE c.id=new.invocation) WHERE invocation=new.invocation;
END;
CREATE TABLE connector_sources(source_set TEXT REFERENCES source_sets(id),role TEXT,kind TEXT NOT NULL,receiver TEXT NOT NULL,tool TEXT NOT NULL,input TEXT NOT NULL, PRIMARY KEY(source_set,role),FOREIGN KEY(receiver,tool) REFERENCES receiver_operations(receiver,tool));
CREATE TABLE shared_sources(receiver TEXT,job_type TEXT,source_set TEXT REFERENCES source_sets(id),PRIMARY KEY(receiver,job_type,source_set),FOREIGN KEY(receiver,job_type) REFERENCES receiver_bindings(receiver,job_type));
CREATE TABLE job_shared_sources(job TEXT REFERENCES jobs(id),source_set TEXT REFERENCES source_sets(id),PRIMARY KEY(job,source_set));
CREATE TRIGGER bind_job_sources AFTER INSERT ON jobs BEGIN
 INSERT INTO job_shared_sources SELECT new.id,source_set FROM shared_sources WHERE receiver=new.receiver AND job_type=new.job_type;
END;
CREATE TABLE source_queries(invocation TEXT PRIMARY KEY REFERENCES calls(id),source_set TEXT NOT NULL,role TEXT NOT NULL, FOREIGN KEY(source_set,role) REFERENCES connector_sources(source_set,role));
INSERT INTO job_actions VALUES('ascin.development.v1','registry.register.v1','coordination-source','read');
CREATE TRIGGER expose_source_query AFTER INSERT ON shared_sources BEGIN
 INSERT OR IGNORE INTO job_actions VALUES(new.job_type,'source.query.v1','','');
END;
CREATE TABLE shared_git_pins(job TEXT,source_set TEXT,role TEXT,commit_id TEXT NOT NULL,PRIMARY KEY(job,source_set,role),FOREIGN KEY(job,source_set) REFERENCES job_shared_sources(job,source_set));
CREATE VIEW resolved_source_queries AS SELECT q.invocation,s.* FROM source_queries q JOIN connector_sources s USING(source_set,role);
ALTER TABLE incoming_transfers ADD COLUMN released INTEGER NOT NULL DEFAULT 0;
ALTER TABLE incoming_transfers ADD COLUMN cached INTEGER NOT NULL DEFAULT 0;
CREATE TABLE transfer_blobs(sha256 TEXT PRIMARY KEY CHECK(length(sha256)=64 AND sha256 NOT GLOB '*[^0-9a-f]*'),size INTEGER NOT NULL);
CREATE TABLE transfer_exports(link TEXT REFERENCES bridges(id),id TEXT,envelope TEXT NOT NULL, PRIMARY KEY(link,id));
CREATE TABLE transfer_pulls(link TEXT REFERENCES bridges(id),id TEXT,export TEXT NOT NULL,expires INTEGER NOT NULL, PRIMARY KEY(link,id));
CREATE INDEX incoming_digest ON incoming_transfers(json_extract(envelope,'$.sha256')) WHERE complete AND NOT released;
CREATE INDEX outgoing_digest ON outgoing_transfers(json_extract(envelope,'$.sha256'));
CREATE INDEX export_digest ON transfer_exports(json_extract(envelope,'$.sha256'));
CREATE VIEW live_transfer_blobs AS
 SELECT b.sha256 FROM transfer_blobs b WHERE EXISTS(
    SELECT 1 FROM incoming_transfers i WHERE i.complete AND i.cached AND NOT i.released
    AND json_extract(i.envelope,'$.sha256')=b.sha256 AND (i.retained OR json_extract(i.envelope,'$.expires')>unixepoch()))
 OR EXISTS(SELECT 1 FROM outgoing_transfers t WHERE json_extract(t.envelope,'$.sha256')=b.sha256 AND json_extract(t.envelope,'$.expires')>unixepoch())
 OR EXISTS(SELECT 1 FROM transfer_exports t WHERE json_extract(t.envelope,'$.sha256')=b.sha256 AND json_extract(t.envelope,'$.expires')>unixepoch());
CREATE TABLE provider_waits(invocation TEXT PRIMARY KEY REFERENCES invocation_waits(id), assignment TEXT NOT NULL REFERENCES assignments(invocation),call_id TEXT NOT NULL,UNIQUE(assignment,call_id));
CREATE VIEW recoverable_sessions AS SELECT p.assignment,p.invocation,p.call_id,a.session FROM provider_waits p
 JOIN invocation_waits w ON w.id=p.invocation JOIN assignments a ON a.invocation=p.assignment
 WHERE w.state='held' AND w.lease_until_ms>unixepoch('subsec')*1000 AND a.session IS NOT NULL;
PRAGMA user_version=25;
