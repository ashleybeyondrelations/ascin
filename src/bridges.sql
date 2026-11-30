CREATE TABLE hub_identity(id TEXT PRIMARY KEY);
INSERT INTO hub_identity VALUES(lower(hex(randomblob(16))));
CREATE TABLE bridges(id TEXT PRIMARY KEY,peer TEXT NOT NULL,job TEXT NOT NULL REFERENCES jobs(id),topic TEXT NOT NULL,pointer TEXT NOT NULL,
 token_sha256 TEXT NOT NULL UNIQUE,transitions INTEGER NOT NULL,may_forward INTEGER NOT NULL,may_delegate INTEGER NOT NULL,
 ttl INTEGER NOT NULL,cursor INTEGER NOT NULL,last_value TEXT);
CREATE TABLE bridge_offers(id TEXT PRIMARY KEY,bridge TEXT NOT NULL REFERENCES bridges(id),envelope TEXT NOT NULL,acked INTEGER NOT NULL DEFAULT 0);
CREATE INDEX bridge_pending ON bridge_offers(bridge,acked);
CREATE TABLE imports(job TEXT NOT NULL REFERENCES jobs(id),packet TEXT NOT NULL,origin TEXT NOT NULL,origin_job TEXT NOT NULL,origin_id TEXT NOT NULL,
 envelope TEXT NOT NULL,bridge TEXT NOT NULL REFERENCES bridges(id),PRIMARY KEY(job,packet),UNIQUE(job,origin,origin_job,origin_id));
CREATE TABLE migration_previews(id TEXT PRIMARY KEY,owner TEXT NOT NULL,digest TEXT NOT NULL,document TEXT NOT NULL,outcome TEXT);
CREATE TABLE kind_readiness(kind TEXT NOT NULL,revision INTEGER NOT NULL,policy TEXT NOT NULL,PRIMARY KEY(kind,revision),FOREIGN KEY(kind,revision) REFERENCES kinds(kind,revision));
CREATE TABLE outgoing_transfers(link TEXT REFERENCES bridges(id),id TEXT,envelope TEXT NOT NULL,ack TEXT,PRIMARY KEY(link,id));
CREATE TABLE incoming_transfers(link TEXT REFERENCES bridges(id),id TEXT,reference TEXT NOT NULL UNIQUE,envelope TEXT NOT NULL,complete INTEGER NOT NULL,retained INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(link,id));
INSERT INTO job_actions VALUES ('ascin.monitor.v1','artifact.put.v1','',''),('ascin.monitor.v1','artifact.read.v1','','');
INSERT INTO agent_actions VALUES ('monitor.v1','artifact.read.v1');
PRAGMA user_version=18;