CREATE TABLE connector_receivers(receiver TEXT PRIMARY KEY,display_name TEXT NOT NULL,serving INTEGER);
CREATE TABLE connector_bindings(receiver TEXT NOT NULL REFERENCES connector_receivers(receiver),revision INTEGER NOT NULL,spec TEXT NOT NULL,
    connected INTEGER NOT NULL DEFAULT 0,reported_site TEXT,confirmation TEXT,revoked INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(receiver,revision));
CREATE TABLE connector_pins(invocation TEXT PRIMARY KEY REFERENCES calls(id),receiver TEXT NOT NULL,revision INTEGER NOT NULL,FOREIGN KEY(receiver,revision) REFERENCES connector_bindings(receiver,revision));
INSERT INTO source_sets VALUES ('ascin.no-sources.v1');
INSERT INTO job_types VALUES ('ascin.monitor.v1');
INSERT INTO job_actions VALUES ('ascin.monitor.v1','monitor.health.v1','',''),('ascin.monitor.v1','monitor.interval.v1','','');
INSERT INTO agent_roles VALUES ('monitor.v1','Monitor','Read health from one enrolled endpoint.','Return a health observation.','ascin.monitor.v1','ascin.no-sources.v1','sol-6.1-medium.v1');
INSERT INTO agent_actions VALUES ('monitor.v1','monitor.health.v1');
INSERT INTO role_completion VALUES ('monitor.v1','monitor.health.v1');
DROP VIEW job_tool_sources;
CREATE VIEW job_tool_sources AS SELECT j.id AS job,a.tool,m.path FROM jobs j JOIN job_actions a ON a.job_type=j.job_type
 JOIN source_members m ON m.source_set=j.source_set AND m.role=a.role AND m.operation=a.operation
 UNION ALL SELECT j.id,a.tool,'' FROM jobs j JOIN job_actions a ON a.job_type=j.job_type WHERE a.role='' AND a.operation='';
PRAGMA user_version=16;