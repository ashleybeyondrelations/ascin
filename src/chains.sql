CREATE TABLE chains(id TEXT PRIMARY KEY,definition TEXT NOT NULL);
CREATE TABLE chain_access(chain TEXT REFERENCES chains(id),participant TEXT REFERENCES participants(id),PRIMARY KEY(chain,participant));
CREATE TABLE chain_runs(id TEXT PRIMARY KEY,job TEXT NOT NULL REFERENCES jobs(id),chain TEXT NOT NULL REFERENCES chains(id),owner TEXT NOT NULL,
 input TEXT NOT NULL,bindings TEXT NOT NULL,step INTEGER NOT NULL DEFAULT 0,state TEXT NOT NULL DEFAULT 'ready',current_call TEXT REFERENCES calls(id),outcome TEXT);
CREATE INDEX runnable_chains ON chain_runs(state) WHERE state IN('ready','waiting');
CREATE TABLE step_bindings(invocation TEXT PRIMARY KEY REFERENCES calls(id) DEFERRABLE INITIALLY DEFERRED,
 run TEXT NOT NULL REFERENCES chain_runs(id),step INTEGER NOT NULL,receiver TEXT NOT NULL,job_type TEXT NOT NULL,source_set TEXT NOT NULL,
 path TEXT NOT NULL,commit_id TEXT,source_refs TEXT NOT NULL,UNIQUE(run,step));
CREATE VIEW call_context AS SELECT c.id,c.job,coalesce(s.receiver,j.receiver) AS receiver,coalesce(s.job_type,j.job_type) AS job_type,coalesce(s.source_set,j.source_set) AS source_set
 FROM calls c JOIN jobs j ON j.id=c.job LEFT JOIN step_bindings s ON s.invocation=c.id;
CREATE VIEW call_sources AS
 SELECT c.id,s.path,p.commit_id FROM calls c JOIN jobs j ON j.id=c.job JOIN job_actions a ON a.job_type=j.job_type AND a.tool=c.tool
 JOIN job_tool_sources s ON s.job=c.job AND s.tool=c.tool LEFT JOIN git_sources g ON g.source_set=j.source_set AND g.role=a.role
 LEFT JOIN job_source_commits p ON p.job=j.id AND p.role=a.role
 WHERE (g.branch IS NULL OR p.commit_id IS NOT NULL) AND NOT EXISTS(SELECT 1 FROM step_bindings WHERE invocation=c.id)
 UNION ALL SELECT invocation,path,commit_id FROM step_bindings;
INSERT INTO job_types VALUES ('ascin.build-release.v1');
INSERT INTO job_actions SELECT 'ascin.build-release.v1',tool,role,operation FROM job_actions WHERE job_type='ascin.release.v3' AND tool<>'release.activate.v1';
INSERT INTO job_actions VALUES ('ascin.build-release.v1','coordination.check.v1','coordination-source','read'),
 ('ascin.build-release.v1','coordination.build.v1','coordination-source','read'),('ascin.build-release.v1','agent.provision.v1','coordination-source','read'),
 ('ascin.build-release.v1','source.read.v1','coordination-source','read'),('ascin.build-release.v1','receipt.share.v1','coordination-source','read');
INSERT INTO receiver_bindings VALUES ('ascin.coordination','ascin.build-release.v1','ascin.build-sources.v3');
INSERT INTO agent_roles VALUES ('builder.v1','Builder','Check the pinned candidate, build it offline and publish its exact release manifest.',
 'Return the release publication receipt.','ascin.build-release.v1','ascin.build-sources.v3','sol-6.1-medium.v1');
INSERT INTO agent_actions VALUES ('builder.v1','source.read.v1'),('builder.v1','coordination.build.v1'),('builder.v1','coordination.check.v1'),('builder.v1','release.publish.v1'),('builder.v1','receipt.share.v1');
INSERT INTO role_completion VALUES('builder.v1','release.publish.v1');
INSERT INTO job_actions VALUES ('ascin.build-release.v1','release.check-edit.v1','coordination-source','read');
INSERT INTO agent_roles VALUES ('release-tester.v1','Release Tester','Validate and rehearse the recorded candidate release in a separate test job.','Return the editor regression or rehearsal receipt.','ascin.build-release.v1','ascin.build-sources.v3','sol-6.1-medium.v1');
INSERT INTO agent_actions VALUES ('release-tester.v1','release.check-edit.v1'),('release-tester.v1','release.validate.v1'),('release-tester.v1','migration.rehearse.v1'),('release-tester.v1','receipt.share.v1');
INSERT INTO role_completion VALUES('release-tester.v1','release.check-edit.v1');
PRAGMA user_version=19;