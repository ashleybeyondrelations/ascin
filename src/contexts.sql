CREATE TABLE assignment_context (
    assignment TEXT PRIMARY KEY REFERENCES assignments(invocation),
    job TEXT NOT NULL REFERENCES jobs(id)
);
INSERT INTO job_actions SELECT DISTINCT r.job_type,t.id,'coordination-source','read'
 FROM agent_roles r CROSS JOIN tools t
 WHERE r.id IN ('maintainer.v2','tester.v1','builder.v1','release-tester.v1','deployer.v1')
 AND t.id IN ('job.open.v1','receipt.inspect.v1');
INSERT INTO agent_actions SELECT r.id,t.id FROM agent_roles r CROSS JOIN tools t
 WHERE r.id IN ('maintainer.v2','tester.v1','builder.v1','release-tester.v1','deployer.v1')
 AND t.id IN ('job.open.v1','receipt.inspect.v1');
PRAGMA user_version=20;
