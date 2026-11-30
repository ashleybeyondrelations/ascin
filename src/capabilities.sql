CREATE TABLE tool_checks (
    tool TEXT PRIMARY KEY REFERENCES tools(id), input TEXT NOT NULL, expected TEXT NOT NULL
);
INSERT INTO job_types VALUES ('ascin.development.v1');
INSERT INTO job_actions SELECT 'ascin.development.v1',tool,role,operation FROM job_actions WHERE job_type='ascin.maintenance.v3';
INSERT INTO job_actions VALUES ('ascin.development.v1','tool.define.v1','coordination-source','propose'),
    ('ascin.development.v1','tool.publish.v1','coordination-source','read'),
    ('ascin.development.v1','receipt.share.v1','coordination-source','read'),
    ('ascin.testing.v1','tool.check.v1','coordination-source','read');
INSERT INTO receiver_bindings VALUES ('ascin.coordination','ascin.development.v1','ascin.build-sources.v3');
INSERT INTO agent_roles VALUES ('maintainer.v2','Maintainer','Prepare a pinned change and register its tool contract.',
    'Publish the candidate implementation for independent testing.','ascin.development.v1','ascin.build-sources.v3','sol-6.1-medium.v1');
INSERT INTO agent_actions SELECT 'maintainer.v2',tool FROM agent_actions WHERE role='maintainer.v1';
INSERT INTO agent_actions VALUES ('maintainer.v2','tool.define.v1'),('maintainer.v2','tool.publish.v1'),
    ('maintainer.v2','receipt.share.v1'),('tester.v1','tool.check.v1');
INSERT INTO role_completion VALUES ('maintainer.v2','tool.publish.v1');
INSERT INTO job_actions VALUES ('ascin.development.v1','artifact.put.v1','coordination-source','propose'),('ascin.testing.v1','artifact.put.v1','coordination-source','read');
INSERT INTO agent_actions VALUES ('maintainer.v2','artifact.put.v1'),('tester.v1','artifact.put.v1');
CREATE TABLE native_pins(invocation TEXT PRIMARY KEY REFERENCES calls(id),digest TEXT NOT NULL);
INSERT INTO job_types VALUES ('ascin.deployment.v1');
INSERT INTO job_actions SELECT 'ascin.deployment.v1',tool,role,operation FROM job_actions WHERE job_type='ascin.release.v3';
INSERT INTO job_actions VALUES ('ascin.deployment.v1','agent.provision.v1','coordination-source','read'),
('ascin.deployment.v1','release.stage.v1','coordination-source','read'),('ascin.deployment.v1','release.deliver.v1','coordination-source','read');
INSERT INTO receiver_bindings VALUES ('ascin.coordination','ascin.deployment.v1','ascin.build-sources.v3');
INSERT INTO agent_roles VALUES ('deployer.v1','Deployer','Stage validated releases and deliver owner-signed decisions.','Return the activation reference and disconnect.','ascin.deployment.v1','ascin.build-sources.v3','sol-6.1-medium.v1');
INSERT INTO agent_actions VALUES ('deployer.v1','release.stage.v1'),('deployer.v1','release.deliver.v1');
INSERT INTO role_completion VALUES ('deployer.v1','release.deliver.v1');
DELETE FROM agent_actions WHERE role='tester.v1' AND tool IN ('coordination.check.v1','tool.validate.v1');
UPDATE role_completion SET tool='tool.check.v1' WHERE role='tester.v1';
UPDATE agent_roles SET handoff='Return independent evidence from the enrolled check for the candidate revision.' WHERE id='tester.v1';
PRAGMA user_version=13;