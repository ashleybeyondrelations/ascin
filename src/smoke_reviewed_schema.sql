INSERT INTO job_actions VALUES ('ascin.build-release.v1','release.schema.v1','coordination-source','read');
INSERT INTO agent_roles VALUES ('managed-hints-fixture.v1','Managed hints fixture',
    'Open bounded test job contexts on the enrolled target.','Return the actual managed open receipt.',
    'ascin.development.v1','ascin.build-sources.v3','sol-6.1-medium.v1');
INSERT INTO agent_actions VALUES ('managed-hints-fixture.v1','job.open.v1'),('managed-hints-fixture.v1','source.read.v1');
INSERT INTO role_completion VALUES ('managed-hints-fixture.v1','job.open.v1');
PRAGMA user_version=39;
