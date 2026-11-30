CREATE TABLE participants (
    id TEXT PRIMARY KEY, token_sha256 TEXT NOT NULL UNIQUE,
    role TEXT NOT NULL REFERENCES agent_roles(id), receiver TEXT NOT NULL
);
ALTER TABLE jobs ADD COLUMN owner TEXT REFERENCES participants(id);
ALTER TABLE calls ADD COLUMN caller TEXT;
CREATE TABLE handoffs (
    invocation TEXT NOT NULL REFERENCES calls(id), recipient TEXT NOT NULL REFERENCES participants(id),
    PRIMARY KEY(invocation,recipient)
);
INSERT INTO job_types VALUES ('ascin.testing.v1');
INSERT INTO job_actions VALUES
    ('ascin.testing.v1','agent.provision.v1','coordination-source','read'),
    ('ascin.testing.v1','source.read.v1','coordination-source','read'),
    ('ascin.testing.v1','coordination.check.v1','coordination-source','read'),
    ('ascin.testing.v1','tool.validate.v1','coordination-source','read');
INSERT INTO receiver_bindings VALUES ('ascin.coordination','ascin.testing.v1','ascin.build-sources.v3');
INSERT INTO agent_roles VALUES ('tester.v1','Tester','Inspect a handed-off candidate and run independent checks.',
    'Return a successful check receipt for the pinned candidate.','ascin.testing.v1','ascin.build-sources.v3','sol-6.1-medium.v1');
INSERT INTO agent_actions VALUES ('tester.v1','source.read.v1'),('tester.v1','coordination.check.v1'),('tester.v1','tool.validate.v1');
INSERT INTO role_completion VALUES ('tester.v1','coordination.check.v1');
PRAGMA user_version=12;
