INSERT INTO job_types VALUES ('ascin.release.v3');
INSERT INTO job_actions SELECT 'ascin.release.v3',tool,role,operation
    FROM job_actions WHERE job_type='ascin.release.v2';
INSERT INTO job_actions VALUES
    ('ascin.release.v3','release.activate.v1','coordination-source','read');
INSERT INTO receiver_bindings VALUES ('ascin.coordination','ascin.release.v3','ascin.build-sources.v3');
CREATE TABLE rollout_gate (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    invocation TEXT NOT NULL REFERENCES calls(id),
    active TEXT NOT NULL,
    closed_unix_ms INTEGER NOT NULL
);
PRAGMA user_version=7;
