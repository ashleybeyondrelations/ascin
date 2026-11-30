INSERT INTO job_types VALUES ('ascin.release.v2');
INSERT INTO job_actions SELECT 'ascin.release.v2',tool,role,operation
    FROM job_actions WHERE job_type='ascin.release.v1';
INSERT INTO job_actions VALUES
    ('ascin.release.v2','migration.rehearse.v1','coordination-source','read');
INSERT INTO receiver_bindings VALUES ('ascin.coordination','ascin.release.v2','ascin.build-sources.v3');
CREATE INDEX migration_rehearsal ON calls(json_extract(input,'$.release_id'))
    WHERE tool='migration.rehearse.v1';
PRAGMA user_version=6;
