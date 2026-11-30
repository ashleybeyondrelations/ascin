INSERT INTO job_types VALUES ('ascin.release.v1');
INSERT INTO job_actions VALUES
    ('ascin.release.v1','release.publish.v1','coordination-source','read'),
    ('ascin.release.v1','release.validate.v1','coordination-source','read');
INSERT INTO receiver_bindings VALUES ('ascin.coordination','ascin.release.v1','ascin.build-sources.v3');
CREATE INDEX release_validation ON calls(json_extract(input,'$.release_id'))
    WHERE tool='release.validate.v1';
PRAGMA user_version=5;
