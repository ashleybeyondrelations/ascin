INSERT INTO job_types VALUES ('ascin.launcher-release.v1');
INSERT INTO job_actions VALUES
    ('ascin.launcher-release.v1','coordination.check.v1','coordination-source','read'),
    ('ascin.launcher-release.v1','launcher.build.v1','coordination-source','read');
INSERT INTO receiver_bindings VALUES ('ascin.coordination','ascin.launcher-release.v1','ascin.build-sources.v3');
PRAGMA user_version=10;
