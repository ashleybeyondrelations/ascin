-- Keep the live v1 binding and its historical jobs intact.
CREATE TABLE git_sources(
    source_set TEXT NOT NULL REFERENCES source_sets(id),
    role TEXT NOT NULL, branch TEXT NOT NULL,
    PRIMARY KEY(source_set,role)
);
CREATE TABLE job_source_commits(
    job TEXT NOT NULL REFERENCES jobs(id), role TEXT NOT NULL, commit_id TEXT NOT NULL,
    PRIMARY KEY(job,role)
);
INSERT INTO source_sets VALUES ('ascin.build-sources.v2');
INSERT INTO source_members
    SELECT 'ascin.build-sources.v2',role,path,operation FROM source_members
    WHERE source_set='ascin.build-sources.v1';
INSERT INTO git_sources VALUES ('ascin.build-sources.v2','coordination-source','refs/heads/main');
UPDATE receiver_bindings SET source_set='ascin.build-sources.v2'
    WHERE receiver='ascin.coordination' AND job_type='ascin.maintenance.v1'
        AND source_set='ascin.build-sources.v1';
PRAGMA user_version=2;
