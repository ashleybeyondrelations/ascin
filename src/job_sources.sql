-- Job-specific SourceSet IDs use a reserved prefix outside the shared SourceSet registration alphabet.
CREATE VIEW job_source_sets AS SELECT id AS job, 'job:' || id AS source_set FROM jobs;
INSERT INTO source_sets SELECT source_set FROM job_source_sets;
CREATE TRIGGER create_job_source_set AFTER INSERT ON jobs BEGIN
    INSERT INTO source_sets SELECT source_set FROM job_source_sets WHERE job=NEW.id;
END;
-- Scratch names point to durable write invocations. Clearing names preserves evidence.
CREATE TABLE job_scratch(
    source_set TEXT NOT NULL REFERENCES source_sets(id),
    name TEXT NOT NULL,
    invocation TEXT NOT NULL REFERENCES calls(id),
    PRIMARY KEY(source_set,name)
);
INSERT INTO job_actions SELECT 'ascin.case.v1',id,'','' FROM tools
 WHERE id IN ('scratch.write.v1','scratch.read.v1','scratch.clear.v1');
PRAGMA user_version=28;
