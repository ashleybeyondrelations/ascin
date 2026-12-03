INSERT INTO job_actions VALUES ('ascin_maintenance_batch','release.publish.v2','coordination-source','read');
CREATE TABLE batch_followup_groups (
    id TEXT PRIMARY KEY,
    parent TEXT NOT NULL REFERENCES calls(id),
    dispatcher TEXT NOT NULL,
    kind TEXT NOT NULL,
    details TEXT NOT NULL,
    completed INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE batch_followup_children (
    group_id TEXT NOT NULL REFERENCES batch_followup_groups(id),
    child TEXT PRIMARY KEY REFERENCES calls(id),
    position INTEGER NOT NULL,
    scope TEXT NOT NULL,
    dependencies TEXT NOT NULL,
    UNIQUE(group_id,position)
);
PRAGMA user_version=40;
