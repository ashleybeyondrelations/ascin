INSERT INTO job_types VALUES ('ascin_maintenance_batch');
INSERT INTO receiver_bindings VALUES ('ascin.coordination','ascin_maintenance_batch','ascin.build-sources.v3');
INSERT INTO job_actions
    SELECT 'ascin_maintenance_batch',tool,role,operation FROM job_actions WHERE job_type='ascin.build-release.v1';
INSERT INTO job_actions VALUES ('ascin_maintenance_batch','case.check.v1','coordination-source','read');

CREATE TABLE batch_drafts (
    job TEXT PRIMARY KEY REFERENCES jobs(id),
    revision INTEGER NOT NULL DEFAULT 0,
    attempt TEXT UNIQUE REFERENCES production_batches(id)
);
CREATE TABLE batch_placements (
    issue TEXT NOT NULL REFERENCES production_eligibility(issue),
    job TEXT NOT NULL REFERENCES batch_drafts(job),
    revision INTEGER NOT NULL,
    removed_revision INTEGER,
    PRIMARY KEY(job, issue, revision),
    UNIQUE(job, revision)
);
CREATE UNIQUE INDEX placed_batch_member ON batch_placements(issue) WHERE removed_revision IS NULL;
CREATE TABLE batch_deferrals (
    job TEXT NOT NULL REFERENCES batch_drafts(job),
    revision INTEGER NOT NULL,
    issue TEXT NOT NULL REFERENCES production_eligibility(issue),
    reason TEXT NOT NULL,
    next_owner TEXT NOT NULL,
    PRIMARY KEY(job, revision, issue)
);
CREATE TABLE batch_units (
    parent TEXT NOT NULL REFERENCES production_eligibility(issue),
    issue TEXT PRIMARY KEY REFERENCES production_eligibility(issue),
    scope TEXT NOT NULL,
    dependencies TEXT NOT NULL
);
CREATE TABLE job_release_manifests (
    job TEXT NOT NULL REFERENCES jobs(id),
    revision TEXT NOT NULL,
    release TEXT NOT NULL REFERENCES calls(id),
    sha256 TEXT NOT NULL,
    PRIMARY KEY(job, revision)
);
PRAGMA user_version=35;
