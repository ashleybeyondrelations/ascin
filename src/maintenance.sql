-- Versioned bootstrap definitions. The checkout path is supplied once by enrollment.
CREATE TABLE source_sets(id TEXT PRIMARY KEY NOT NULL);
CREATE TABLE source_members(
    source_set TEXT NOT NULL REFERENCES source_sets(id),
    role TEXT NOT NULL, path TEXT NOT NULL, operation TEXT NOT NULL,
    PRIMARY KEY(source_set, role, operation)
);
CREATE TABLE job_types(id TEXT PRIMARY KEY NOT NULL);
CREATE TABLE job_actions(
    job_type TEXT NOT NULL REFERENCES job_types(id),
    tool TEXT NOT NULL REFERENCES tools(id),
    role TEXT NOT NULL, operation TEXT NOT NULL,
    PRIMARY KEY(job_type, tool)
);
CREATE TABLE receiver_bindings(
    receiver TEXT NOT NULL, job_type TEXT NOT NULL REFERENCES job_types(id),
    source_set TEXT NOT NULL REFERENCES source_sets(id),
    PRIMARY KEY(receiver, job_type)
);
CREATE TABLE jobs(
    id TEXT PRIMARY KEY NOT NULL, receiver TEXT NOT NULL,
    job_type TEXT NOT NULL REFERENCES job_types(id),
    source_set TEXT NOT NULL REFERENCES source_sets(id)
);
ALTER TABLE calls ADD COLUMN job TEXT REFERENCES jobs(id);

INSERT INTO source_sets VALUES ('ascin.build-sources.v1');
INSERT INTO source_members
    SELECT 'ascin.build-sources.v1','coordination-source',path,'read' FROM workspace;
INSERT INTO job_types VALUES ('ascin.maintenance.v1');
INSERT INTO job_actions VALUES
    ('ascin.maintenance.v1','coordination.check.v1','coordination-source','read'),
    ('ascin.maintenance.v1','coordination.build.v1','coordination-source','read');
INSERT INTO receiver_bindings VALUES
    ('ascin.coordination','ascin.maintenance.v1','ascin.build-sources.v1');

-- Only work still awaiting execution acquires a job during upgrade.
INSERT INTO jobs SELECT 'legacy:queued',receiver,job_type,source_set FROM receiver_bindings
    WHERE EXISTS (SELECT 1 FROM calls WHERE state='queued');
UPDATE calls SET job='legacy:queued' WHERE state='queued';

CREATE VIEW job_tool_sources AS
    SELECT jobs.id AS job, action.tool, member.path
    FROM jobs
    JOIN job_actions AS action ON action.job_type=jobs.job_type
    JOIN source_members AS member ON member.source_set=jobs.source_set
        AND member.role=action.role AND member.operation=action.operation;
PRAGMA user_version=1;
