ALTER TABLE calls ADD COLUMN input TEXT NOT NULL DEFAULT 'null';
ALTER TABLE calls ADD COLUMN result TEXT;
ALTER TABLE jobs ADD COLUMN candidate TEXT REFERENCES calls(id);

INSERT INTO source_sets VALUES ('ascin.build-sources.v3');
INSERT INTO source_members SELECT 'ascin.build-sources.v3',role,path,operation
    FROM source_members WHERE source_set='ascin.build-sources.v2';
INSERT INTO source_members SELECT 'ascin.build-sources.v3',role,path,'propose'
    FROM source_members WHERE source_set='ascin.build-sources.v2' AND role='coordination-source' AND operation='read';
INSERT INTO git_sources SELECT 'ascin.build-sources.v3',role,branch FROM git_sources
    WHERE source_set='ascin.build-sources.v2';
INSERT INTO job_types VALUES ('ascin.maintenance.v2');
INSERT INTO job_actions SELECT 'ascin.maintenance.v2',tool,role,operation FROM job_actions
    WHERE job_type='ascin.maintenance.v1';
INSERT INTO job_actions VALUES
  ('ascin.maintenance.v2','source.read.v1','coordination-source','read'),
  ('ascin.maintenance.v2','source.apply.v1','coordination-source','propose');
INSERT INTO receiver_bindings VALUES ('ascin.coordination','ascin.maintenance.v2','ascin.build-sources.v3');
PRAGMA user_version=3;
