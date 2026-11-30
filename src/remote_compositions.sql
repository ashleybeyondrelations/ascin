CREATE TABLE composition_intents(
    receiver TEXT NOT NULL, name TEXT NOT NULL, composition TEXT NOT NULL REFERENCES compositions(id),
    generation INTEGER NOT NULL, activation TEXT NOT NULL REFERENCES calls(id),
    confirmation TEXT NOT NULL REFERENCES calls(id), PRIMARY KEY(receiver,name)
);
CREATE INDEX intended_composition ON composition_intents(composition);
INSERT INTO job_actions VALUES ('ascin.tool-set-release.v1','toolset.confirm.v2','coordination-source','read'),
    ('ascin.deployment.v1','toolset.confirm.v2','coordination-source','read');
PRAGMA user_version=24;
