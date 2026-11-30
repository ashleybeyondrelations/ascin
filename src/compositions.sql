CREATE TABLE compositions(id TEXT PRIMARY KEY REFERENCES calls(id), name TEXT NOT NULL, manifest TEXT NOT NULL, digest TEXT NOT NULL);
CREATE TABLE composition_members(composition TEXT REFERENCES compositions(id),tool TEXT REFERENCES tools(id),revision TEXT NOT NULL REFERENCES tool_revisions(id),PRIMARY KEY(composition,tool));
CREATE TABLE composition_validations(invocation TEXT PRIMARY KEY REFERENCES calls(id),composition TEXT NOT NULL REFERENCES compositions(id));
CREATE TABLE composition_bindings(receiver TEXT,name TEXT,composition TEXT NOT NULL REFERENCES compositions(id),generation INTEGER NOT NULL,activation TEXT NOT NULL REFERENCES calls(id),PRIMARY KEY(receiver,name));
-- Retain the generation when a new set drops a tool from its receiver.
CREATE TABLE removed_bindings(receiver TEXT,tool TEXT,generation INTEGER NOT NULL,PRIMARY KEY(receiver,tool));
CREATE TRIGGER record_removed_binding AFTER DELETE ON tool_bindings BEGIN
    INSERT INTO removed_bindings VALUES(old.receiver,old.tool,old.generation+1)
    ON CONFLICT(receiver,tool) DO UPDATE SET generation=excluded.generation;
END;
CREATE VIEW serving_revisions AS
    SELECT b.receiver,b.tool,b.revision,r.repository,g.composition
    FROM tool_bindings b JOIN tool_revisions r ON r.id=b.revision
    LEFT JOIN composition_bindings g ON g.receiver=b.receiver AND g.activation=b.activation;
ALTER TABLE calls ADD COLUMN composition TEXT REFERENCES compositions(id);
CREATE TRIGGER composition_rollback_window AFTER UPDATE OF composition ON composition_bindings WHEN old.composition<>new.composition BEGIN
    INSERT INTO retirement(publication,retain_until) SELECT old.composition,unixepoch()+rollback_seconds FROM retirement_policy WHERE singleton=1
    ON CONFLICT(publication) DO UPDATE SET retain_until=max(retain_until,excluded.retain_until);
END;
INSERT INTO job_actions VALUES
 ('ascin.tool-set-release.v1','toolset.publish.v2','coordination-source','read'),
 ('ascin.tool-set-release.v1','toolset.validate.v2','coordination-source','read'),
 ('ascin.tool-set-release.v1','toolset.activate.v2','coordination-source','read'),
 ('ascin.development.v1','toolset.publish.v2','coordination-source','read'),
 ('ascin.testing.v1','toolset.validate.v2','coordination-source','read'),
 ('ascin.deployment.v1','toolset.activate.v2','coordination-source','read');
INSERT INTO agent_actions VALUES ('maintainer.v2','toolset.publish.v2'),('tester.v1','toolset.validate.v2'),('deployer.v1','toolset.activate.v2');
PRAGMA user_version=23;
