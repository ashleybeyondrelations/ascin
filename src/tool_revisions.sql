CREATE TABLE tool_revisions (
    id TEXT PRIMARY KEY REFERENCES calls(id),
    tool TEXT NOT NULL REFERENCES tools(id),
    repository TEXT NOT NULL,
    commit_id TEXT NOT NULL,
    candidate TEXT NOT NULL REFERENCES calls(id)
);
CREATE TABLE tool_revision_validations (
    invocation TEXT PRIMARY KEY REFERENCES calls(id),
    revision TEXT NOT NULL REFERENCES tool_revisions(id)
);
CREATE TABLE tool_bindings (
    receiver TEXT NOT NULL,
    tool TEXT NOT NULL REFERENCES tools(id),
    revision TEXT NOT NULL REFERENCES tool_revisions(id),
    generation INTEGER NOT NULL,
    activation TEXT NOT NULL REFERENCES calls(id),
    PRIMARY KEY(receiver, tool)
);
ALTER TABLE calls ADD COLUMN tool_revision TEXT REFERENCES tool_revisions(id);

INSERT INTO job_types VALUES ('ascin.tool-release.v1'), ('ascin.probe.v1');
INSERT INTO job_actions VALUES
    ('ascin.tool-release.v1','tool.publish.v1','coordination-source','read'),
    ('ascin.tool-release.v1','tool.validate.v1','coordination-source','read'),
    ('ascin.tool-release.v1','tool.activate.v1','coordination-source','read'),
    ('ascin.probe.v1','probe.echo.v1','coordination-source','read');
INSERT INTO receiver_bindings VALUES
    ('ascin.coordination','ascin.tool-release.v1','ascin.build-sources.v3'),
    ('ascin.coordination','ascin.probe.v1','ascin.build-sources.v3');
PRAGMA user_version=8;
