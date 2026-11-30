CREATE TABLE tool_sets (
    id TEXT PRIMARY KEY REFERENCES calls(id),
    producer TEXT NOT NULL REFERENCES tool_revisions(id),
    consumer TEXT NOT NULL REFERENCES tool_revisions(id),
    manifest TEXT NOT NULL,
    digest TEXT NOT NULL
);
CREATE TABLE tool_set_validations (
    invocation TEXT PRIMARY KEY REFERENCES calls(id),
    tool_set TEXT NOT NULL REFERENCES tool_sets(id),
    packet_format INTEGER NOT NULL
);
CREATE TABLE tool_set_bindings (
    receiver TEXT PRIMARY KEY,
    intended TEXT NOT NULL REFERENCES tool_sets(id),
    generation INTEGER NOT NULL,
    activation TEXT NOT NULL REFERENCES calls(id),
    confirmed TEXT REFERENCES tool_sets(id),
    confirmed_generation INTEGER,
    confirmation TEXT REFERENCES calls(id)
);
CREATE TABLE tool_set_dependencies (
    parent TEXT PRIMARY KEY REFERENCES calls(id),
    child TEXT NOT NULL UNIQUE REFERENCES calls(id)
);
ALTER TABLE calls ADD COLUMN tool_set TEXT REFERENCES tool_sets(id);

INSERT INTO job_types VALUES ('ascin.tool-set-release.v1'), ('ascin.pipeline.v1');
INSERT INTO job_actions VALUES
    ('ascin.tool-set-release.v1','tool.publish.v1','coordination-source','read'),
    ('ascin.tool-set-release.v1','toolset.publish.v1','coordination-source','read'),
    ('ascin.tool-set-release.v1','toolset.validate.v1','coordination-source','read'),
    ('ascin.tool-set-release.v1','toolset.activate.v1','coordination-source','read'),
    ('ascin.tool-set-release.v1','toolset.confirm.v1','coordination-source','read'),
    ('ascin.pipeline.v1','probe.produce.v1','coordination-source','read'),
    ('ascin.pipeline.v1','probe.consume.v1','coordination-source','read');
INSERT INTO receiver_bindings VALUES
    ('ascin.coordination','ascin.tool-set-release.v1','ascin.build-sources.v3'),
    ('ascin.coordination','ascin.pipeline.v1','ascin.build-sources.v3'),
    ('ascin.tool-peer','ascin.tool-set-release.v1','ascin.build-sources.v3'),
    ('ascin.tool-peer','ascin.pipeline.v1','ascin.build-sources.v3');
PRAGMA user_version=9;
