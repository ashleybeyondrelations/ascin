CREATE TABLE receiver_credentials (
    receiver TEXT PRIMARY KEY,
    token_sha256 TEXT NOT NULL UNIQUE
);
CREATE TABLE receiver_attempts (
    invocation TEXT PRIMARY KEY REFERENCES calls(id),
    attempt TEXT NOT NULL UNIQUE,
    outcome TEXT
);
CREATE TABLE retirement_policy (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    rollback_seconds INTEGER NOT NULL CHECK(rollback_seconds>=0)
);
INSERT INTO retirement_policy VALUES (1,86400);
CREATE TABLE retirement (
    publication TEXT PRIMARY KEY REFERENCES calls(id),
    retain_until INTEGER NOT NULL DEFAULT 0,
    retired_by TEXT REFERENCES calls(id)
);
-- Give releases present at upgrade a full rollback window.
INSERT INTO retirement(publication,retain_until)
    SELECT id,unixepoch()+86400 FROM tool_sets UNION ALL SELECT id,unixepoch()+86400 FROM tool_revisions;
CREATE TRIGGER revision_rollback_window AFTER UPDATE OF revision ON tool_bindings
WHEN old.revision<>new.revision BEGIN
    INSERT INTO retirement(publication,retain_until) SELECT old.revision,unixepoch()+rollback_seconds FROM retirement_policy WHERE singleton=1
    ON CONFLICT(publication) DO UPDATE SET retain_until=max(retain_until,excluded.retain_until);
END;
CREATE TRIGGER set_rollback_window AFTER UPDATE OF confirmed ON tool_set_bindings
WHEN old.confirmed IS NOT NULL AND old.confirmed<>new.confirmed BEGIN
    INSERT INTO retirement(publication,retain_until) SELECT old.confirmed,unixepoch()+rollback_seconds FROM retirement_policy WHERE singleton=1
    ON CONFLICT(publication) DO UPDATE SET retain_until=max(retain_until,excluded.retain_until);
END;

INSERT INTO job_types VALUES ('ascin.receiver.v1'),('ascin.consumer.v1'),('ascin.retirement.v1');
INSERT INTO job_actions VALUES
    ('ascin.receiver.v1','receiver.interval.v1','coordination-source','read'),
    ('ascin.consumer.v1','agent.provision.v1','coordination-source','read'),
    ('ascin.consumer.v1','probe.echo.v1','coordination-source','read'),
    ('ascin.retirement.v1','release.retire-tool.v1','coordination-source','read');
INSERT INTO receiver_bindings VALUES
    ('ascin.tool-peer','ascin.receiver.v1','ascin.build-sources.v3'),
    ('ascin.coordination','ascin.consumer.v1','ascin.build-sources.v3'),
    ('ascin.coordination','ascin.retirement.v1','ascin.build-sources.v3');
INSERT INTO agent_roles VALUES ('consumer.v1','Consumer',
    'Discover the available tool and invoke it for the requested input.',
    'Return a successful invocation receipt for the selected implementation.',
    'ascin.consumer.v1','ascin.build-sources.v3','sol-6.1-medium.v1');
INSERT INTO agent_actions VALUES ('consumer.v1','probe.echo.v1');
CREATE TABLE role_completion (
    role TEXT PRIMARY KEY REFERENCES agent_roles(id),
    tool TEXT NOT NULL REFERENCES tools(id)
);
INSERT INTO role_completion VALUES ('maintainer.v1','source.apply.v1'),('consumer.v1','probe.echo.v1');
ALTER TABLE assignments ADD COLUMN completion_tool TEXT NOT NULL DEFAULT 'source.apply.v1';
PRAGMA user_version=11;
