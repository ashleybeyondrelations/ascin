CREATE TABLE agent_profiles (
    id TEXT PRIMARY KEY NOT NULL,
    model TEXT NOT NULL,
    effort TEXT NOT NULL
);
CREATE TABLE agent_roles (
    id TEXT PRIMARY KEY NOT NULL,
    name TEXT NOT NULL,
    purpose TEXT NOT NULL,
    handoff TEXT NOT NULL,
    job_type TEXT NOT NULL REFERENCES job_types(id),
    source_set TEXT NOT NULL REFERENCES source_sets(id),
    default_profile TEXT NOT NULL REFERENCES agent_profiles(id)
);
CREATE TABLE agent_actions (
    role TEXT NOT NULL REFERENCES agent_roles(id),
    tool TEXT NOT NULL REFERENCES tools(id),
    PRIMARY KEY(role, tool)
);
CREATE TABLE assignments (
    invocation TEXT PRIMARY KEY NOT NULL REFERENCES calls(id),
    settings TEXT NOT NULL,
    session TEXT,
    reported_model TEXT,
    reported_effort TEXT
);
CREATE TABLE assignment_calls (
    invocation TEXT PRIMARY KEY NOT NULL REFERENCES calls(id),
    assignment TEXT NOT NULL REFERENCES assignments(invocation)
);
INSERT INTO job_types VALUES ('ascin.maintenance.v3');
INSERT INTO job_actions SELECT 'ascin.maintenance.v3',tool,role,operation
    FROM job_actions WHERE job_type='ascin.maintenance.v2';
INSERT INTO job_actions VALUES ('ascin.maintenance.v3','agent.provision.v1','coordination-source','read');
INSERT INTO receiver_bindings VALUES ('ascin.coordination','ascin.maintenance.v3','ascin.build-sources.v3');
INSERT INTO agent_profiles VALUES ('sol-6.1-medium.v1','gpt-6.1-sol','medium');
INSERT INTO agent_roles VALUES ('maintainer.v1','Maintainer',
    'Inspect the pinned sources and prepare the requested change.',
    'Return a successful candidate proposal receipt for independent testing.',
    'ascin.maintenance.v3','ascin.build-sources.v3','sol-6.1-medium.v1');
INSERT INTO agent_actions VALUES ('maintainer.v1','source.read.v1'),('maintainer.v1','source.apply.v1');
CREATE VIEW role_settings AS SELECT r.id, json_object(
    'id',r.id,'name',r.name,'purpose',r.purpose,'handoff',r.handoff,
    'job_type',r.job_type,'source_set',r.source_set,'profile',p.id,
    'model',p.model,'effort',p.effort,'tools',json((
        SELECT json_group_array(json(definition)) FROM (
            SELECT t.definition FROM agent_actions a JOIN tools t ON t.id=a.tool
            WHERE a.role=r.id ORDER BY a.tool
        )
    ))) AS settings FROM agent_roles r JOIN agent_profiles p ON p.id=r.default_profile;
PRAGMA user_version=4;
