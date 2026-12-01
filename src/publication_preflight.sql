INSERT INTO job_types VALUES ('ascin.preflight.v1');
INSERT INTO receiver_bindings VALUES ('ascin.coordination','ascin.preflight.v1','ascin.build-sources.v3');
INSERT INTO job_actions VALUES ('ascin.preflight.v1','coordination.compile.v1','coordination-source','read');
INSERT INTO agent_roles VALUES ('compile.v1','Compile','Compile an independently reviewed candidate.',
    'Return the exact candidate compile receipt.','ascin.preflight.v1','ascin.build-sources.v3','sol-6.1-medium.v1');
INSERT INTO agent_actions VALUES ('compile.v1','coordination.compile.v1');
PRAGMA user_version=32;
