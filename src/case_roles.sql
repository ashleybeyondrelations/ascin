-- Registered roles select actions from the receiver's existing job contract.
CREATE TABLE scoped_roles(role TEXT PRIMARY KEY REFERENCES agent_roles(id), definition TEXT NOT NULL);
INSERT INTO job_types VALUES ('ascin.case.v1');
INSERT INTO receiver_bindings VALUES ('ascin.coordination','ascin.case.v1','ascin.build-sources.v3');
INSERT INTO job_actions SELECT 'ascin.case.v1',id,'coordination-source','read' FROM tools
 WHERE id IN ('agent.provision.v1','source.read.v1','receipt.inspect.v1','receipt.share.v1','artifact.read.v1','artifact.put.v1');
PRAGMA user_version=27;
