-- An enrollment permits one participant to dispatch the named worker on this receiver.
CREATE TABLE dispatch_grants(dispatcher TEXT REFERENCES participants(id),worker TEXT REFERENCES participants(id),
 active INTEGER NOT NULL,PRIMARY KEY(dispatcher,worker));
CREATE TABLE dispatch_origins(dispatcher TEXT REFERENCES participants(id),receiver TEXT,tool TEXT,
 PRIMARY KEY(dispatcher,receiver,tool), FOREIGN KEY(receiver,tool) REFERENCES receiver_operations(receiver,tool));
CREATE TABLE occurrences(id TEXT PRIMARY KEY REFERENCES assignments(invocation),issue TEXT NOT NULL REFERENCES calls(id),
 parent TEXT REFERENCES occurrences(id),definition TEXT NOT NULL,dispatcher TEXT NOT NULL REFERENCES participants(id),
 worker TEXT NOT NULL REFERENCES participants(id),request TEXT NOT NULL,report TEXT UNIQUE REFERENCES calls(id));
CREATE UNIQUE INDEX occurrence_root ON occurrences(issue) WHERE parent IS NULL;
CREATE UNIQUE INDEX occurrence_successor ON occurrences(parent) WHERE parent IS NOT NULL;
CREATE TABLE continuations(parent TEXT PRIMARY KEY REFERENCES occurrences(id),owner TEXT NOT NULL,answer TEXT NOT NULL);
INSERT INTO job_actions VALUES ('ascin.case.v1','case.report.v1','',''),
 ('ascin.case.v1','source.apply.v1','coordination-source','propose'),
 ('ascin.case.v1','case.check.v1','coordination-source','read'),
 ('ascin.case.v1','case.publish.v1','coordination-source','propose');
PRAGMA user_version=29;
