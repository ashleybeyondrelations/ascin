-- Logical case identity is the original issue invocation, never a caller supplied path.
CREATE TABLE logical_cases(case_id TEXT PRIMARY KEY REFERENCES calls(id), initial_request TEXT NOT NULL, source_pin TEXT NOT NULL);
CREATE TABLE case_record_revisions(
 case_id TEXT NOT NULL REFERENCES logical_cases(case_id), section TEXT NOT NULL,
 revision INTEGER NOT NULL CHECK(revision>0), content TEXT NOT NULL,
 writer TEXT NOT NULL, occurrence TEXT, source_pin TEXT NOT NULL, receipt TEXT NOT NULL REFERENCES calls(id),
 PRIMARY KEY(case_id,section,revision));
CREATE TRIGGER immutable_case_revision_update BEFORE UPDATE ON case_record_revisions BEGIN SELECT RAISE(ABORT,'immutable case revision'); END;
CREATE TRIGGER immutable_case_revision_delete BEFORE DELETE ON case_record_revisions BEGIN SELECT RAISE(ABORT,'immutable case revision'); END;
CREATE TRIGGER immutable_logical_case_update BEFORE UPDATE ON logical_cases BEGIN SELECT RAISE(ABORT,'immutable case identity'); END;
CREATE TRIGGER immutable_logical_case_delete BEFORE DELETE ON logical_cases BEGIN SELECT RAISE(ABORT,'immutable case identity'); END;
INSERT INTO job_actions SELECT 'ascin.case.v1',id,'','' FROM tools WHERE id IN ('case.record.read.v1','case.record.update.v1');
PRAGMA user_version=45;
