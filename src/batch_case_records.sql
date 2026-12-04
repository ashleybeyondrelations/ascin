-- Only validated production-batch dispatch may create these bindings.
CREATE TABLE batch_case_occurrences(occurrence TEXT PRIMARY KEY REFERENCES occurrences(id) DEFERRABLE INITIALLY DEFERRED, case_id TEXT NOT NULL REFERENCES logical_cases(case_id));
CREATE TABLE batch_member_manifests(job TEXT NOT NULL, placement_revision INTEGER NOT NULL, issue TEXT NOT NULL REFERENCES calls(id), manifest TEXT NOT NULL, PRIMARY KEY(job,placement_revision,issue));
CREATE TRIGGER immutable_batch_case_update BEFORE UPDATE ON batch_case_occurrences BEGIN SELECT RAISE(ABORT,'immutable batch case'); END;
CREATE TRIGGER immutable_batch_case_delete BEFORE DELETE ON batch_case_occurrences BEGIN SELECT RAISE(ABORT,'immutable batch case'); END;
CREATE TRIGGER immutable_batch_manifest_update BEFORE UPDATE ON batch_member_manifests BEGIN SELECT RAISE(ABORT,'immutable batch member manifest'); END;
CREATE TRIGGER immutable_batch_manifest_delete BEFORE DELETE ON batch_member_manifests BEGIN SELECT RAISE(ABORT,'immutable batch member manifest'); END;
PRAGMA user_version=47;
