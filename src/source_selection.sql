ALTER TABLE grant_managers ADD COLUMN registration_kind TEXT;
INSERT INTO job_actions VALUES ('ascin.testing.v1','registry.register.v1','coordination-source','read');
CREATE VIEW terminal_calls AS SELECT id FROM calls
 WHERE state IN ('succeeded','failed','interrupted','cancelled','expired');

-- source_set is the stable name used when the binding was first registered.
ALTER TABLE shared_sources ADD COLUMN selected TEXT REFERENCES source_sets(id);
ALTER TABLE shared_sources ADD COLUMN generation INTEGER NOT NULL DEFAULT 1;
UPDATE shared_sources SET selected=source_set;
DROP TRIGGER bind_job_sources;
CREATE TRIGGER bind_job_sources AFTER INSERT ON jobs BEGIN
 INSERT INTO job_shared_sources SELECT DISTINCT new.id,selected FROM shared_sources
 WHERE receiver=new.receiver AND job_type=new.job_type AND selected IS NOT NULL;
END;
ALTER TABLE schedules ADD COLUMN follow_binding INTEGER NOT NULL DEFAULT 0;
CREATE TABLE poll_source_pins(
 invocation TEXT PRIMARY KEY REFERENCES calls(id) DEFERRABLE INITIALLY DEFERRED,
 schedule TEXT NOT NULL REFERENCES schedules(id), binding TEXT NOT NULL,
 generation INTEGER NOT NULL, source_set TEXT NOT NULL REFERENCES source_sets(id),
 previous_set TEXT REFERENCES source_sets(id), role TEXT NOT NULL, commit_id TEXT
);
CREATE INDEX poll_source_history ON poll_source_pins(schedule);
CREATE VIEW poll_source_evidence AS SELECT invocation,json_object(
 'schedule',schedule,'binding',binding,'generation',generation,'source_set',source_set,
 'previous_set',previous_set,'role',role,'commit',commit_id) AS evidence FROM poll_source_pins;
CREATE TRIGGER poll_result_source AFTER INSERT ON packets
 WHEN new.sender='coordination' AND new.topic='result.source.query.v1' AND new.id='result:'||new.cause AND EXISTS(SELECT 1 FROM poll_source_pins WHERE invocation=new.cause)
 BEGIN
 UPDATE packets SET body=json_set(body,'$.source_binding',json((SELECT evidence FROM poll_source_evidence WHERE invocation=new.cause))) WHERE position=new.position;
END;
PRAGMA user_version=26;
