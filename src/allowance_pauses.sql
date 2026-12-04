CREATE TABLE allowance_pauses(
    id TEXT PRIMARY KEY,
    assignment TEXT NOT NULL REFERENCES assignments(invocation),
    snapshot TEXT NOT NULL
);
CREATE INDEX allowance_pauses_assignment ON allowance_pauses(assignment);

-- Extend the two deployed owner callback operations with an allowance packet.
-- Scope and Test Acceptance packets keep their existing fields and destinations.
WITH operations(tool, receiver, fields, required) AS (VALUES
    ('flow.owner-scope-inbox.v1','flow-callback-inbox',8,
     '["issue","gate","notice","question","role","enrollment","decisions"]'),
    ('flow.owner-scope-notice.v1','flow-thread-relay',13,
     '["issue","notice","enrollment"]')
)
UPDATE tools AS t
SET definition=json_set(t.definition,'$.input_schema',json_object(
    'additionalProperties',json('false'),
    'properties',json((SELECT json_group_object(name,json(schema)) FROM (
        SELECT key AS name,value AS schema FROM json_each(t.definition,'$.input_schema.properties')
        UNION ALL SELECT 'allowance','{"type":"object"}'
        ORDER BY name
    ))),
    'required',json('["issue","notice","enrollment"]'),
    'type','object'))
FROM operations AS o
WHERE t.id=o.tool AND json_extract(t.definition,'$.protocol')='receiver-json.v1'
  AND json_extract(t.definition,'$.input_schema.required')=o.required
  AND json_extract(t.definition,'$.input_schema.additionalProperties')=0
  AND (SELECT count(*) FROM json_each(t.definition,'$.input_schema.properties'))=o.fields
  AND json_type(t.definition,'$.input_schema.properties.evidence')='object'
  AND json_type(t.definition,'$.input_schema.properties.allowance') IS NULL
  AND EXISTS (SELECT 1 FROM receiver_operations WHERE receiver=o.receiver AND tool=o.tool);

WITH bindings(prior, target, job, sender, tool) AS (VALUES
    ('flow-owner-scope','flow-owner-allowance',
     'flow-originating-thread','participant:flow-thread-delivery','flow.owner-scope-notice.v1'),
    ('flow-disposable-scope-notices','flow-disposable-allowance-notices',
     'flow-disposable-scope-inbox','participant:flow-disposable-scope-delivery','flow.owner-scope-inbox.v1')
)
INSERT INTO subscriptions(id,job,owner,topic,sender,tool,template,predicate)
SELECT b.target,s.job,s.owner,'flow.owner-allowance-pause',s.sender,s.tool,s.template,s.predicate
FROM subscriptions AS s JOIN bindings AS b ON b.prior=s.id JOIN tools AS t ON t.id=s.tool
WHERE s.job=b.job AND s.owner=b.sender AND s.sender=b.sender AND s.tool=b.tool
  AND s.topic='flow.owner-scope-gate' AND s.active=1
  AND s.template='{"$packet":"/body"}' AND s.predicate IS NULL
  AND json_type(t.definition,'$.input_schema.properties.allowance')='object'
ON CONFLICT(id) DO NOTHING;

PRAGMA user_version=43;
