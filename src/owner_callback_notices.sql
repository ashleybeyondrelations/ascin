-- Widen only the exact deployed owner scope operations. Keep old packets valid.
WITH legacy(schema) AS (VALUES(json('{
    "additionalProperties":false,
    "properties":{
      "decisions":{"items":{"additionalProperties":false,"properties":{"max_bytes":{"type":"integer"},"non_blank":{"type":"boolean"},"type":{"type":"string"}},"required":["type","non_blank","max_bytes"],"type":"object"},"type":"array"},
      "enrollment":{"additionalProperties":false,"properties":{"app_user":{"type":"string"},"host":{"type":"string"},"issue":{"type":"string"},"job":{"type":"string"},"owner":{"type":"string"},"signature":{"type":"string"},"thread":{"type":"string"}},"required":["app_user","host","issue","job","owner","signature","thread"],"type":"object"},
      "gate":{"type":"string"},
      "issue":{"type":"string"},
      "notice":{"type":"string"},
      "question":{"type":"string"},
      "role":{"type":"string"}
    },
    "required":["issue","gate","notice","question","role","enrollment","decisions"],
    "type":"object"
}'))),
additions(name, schema, desktop_only) AS (VALUES
    ('evidence','{"items":{"additionalProperties":false,"properties":{"id":{"type":"string"},"tool":{"type":"string"}},"required":["id","tool"],"type":"object"},"type":"array"}',0),
    ('artifact','{"type":"string"}',1),
    ('next_action','{"type":"string"}',1),
    ('outcome','{"type":"string"}',1),
    ('report','{"type":"string"}',1),
    ('target','{"type":"string"}',1)
),
bound_operations(tool, receiver, desktop) AS (VALUES
    ('flow.owner-scope-inbox.v1','flow-callback-inbox',0),
    ('flow.owner-scope-notice.v1','flow-thread-relay',1)
)
UPDATE tools AS t
SET definition=json_set(t.definition,'$.input_schema',json_object(
    'additionalProperties',json('false'),
    'properties',json((SELECT json_group_object(name,json(schema)) FROM (
        SELECT key AS name,value AS schema FROM legacy,json_each(legacy.schema,'$.properties')
        UNION ALL
        SELECT name,schema FROM additions WHERE desktop_only<=b.desktop
        ORDER BY name
    ))),
    'required',json(CASE WHEN b.desktop THEN '["issue","notice","enrollment"]'
                         ELSE json_extract(legacy.schema,'$.required') END),
    'type','object'))
FROM legacy,bound_operations AS b
WHERE t.id=b.tool AND json_extract(t.definition,'$.protocol')='receiver-json.v1'
  AND json_extract(t.definition,'$.input_schema')=legacy.schema
  AND EXISTS (SELECT 1 FROM receiver_operations WHERE receiver=b.receiver AND tool=b.tool);

-- Reuse the active desktop subscription's job, sender, operation and owner.
INSERT INTO subscriptions(id,job,owner,topic,sender,tool,template,predicate)
SELECT 'flow-owner-acceptance',s.job,s.owner,'flow.owner-test-acceptance',s.sender,s.tool,s.template,s.predicate
FROM subscriptions AS s JOIN tools AS t ON t.id=s.tool
WHERE s.id='flow-owner-scope' AND s.job='flow-originating-thread'
  AND s.owner='participant:flow-thread-delivery' AND s.sender=s.owner
  AND s.topic='flow.owner-scope-gate' AND s.tool='flow.owner-scope-notice.v1'
  AND s.template='{"$packet":"/body"}' AND s.predicate IS NULL AND s.active=1
  AND json_type(t.definition,'$.input_schema.properties.report')='object'
ON CONFLICT(id) DO NOTHING;

PRAGMA user_version=41;
