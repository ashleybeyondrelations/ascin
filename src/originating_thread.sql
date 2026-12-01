-- Widen the published Flow start contract while preserving the legacy request.
UPDATE tools SET definition=json_set(definition,'$.input_schema',json_object(
    'additionalProperties',json('false'),
    'properties',json_object(
        'originating_thread',json_object(
            'additionalProperties',json('false'),
            'properties',json_object(
                'app_user',json_object('type','string'),
                'host',json_object('type','string'),
                'issue',json_object('type','string'),
                'job',json_object('type','string'),
                'owner',json_object('type','string'),
                'signature',json_object('type','string'),
                'thread',json_object('type','string')),
            'required',json_array('app_user','host','issue','job','owner','signature','thread'),
            'type','object'),
        'request',json_object('type','string')),
    'required',json_array('request'),
    'type','object'))
WHERE id='flow.start.v1'
  AND json_extract(definition,'$.protocol')='receiver-json.v1'
  AND json_extract(definition,'$.input_schema')=
      '{"additionalProperties":false,"properties":{"request":{"type":"string"}},"required":["request"],"type":"object"}'
  AND EXISTS (SELECT 1 FROM receiver_operations WHERE receiver='flow' AND tool=tools.id);
PRAGMA user_version=34;
