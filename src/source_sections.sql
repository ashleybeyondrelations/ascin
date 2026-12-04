-- Extend only the exact historical registered source-read input contract. Saved calls
-- and pinned work retain their original input; altered registrations still fail seed checking.
UPDATE tools SET definition=json_set(definition,'$.input_schema',json('{"additionalProperties":false,"properties":{"blob":{"type":"string"},"length":{"type":"integer"},"offset":{"type":"integer"},"path":{"type":"string"},"side":{"type":"string"}},"required":[],"type":"object"}'))
WHERE id='source.read.v1' AND json_extract(definition,'$.protocol')='json-stdio.v1'
  AND json_extract(definition,'$.input_schema')='{"additionalProperties":false,"properties":{"path":{"type":"string"}},"required":[],"type":"object"}';
PRAGMA user_version=46;
