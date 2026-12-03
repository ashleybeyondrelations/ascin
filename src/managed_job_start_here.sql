-- Add the optional managed hint list to the original seeded job-open contract.
UPDATE tools
SET definition=json_set(definition,'$.input_schema.properties.start_here',json(
    '{"items":{"additionalProperties":false,"properties":{"commit":{"type":"string"},"end_line":{"type":"integer"},"path":{"type":"string"},"reason":{"type":"string"},"role":{"type":"string"},"source_set":{"type":"string"},"start_line":{"type":"integer"}},"required":["source_set","role","commit","path","start_line","end_line"],"type":"object"},"type":"array"}'))
WHERE id='job.open.v1'
  AND json_extract(definition,'$.protocol')='tool-revision.v1'
  AND json_extract(definition,'$.input_schema')=
      '{"additionalProperties":false,"properties":{"candidate":{"type":"string"},"job":{"type":"string"}},"required":["job"],"type":"object"}';
PRAGMA user_version=38;
