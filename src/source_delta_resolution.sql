-- Change one unresolved delta in the durable production-batch proof.
-- The caller validates all identifiers and records the exact decision/request.
UPDATE production_batches
SET proof=json_set(proof,
    '$.source_disposition.deltas.' || ?2 || '.status', 'resolved',
    '$.source_disposition.deltas.' || ?2 || '.resolution', json(?3))
WHERE id=?1 AND stage='recovered'
  AND json_extract(proof, '$.source_disposition.deltas.' || ?2 || '.id')=?2
  AND json_extract(proof, '$.source_disposition.deltas.' || ?2 || '.status')='unresolved'
  AND json_type(proof, '$.source_disposition.deltas.' || ?2 || '.resolution') IS NULL;
