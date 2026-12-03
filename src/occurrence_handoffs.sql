CREATE TABLE occurrence_handoffs (
    assignment TEXT NOT NULL REFERENCES occurrences(id) DEFERRABLE INITIALLY DEFERRED,
    invocation TEXT NOT NULL REFERENCES calls(id),
    PRIMARY KEY (assignment, invocation)
);

-- The native Verify receipt identifies the retained scratch proof. Copy only
-- the receipts named by that proof and explicitly handed to the Acceptor.
CREATE VIEW scratch_acceptance_evidence AS
WITH proofs AS (
    SELECT v.id AS verification,p.id AS proof,json_extract(p.input,'$.content') AS evidence
    FROM calls v JOIN calls p ON p.id=json_extract(v.result,'$.scratch_probe.invocation')
    WHERE v.tool='maintenance.observe.v1' AND v.job='flow-deployment'
      AND v.caller='participant:flow-native-delivery' AND v.state='succeeded'
      AND p.tool='artifact.put.v1' AND p.state='succeeded'
      AND p.artifact_sha256=json_extract(v.result,'$.scratch_probe.sha256')
), refs(verification,issue,invocation) AS (
    SELECT verification,json_extract(evidence,'$.issue'),proof FROM proofs
    WHERE json_extract(evidence,'$.verification')=verification
    UNION ALL
    SELECT verification,json_extract(evidence,'$.issue'),json_extract(evidence,k.value)
    FROM proofs,json_each('["$.retained.invocation","$.publication","$.build","$.check",
        "$.release","$.review","$.baseline","$.patch.invocation","$.regression.invocation",
        "$.proof.receipt_reads_after_cleanup.patch","$.proof.receipt_reads_after_cleanup.regression",
        "$.proof.receipt_reads_after_cleanup.retained"]') k
    WHERE json_extract(evidence,'$.verification')=verification
)
SELECT verification,issue,invocation FROM refs WHERE invocation IS NOT NULL;

-- Old requests name the destinations of participant-wide handoffs. Copy those
-- bindings, leaving the original receipt, request and legacy handoff intact.
WITH requests AS (
    SELECT id,issue,worker,dispatcher,rowid AS position,request,
           json_extract(request,'$.role') AS role,
           CASE WHEN json_valid(json_extract(request,'$.instructions'))
               THEN json_extract(request,'$.instructions') ELSE '{}' END AS instructions
    FROM occurrences
), contexts AS (
    SELECT *,coalesce(json_extract(request,'$.handoff_overflow'),instructions) AS context
    FROM requests
), batch_contexts AS (
    SELECT * FROM contexts WHERE role IN (
        'batch-implementer.flow.v1','batch-implementer.flow.v2','batch-reviewer.flow.v1',
        'batch-migrator.flow.v1','batch-migrator.flow.v2','batch-test-acceptor.flow.v1',
        'batch-test-acceptor.flow.v2','batch-test-deployer.flow.v1','batch-installer.flow.v1')
), batch_documents AS (
    SELECT id,json_extract(context,'$.batch_evidence') AS evidence FROM batch_contexts
), legacy(assignment, invocation) AS (
    SELECT o.id,e.value FROM contexts o,json_each(o.request,'$.evidence') e WHERE e.type='text'
    UNION ALL SELECT id,issue FROM batch_contexts
    UNION ALL SELECT id,json_extract(instructions,'$.reviewed_build_receipt')
        FROM contexts WHERE role='acceptor.flow.v1'
    UNION ALL SELECT id,json_extract(instructions,'$.reviewed_release_suite.check')
        FROM contexts WHERE role='acceptor.flow.v1'
    UNION ALL SELECT o.id,e.invocation FROM contexts o JOIN scratch_acceptance_evidence e
        ON e.issue=o.issue AND e.verification=json_extract(o.context,'$.scratch_verification')
        WHERE o.role='acceptor.flow.v1'
    UNION ALL SELECT id,json_extract(instructions,'$.production.observation')
        FROM contexts WHERE role='production-acceptor.flow.v1'
    UNION ALL SELECT b.id,json_extract(b.evidence,k.value)
        FROM batch_documents b,json_each('["$.compose","$.recipe.invocation","$.migration",
            "$.migration_source","$.migration_artifact.invocation"]') k
    UNION ALL SELECT b.id,json_extract(m.value,k.value)
        FROM batch_documents b,json_each(b.evidence,'$.members') m,
             json_each('["$.publication","$.acceptance","$.verification","$.regression.invocation",
                 "$.recipe.invocation","$.probe_result.invocation","$.review_check",
                 "$.batch_acceptance.mediator.report","$.batch_acceptance.program.invocation"]') k
    UNION ALL SELECT b.id,json_extract(r.value,k.value)
        FROM batch_documents b,json_each(b.evidence,'$.repairs') r,
             json_each('["$.conflict","$.artifact.invocation","$.report"]') k
    UNION ALL SELECT b.id,json_extract(r.value,'$.recipe.invocation')
        FROM batch_documents b,json_each(b.evidence,'$.utility_requests') r
    UNION ALL SELECT b.id,json_extract(r.value,'$.id')
        FROM batch_documents b,json_each(b.evidence,'$.program_results') r
    UNION ALL SELECT o.id,json_extract(r.value,'$.regression')
        FROM batch_contexts o JOIN calls v ON v.id=o.issue
        JOIN json_each(v.result,'$.member_results') r
        WHERE json_extract(o.instructions,'$.stage')='accept_combined'
          AND v.tool='maintenance.batch-verify.v1'
)
INSERT OR IGNORE INTO occurrence_handoffs(assignment,invocation)
SELECT o.id,h.invocation FROM legacy l JOIN contexts o ON o.id=l.assignment
JOIN handoffs h ON h.invocation=l.invocation AND h.recipient=o.worker;

-- Some old prompts displayed settled reports without requesting a handoff.
-- Recover only named reports from an earlier occurrence of that same case.
WITH handoff_contexts AS (
    SELECT id,issue,dispatcher,rowid AS position,
           coalesce(json_extract(request,'$.handoff_overflow'),
               CASE WHEN json_valid(json_extract(request,'$.instructions'))
                   THEN json_extract(request,'$.instructions') ELSE '{}' END) AS context
    FROM occurrences
), named(assignment, report) AS (
    SELECT o.id,json_extract(h.value,'$.receipt') FROM handoff_contexts o,json_each(o.context,'$.history') h
        WHERE h.type='object'
    UNION ALL SELECT o.id,json_extract(a.value,'$.receipt') FROM handoff_contexts o,json_each(o.context,'$.case_addenda') a
        WHERE a.type='object'
    UNION ALL SELECT id,json_extract(context,'$.installed_baseline.tester.report') FROM handoff_contexts
)
INSERT OR IGNORE INTO occurrence_handoffs(assignment,invocation)
SELECT o.id,r.id FROM named n JOIN handoff_contexts o ON o.id=n.assignment
JOIN occurrences p ON p.report=n.report AND p.issue=o.issue AND p.dispatcher=o.dispatcher AND p.rowid<o.position
JOIN calls a ON a.id=p.id AND a.state='succeeded'
JOIN calls r ON r.id=p.report AND r.state='succeeded';

PRAGMA user_version=42;
