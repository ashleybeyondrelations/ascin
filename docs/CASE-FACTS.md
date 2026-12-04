# Trusted Flow case facts

P3-08.8.4d adds the initial `settled-report.v1` fact contract. A role or registered-operation stage can require facts in its pinned definition:

```json
"case_facts": [
  {"stage":"Tester", "schema":"settled-report.v1", "outcome":"passed"}
]
```

The writer is the required stage's role in the same pinned definition. Flow selects that stage's latest exact settled occurrence and report from this case's durable history. A source fact predating an approved scope change is rejected and must be rerun. Unsupported schemas, arbitrary section names, notes and latest aliases are rejected. Compiler stages do not support fact requirements and explicitly reject them.

Before dispatch, Flow calls `PUT /occurrences/{id}/case-fact` with the exact case, definition, writer, receipt and schema. Only that occurrence's actual dispatcher (or the operator) can call it. Core requires a succeeded assignment, its succeeded `case.report.v1` receipt with the correct assignment caller and job, and the canonical assignment role. Core retains an immutable `reviewed/facts/{id}` revision 1 containing the typed outcome, report digest, source commits and exact retained admission handoff/manifest reference when present. Earlier legacy assignments can have no manifest.

Flow validates the response and stores the complete pins atomically with the outgoing `steps.input`, before sending the assignment. The assignment receives compact section/revision references. Later record or draft edits cannot replace those stored inputs. A lost reply is reconciled by sending the same occurrence ID and saved body. Settlement records the exact fact revisions, writers, source pins, report receipts and manifest input alongside the transition. When Core exposes the current assignment's `case_handoff`, Flow also records that immutable handoff reference.

These facts gate entry to a configured stage. They do not grant route changes, approve candidates, modify criteria, satisfy batch assertions or replace existing review/owner/acceptance validators. Changed scope continues through owner review and requires fresh dependent evidence. Independent batch-only proof remains due through individual acceptance.

Storage: no Core migration; reviewed records use schema 45. Flow creates the additive `case_fact_inputs` table on open. Existing definitions without requirements retain their current behavior.

Progress (December 4): implemented and locally tested the real Core attestation endpoint with configured Flow dispatch, immutable source/manifest pins, draft/latest mutation, restart and lost-reply reconciliation. No deployment performed.

Next action: integrate P3-08.8.4b/4e and run the combined managed batch rehearsal and independent batch-only checks.
