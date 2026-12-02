# Review archive

These files preserve what was proposed or observed at the revision reviewed. The active queue maps the Q&A, role handoffs, boundary review and latest briefs to their assignments and records the remaining owner decisions. [Four-document coverage](../../IMPLEMENTATION-BRIEFS.md#coverage-of-the-four-review-documents) · [Delivery order](../../IMPLEMENTATION-BRIEFS.md#delivery-order) · [Phase gates](../../DEPLOYMENT-PLAN.md)

| Archived document | Origin and use |
| --- | --- |
| [Architecture evaluation at 409ddd5](ascin-architecture-evaluation-409ddd5.md) | Independent evaluation of the Linux implementation, its passing fixtures and its remaining gaps. |
| [Earlier implementation briefs and acceptance matrix](implementation-briefs-751b1d6.md) | Release, migration, launcher and rollout history through the schema-26 prototype. The numbered matrix corresponds to architecture cases 1–32. |
| [Phase 3 questions and answers](phase-3-review/Ascin_Questions_and_Answers_2026-11-30.txt) | Recovered design decisions, earlier proposals and values the review could not establish. |
| [Core Coordination and Flow boundary](phase-3-review/ascin-core-coordination-and-flow-boundary.md) | External review of standalone Core and the optional workflow client. |
| [Flow roles and handoffs](phase-3-review/ascin-flow-roles-and-handoffs.md) | External review of specialist responsibilities, clarification, rework and per-issue acceptance. |
| [Earlier Phase 3 review notes](phase-3-review/phase-3-notes.md) | First suggested slices and owner questions, including the earlier connector-first sequence. |
| [Incoming Phase 3 briefs at 751b1d6](phase-3-review/ascin-phase-3-briefs-751b1d6.md) | Original eleven-brief proposal. The [disposition table](../../IMPLEMENTATION-BRIEFS.md#disposition-of-the-external-briefs) traces each suggestion into the current plan. |
| [Two flows, Batcher and batch delivery](Ascin_Two_Flow_Changes_and_Batch_Delivery.txt) | Original proposal reviewed against `8d27acf`. The [active batch briefs](../BATCH-ROLLOUT-BRIEFS.md) incorporate subsequent decisions on Migrator and Verifier, canonical GitHub main, ordinary batch jobs and delivery before multi-thread work. |

The code baseline is `409ddd5`. Review checkout `751b1d6` includes the deployment plan and boundary decisions. Links in the two internally maintained historical notes were adjusted for their archive locations. The external reviews and Q&A retain their original contents.
