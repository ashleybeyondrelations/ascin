# Next cases: read case data instead of carrying it in handoffs

December 4, 2026. H01–H04 provider reads and failed-reservation recovery are deployed in `260b9f0`. H05 and B02 are now running with signed callbacks. H06 remains pending until H05 is deployed.

**Cleanup brief submitted.** [P3-05A.3a, automatic worker archival](../IMPLEMENTATION-BRIEFS.md#p3-05a3a-archive-settled-workers-after-individual-and-batch-acceptance), covers cancellation, pre-batch acceptance and deployment completion, retaining active-work protection and case evidence. It is running as `p3-05a3a-automatic-worker-sidebar-cleanup` with callbacks enabled and does not change H05 or B02's scope. The handoff sequence keeps its existing dependency-first boundaries.

**Dual-lane intake.** `h01-assignment-context-lookup` and `h02-pinned-role-context` both passed intake with signed callbacks to the originating thread. At 23:44:56 UTC on December 4, both Scoper assignments had active turns in distinct headless sessions. This proves initial execution overlap, not completed parallel acceptance. Retain admission, status and overlap evidence under `.ascin/retained/case-intakes/handoff-lookup-dual/`. B01 passed individual Test Acceptance and was with Batcher at that observation.

They extend P3-08.8.4b–4e, whose durable records, manifests, compact context and frozen batch evidence are already implemented. They do not create another database or replace the existing access model. C14 remains a later code-organization change; these briefs own the change in what agents receive and retrieve.

## Keep future submissions simple

The owner wants the system to develop its own test plan and determine where and when the checks belong. For H03–H06, send only the brief ID/title and the **Submission** paragraph below. Do not append the audit, evidence examples, compatibility checklist, role-by-role directions, acceptance-stage reminders or a generic testing/routing suffix. Scoper, Tester, Reviewer and Flow must work those details out through their existing contracts and tools.

The longer Problem/Outcome/Evidence sections below remain planning and review notes, not an intake payload or pre-built test plan. They describe intended behavior without prescribing the system's actual checks. Keep necessary product constraints in the short submission, especially pinned authority and continuing tool compatibility. Dependencies and rollout sequencing remain in this operator queue; verify that prerequisites are deployed before submitting dependent work. This changes neither required acceptance evidence nor existing gate enforcement.

H01 and H02 keep their original admitted requests. Do not resubmit or change their scopes to adopt the shorter format mid-run.

## Compatibility rule for every case

Agents must remain able to invoke their registered tools throughout processing, including work admitted before an upgrade. No brief may disable the working path while waiting for a later brief to repair it. Keep existing operations, input formats, pinned contexts and receipt access usable while introducing the new path. New capabilities must go through the ordinary authorized registration path; knowing a lookup key is not a replacement for permission.

When a consumer needs a new capability: implement the provider additively, independently accept and deploy it, verify that it is enrolled and callable on the running route, then submit the consuming case. A source commit or planned companion patch alone is not an available dependency. In particular, H03/H04 must not require undeployed H01, and H05 must not remove inline material before its replacement reads are actually available. Preserve old callers through a supported compatibility path; any eventual retirement is a separate action after pinned callers have drained or an explicit supported conversion is proven.

Each affected case must provide evidence that a previously admitted worker and a fresh worker can still use their authorized tools, read required evidence and complete their normal handoff. Exercise calls during processing and after restart, not just package creation or initial startup. Keep tool invocation identity, grants and inspection evidence unchanged. These are outcome requirements; Tester chooses the concrete checks. A case that cannot satisfy them must be split or reordered before rollout, not released broken until the next case lands.

## What the current run demonstrated

A read-only audit of B01 at source `2ab6bf5aef234531c434c7136a4c4d89821d4932` found that Flow still builds agent-facing instructions from case material and then compacts them when a size threshold is exceeded. Core stores immutable handoff/manifest records, but appends their lookup pointer to those instructions. Making the whole old instruction blob retrievable does not make retrieval selective.

The stored Flow instruction JSON measured 2,649 bytes for Scoper, 5,400 for Tester, 4,115 for Coder and 3,912 for Reviewer. The Coder payload included 1,608 bytes of batch plan and 401 bytes of baseline binding. Reviewer received a 13-entry receipt inventory and prior stage outcomes. These measurements precede Core's appended read-first pointer and exclude shared role instructions and tool schemas. They are byte counts, not token counts. No worker/session IDs appeared as model-context fields in these samples; assignment identifiers did. Worker/session bindings already exist separately in Core.

The operator audit is retained at `.ascin/retained/handoff-audits/b01-20261204/audit.json`. Future agents must use registered case reads, not that operator-only export.

## H01 / P3-08.8.5a — Open the current assignment context through its job binding

**Problem.** An agent needs an assignment-specific starting point in durable data, without being sent an inventory of case, agent, predecessor and evidence IDs.

**Outcome.** The job binding and authenticated assignment resolve a small, immutable context entry with the current objective and named references to the relevant retained data. The system resolves case membership, role and worker provenance internally. Existing case-record mechanisms remain the authority for reads; a job ID alone confers no access.

**Evidence of completion.** A fresh worker finds the correct context with no manually supplied lane or predecessor IDs. Another case is denied. Restart, worker replacement and a later case-record update preserve the admitted snapshot. Old assignments and their existing context remain usable. The entry identifies relevant views without returning the whole historical handoff.

Add this lookup alongside the current handoff. Do not remove inline fields in this case. No dependency on another new brief.

## H02 / P3-08.8.5b — Put reusable handoff instructions in pinned role context

**Problem.** Flow expands reporting rules, blocker conventions, examples and standard stage instructions inside individual handoffs despite having versioned role guidance.

**Outcome.** Shared role context supplies the reusable instructions. Each case retains its particular objective and approved constraints separately. Guidance remains available to a new worker outside the source checkout and is pinned for the admitted assignment. Exact case-specific approval/routing contracts remain validated data rather than general guidance.

**Evidence of completion.** Two unrelated cases use the same pinned guidance without copying its long text into their case-specific handoffs. A fresh worker can retrieve the guidance and complete the standard report contract. Upgrading guidance does not change an already admitted assignment or silently replace immutable role registrations. The current instruction path continues to work during migration.

Publish and qualify the shared path first; H05 switches ordinary handoffs to it. Independent of H01 for authoring, so these can share a preparation batch.

## H03 / P3-08.8.5c — Retrieve the relevant test evidence on demand

**Submission.** Agents currently receive test receipt lists, prior outcomes and regression/candidate bindings in their handoffs. Let each agent retrieve only the test evidence relevant to its current task from the durable case store. Preserve the exact approved evidence, access boundaries and existing tool compatibility, including when a worker is replaced.

The following is planning context, not additional submission text.

**Problem.** Agents receive receipt inventories, prior test outcomes and active regression/patch bindings as handoff content instead of reading the evidence needed for their task.

**Outcome.** Through the assignment's retained context, an authorized role can find the active regression, candidate and required test results by purpose or criterion. It can inspect the exact underlying receipt or diagnostic when needed. Lane history, unrelated tool reads and superseded tests are absent from the default result but remain available when authorized and relevant. Flow continues to validate original evidence, not an agent-editable summary.

**Evidence of completion.** Coder and Reviewer retrieve the exact approved regression and candidate independently. Passed, failed and still-pending checks remain distinct. Corrected/superseded evidence cannot replace an approved gate implicitly. Large or irrelevant histories do not enlarge the selected result, cross-case reads are denied, and scratch cleanup does not remove the retained evidence.

Depends on deployed H01. Add the evidence view and validate it before H05 removes the inline inventory. Preserve existing receipt tools, custody and inspection requirements.

## H04 / P3-08.8.5d — Retrieve approved scope, decisions and pending criteria separately

**Submission.** Make approved scope, relevant owner decisions and outstanding acceptance criteria selectively readable from durable case data instead of repeating them in each handoff. Reads must stay bound to the assignment's approved snapshot. Preserve existing tool compatibility; editable notes must not change scope, authority or acceptance obligations.

The following is planning context, not additional submission text.

**Problem.** Original requests, batch-plan bodies, owner decisions and recovery history are carried in handoffs even when only one current instruction is relevant.

**Outcome.** The assignment context exposes the approved scope, selected plan revision, relevant decision and outstanding acceptance obligations as separate readable records. An agent can retrieve the full rationale or older decision when needed. Flow's route queue, owner authority and evidence ledger stay in their existing machine-owned records.

**Evidence of completion.** After a Mediator return, the receiving role finds the exact approved correction without reading all prior prose. Concurrent updates and restart cannot substitute a newer unapproved plan. Every batch-only criterion remains pending until its actual acceptance stage, without being demanded at an earlier stage. Another role's editable notes cannot alter those facts.

Depends on deployed H01. Add and qualify this view before H05 removes inline plans and histories. This case does not change any acceptance criterion.

## H05 / P3-08.8.5e — Make a minimal handoff the normal individual-case path

**Submission.** Make the normal individual-case handoff a job lookup key, a short current task and a pinned context reference. Agents should retrieve relevant saved briefs, plans, evidence and history on demand. Preserve existing assignments, working tool calls, permissions and evidence checks throughout the change.

The following is planning context, not additional submission text.

**Problem.** Compaction is mainly a size-triggered fallback, so saved case data is still included in ordinary prompts when it fits under the limit.

**Outcome.** New individual assignments normally receive the job lookup key, a short current task and the pinned context entry. Agent IDs, prior outcomes, receipt inventories, full briefs/plans and reusable examples are retrieved through the qualified paths. Core/Flow retain the assignment identity, grants, route and exact evidence bindings in the control envelope; those controls are not removed merely to shorten the model-facing text.

**Evidence of completion.** Compare equivalent small and history-heavy cases across a Tester return, Coder and independent Reviewer. Their initial handoffs omit the listed case bodies regardless of total size. Record initial bytes, selectively retrieved bytes and reads, and successful stage decisions. The normal bootstrap does not fetch the complete former handoff blob. Missing access produces a precise recoverable diagnostic, and admitted legacy assignments still resume. Independent review, owner approval and exact-input replay remain enforced.

Depends on deployed H01–H04. Limit the switch to individual-case prompts. Use the existing role and evidence access paths; no manual operator export may be required to continue.

## H06 / P3-08.8.5f — Use the same lookup pattern for batch agents

**Run disposition, December 5.** The first case was canceled after preserving reviewed source `eb3ec32`, its exact 29,770-byte patch, original regression and bounded evidence. Independent review, Compile and schema inspection passed. Release compatibility failed and recovery was blocked by malformed pinned-view reads. The saved source is now integrated with [B17](ARCHITECTURE-ACTION-BRIEFS.md#b17--make-pinned-case-read-contracts-consistent-and-recoverable) and corrected compact-context expectations for the next rollout. Individual installed acceptance and all eight combined-build assertions remain open.

**Submission.** Give batch agents the same minimal handoff and selective durable-data access as individual-case agents. Preserve frozen membership, case-generated test programs, approved criteria and separate member evidence. Existing tools and access controls must keep working across restart and scratch cleanup.

The following is planning context, not additional submission text.

**Problem.** Individual prompt cleanup alone leaves Implementer, Batch Reviewer and Batch Test Acceptor receiving large frozen member bundles and histories inline.

**Outcome.** A batch assignment retrieves the relevant member evidence, approved programs/plans and composition or acceptance state from its frozen batch revision. Its prompt carries the current task and retained lookup reference. Stable case/member identities and provenance remain in Core's records. Tester-authored programs and automatically enrolled utilities remain usable through the ordinary registered tooling and scoped results inbox.

**Evidence of completion.** A two-member run uses different Tester-authored checks and a fresh Batch Test Acceptor after scratch reclamation or restart. It retrieves the exact frozen programs, runs them and inspects member-scoped results without an operator copying context. Missing, failed or uninspected required evidence cannot pass acceptance. A later draft revision cannot change the admitted batch's member context. Record prompt and selective-read volumes while preserving publication, production behavior and cleanup gates.

Depends on deployed H03–H05 and the existing frozen batch records. This changes the batch prompt/retrieval path; it does not weaken Verify or acceptance, recreate the results store, or hard-code actions for a particular issue.

## Recommended next delivery groups

| Priority | Separate cases | Why they belong together | Release boundary |
| --- | --- | --- | --- |
| A | H01, H02 | Add the assignment entry and reusable guidance without removing the working path. | Deploy the new lookup/guidance first. If B01 remains in a draft, it can join this group after independent acceptance; its acceptance requirements stay intact. |
| B | H03, H04 | Add the two selective case-data views using the deployed entry. | Deploy both views before prompt consumers require them. Keep old handoffs usable. |
| C | H05 | Switch ordinary case prompts after all lookups are available. | Rehearse the individual role chain and a return/restart before activating the new default. |
| D | H06 | Extend the qualified pattern to the separate batch-role path. | Prove the composed two-member path and preserve all acceptance obligations. |

Author H01, H02, H03, H04, H05 and H06 in that order; each remains a small independently accepted case. The groups are recommended release boundaries, not approved deployment requests. Avoid placing a consumer in the same release as a prerequisite it must use to author its own case. B02 stays in the backlog immediately after this prioritized sequence; it is not canceled or marked complete. The previous B01/B02 first-batch suggestion is superseded by this order.

These actions are scoped to Ascin's general handoff contract. Apply them across cases, not as a B01-specific prompt exception. Tester determines the concrete regressions and installed checks; the observable outcomes above define what success must establish.
