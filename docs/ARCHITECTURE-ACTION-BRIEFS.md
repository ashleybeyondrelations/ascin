# Small actions from the December architecture reviews

Prepared December 4, 2026 against `2ab6bf5aef234531c434c7136a4c4d89821d4932`.

These are problem descriptions for future Flow cases, not implementation instructions or submitted jobs. Each action has one observable outcome. Tester develops the checks during the case; Reviewer decides whether they prove the stated outcome. A required installed or combined check remains explicitly pending until its assigned acceptance stage. It must neither block an earlier stage for unavailable evidence nor disappear from final acceptance.

**Simpler intake.** Submit the brief's problem, desired behavior and essential compatibility constraints. Keep dependencies, suggested evidence exercises and delivery groups as operator planning notes. Do not append testing schedules, role-routing instructions, example packets or a stock acceptance-stage reminder. The system should produce and route its own test plan through the existing contracts. For the next handoff cases, the explicit short **Submission** paragraphs in [H03–H06](HANDOFF-LOOKUP-BRIEFS.md) are the complete intended request text. H01/H02 remain on their original admitted scope.

The original reviews are preserved unchanged: [support programs](archive/architecture-review-20261204/Ascin-External-Program-Review.md), [architecture](archive/architecture-review-20261204/Ascin-Phase-3-Architecture-Review.md), and [batch rollout](archive/architecture-review-20261204/Ascin_Batch_Rollout_Review_2026-12-02.txt). They examined older commits. Their measurements and fault reproductions describe those sources, not the current installation.

## Direction and refinements

**Current cases, December 6.** B06 and B07 are submitted with concise problem/outcome requests and signed callbacks to the originating thread. Both are confirmed at Scoper on deployed source `0d91095`. B05's source-disposition prerequisite is deployed; B20/B21 are also deployed. Next: follow the two independent cases through acceptance and placement before deciding on delivery. This does not reopen or accept the rejected B04/B05 revision-5 attempt.

**Current maintenance priority, December 5.** The owner paused rollout to address storage. The runtime-only trimming utility and lifecycle cleanup are split into [R01–R06](#runtime-recovery-and-retirement-current-maintenance-priority), with the operating boundary and event rules in the [runtime data retirement plan](RUNTIME-DATA-RETIREMENT-PLAN.txt). R01–R06 have been implemented directly for the authorized storage maintenance rollout; no separate Flow cases were submitted. Preserve compatibility while replacing repeated status storage and retiring canceled job data. Committed source and a small private operational configuration kit reproduce the runtime. Each utility must verify an external backup of its job data before removing it.

**B14 source status.** [Owner-signed responsibility for a specific unsupported test](#b14--apply-owner-signed-responsibility-for-a-specific-unsupported-test) and the imported batch features are in pushed source. Production Core completed the prior cutover before the pause. The owner has now authorized the storage maintenance rollout and retired the obsolete integrated batch jobs. B14 keeps an excluded test unproven. This status does not mark the old blocked managed batch accepted.

**Queue update.** The [selective-lookup/minimal-handoff briefs H01–H06](HANDOFF-LOOKUP-BRIEFS.md) follow B01. H01/H02 are deployed and H03/H04 are submitted. The H03 run exposed [P3-07D.1a, failed disposable reservation recovery](../IMPLEMENTATION-BRIEFS.md#p3-07d1a-reconcile-a-failed-disposable-reservation-before-deploying-a-revised-candidate), now the next new case before H05/H06. Preserve active scopes and the prerequisite deployment boundaries. These preparation/view/individual/batch delivery groups supersede the original first-batch recommendation below. B02 remains pending after that sequence. H01–H06 extend the shipped case-store work; C14 below remains a later method-extraction refactor and must not duplicate their prompt behavior change.

Keep one repository, standalone Core and SQLite. Make build/test capabilities reusable through their registered contracts. Flow owns workflow choices; Core validates authority, evidence and admission; receivers reconcile effects on their actual targets. Retain the durable case records and compact references just deployed rather than introducing another case-data store.

Fix delivery correctness before reorganizing directories. Define package membership before moving consumers. Preserve old entry points while callers migrate. Move one routing decision only after comparison with the existing decision. Keep all admitted cases on their pinned contracts throughout an upgrade. A batch must finish in a usable state: no intermediate release may require an unimplemented next brief to keep today's route running.

**Dependency-first tool compatibility.** Apply this to every brief and batch: agents keep invoking registered tools while their cases are processing. Add, independently accept, deploy and verify a needed provider capability before submitting a consumer that relies on it. Preserve old operation/input contracts and pinned callers during migration. A provider merely present in source or scheduled for the same future batch is insufficient. Verify old and fresh callers through tool use, evidence reads and restart before retiring a compatibility path. Split or reorder any action whose intermediate release would require a later fix to restore the workflow.

Treat the suggested directory tree as a possible destination, not a reason to move every file. The launcher and test helpers already have shared sources in places; the remaining issue is explicit ownership and packaging across consumers. Defer broad Rust module moves and example/portal rearrangement until a concrete consumer needs them. Keep ordinary examples ordinary and keep registered historical probe paths compatible.

Podman stays the normal test environment, native compilation stays available, and the enrolled shared disposable remains the reserved option for host/upgrade tests. Optional VM support remains explicit; extracting its helper does not make QEMU a default or a prerequisite for ordinary cases. Remote Python tool workers are distinct from the deprecated leased Cargo build proposal; these briefs do not revive build offloading.

## Reconciliation with current code and existing briefs

| Review finding | Current assessment | Treatment |
| --- | --- | --- |
| Scope-routing regressions omitted from release execution | Already listed in `tests/git_source.rs`, including `validated_scope_routing.py`; current qualification passed. | No duplicate coding brief. Retain coverage during changes. |
| Durable records, compact handoffs and retained composition repair | Implemented in P3-08.8.4a–f and deployed on schema 47. | Reuse those records and tools. Do not reopen them as missing foundations. |
| Exact-input receipt reuse | Current `BatchTargets.reusable` returns a succeeded receipt after checking only job/tool. A local exercise returned the old receipt for changed regression input. | B01. |
| Unknown publication effect | Current Git errors still become `ValueError`; the receiver can durably cache that error. This is a current source trace, not a new live fault reproduction. | B02 extends P3-07A.3b. |
| Cancellation with an admitted external effect | `member_cancelled` exempts an existing promote operation, but not prepare or publish. | B03–B04 extend P3-07A.3c. |
| Published source survives installed rollback | Recovery switches the installed release; ancestry coverage is not an accounting of failed published changes. No complete source-disposition guard was identified. | B05–B06 extend P3-07A.3d. Reproduce before implementation. |
| Production acceptance proves identity only | Outdated as a blanket claim: production requests/checks, per-member observations, temporary registrations and missing-check rejection now exist. | Keep P3-07A.3d.1 as live proof. A fresh consumer/job is still required when the criterion calls for one. |
| No batch mediation or conflict/migration authoring | Partly superseded: current composition repair, Migrator mediation, disposable repair and utility/program requests exist. Several other nonpassing planning/acceptance paths still reject. | B07–B08 address only the remaining continuation gaps; preserve working paths. |
| Deferrals/splits have no consumer | Superseded in part: Core has managed follow-up groups and Flow calls `/batch-followup-queue`. A scope-only deferral still funnels into replacement work rather than a narrow resolution of the unchanged version. | B09; do not rebuild split orchestration. |
| Packaging and change detection disagree | Reproduced locally: adding only `flow/lib/helper.py` was missed by `changed`; `package` rejected its nested filename. | C01 before physical moves. |
| External worker depends on checkout layout | Current client invokes `../src/python_worker.py` and imports `receiver.request`. | C05–C07, scoped to deployed clients and dependencies. |
| Scheduler cost grows with history | Current query plan scans `issues` and sorts; the touch update still calculates a table-wide maximum. | S01–S02, Phase 5, with new measurements rather than reusing old timings. |
| Worker presence and repeated migration reads | Current polling renews presence every cycle; renewal replaces readiness rows. Migration inspection still reads each script per catalog call. | S03–S04. |
| Git work holds Core's shared DB lock | `utility_proposal` calls the Git-reading helper while holding the mutex. | S05, preserving authority revalidation. |
| Java/JavaScript support | Existing compile/evidence contracts remain Ascin-specific. No product build is inferred from the review's illustrative Gradle choice. | W01–W03, then W09–W11 using fixture projects and their actual wrappers/lockfiles. |

Verification for this reconciliation: source inspection; isolated receipt-reuse exercise; a temporary two-commit packaging fixture; and `EXPLAIN QUERY PLAN` on the actual Flow schema. No production fault was injected. These planning checks do not establish the outstanding managed two-member rollout or its historical member assertions.

## Runtime recovery and retirement: current maintenance priority

**Current cancellation and backup rule.** The owner requires explicit job cancellation before database compaction/removal. Flow coordinates each owning utility's verified external backup and cleanup. Accepted jobs remain intact until canceled. The [current policy](RUNTIME-DATA-RETIREMENT-PLAN.txt) supersedes the earlier draft event timing and no-backup proposal below. Reusable API/utility registrations, permissions, validation/member ledgers and minimal replay/reconciliation state remain operational data.

Each submission below is a small problem statement. The linked plan supplies operator sequencing and retention rules; agents still develop their own test plans. The owner authorized implementation and rollout. Install compatible providers before retiring old payloads; use the signed maintenance path for live data.

### R01 — Recover a clean runtime without old case history

**Submission.** Make a clean working Ascin installation recoverable from committed source and a small protected operational configuration kit. Preserve required identity, authority, selected reusable capabilities, remembered owner policies and current release metadata without carrying old case graphs along with them. Show what is source-replayable and what minimal private configuration must be exported. Keep secrets out of Git.

**Observable outcome.** An isolated fresh bootstrap can enroll and use the necessary Core, Flow and receiver operations without importing historical case/stage databases. Nonstandard configuration has a self-contained authorized replay description; a projection file does not invent authority.

### R02 — Stop storing full status snapshots on every poll

**Submission.** Make routine status observation small and bounded. Waiting for an unchanged case or owner decision should not generate permanent full-history snapshots every few seconds. Fetch detailed receipts explicitly when needed, preserve existing callers, and avoid retaining the same large outcome separately in Core results, packets, retry storage and Flow replies.

**Observable outcome.** A long unchanged wait has bounded storage growth, while transitions and detailed authorized reads remain available. New compact providers are deployed before callers switch; duplicate attempts retain correct replay behavior.

### R03 — Build a compact runtime or lifecycle database safely

**Submission.** Provide a preview-first trimming utility that can build an inactive compact Ascin database containing only its runtime configuration, or runtime plus explicitly needed active work. Retire obsolete case and stage data across all stores without weakening authorization, immutable records, active retries or unresolved effects. Retired receipt identities have explicit behavior.

**Dependency.** Use R01's keep manifest and R02's bounded status path. The preview reports what will remain, what will be removed, actual consumer holds and temporary space required. Building a candidate must not modify the running database.

### R04 — Validate and install a trimmed database

**Submission.** Make a validated compact database usable through the supported maintenance path. Check that it can run Ascin with the expected permissions, tools, current release, callback enrollment and restart behavior before switching. Recheck pending effects and consumer holds; keep a bounded recovery option and verify disk space is actually reclaimed.

**Dependency.** R03 produces the candidate. A failed check leaves the current installation usable; the utility must not make multiple full history copies to prove that history was removed.

### R05 — Retire case and batch data at lifecycle checkpoints

**Submission.** Automatically release reproducible worker/build/test caches when their consumers finish. Job data stays until explicit cancellation. After cancellation and effect reconciliation, Flow asks each owning utility to export and verify its job data outside SQLite, then remove only that backed-up data. A canceled batch does not implicitly cancel its members. Preserve runtime registrations, permissions, reusable baselines and replay guards, and resume unfinished owner cleanup after restart.

**Dependency.** Deploy the retirement and compatibility support from R01–R04 first. The [plan's lifecycle checkpoints](RUNTIME-DATA-RETIREMENT-PLAN.txt) distinguish combined test acceptance from outstanding publication/deployment and define shared-member cancellation behavior. Cleanup must never delete another consumer's source or claim an unproven test passed.

### R06 — Share immutable artifacts and enforce storage budgets

**Submission.** Avoid duplicate immutable binaries and reclaim unused artifacts, environments and build/rehearsal caches after their last consumer releases them. Use verified content sharing where safe, keep writable state independent, and make cleanup limits and free-space reserve part of central settings. Low space should trigger bounded reclamation before new expensive work is admitted.

**Dependency.** Integrate with R05's ownership/consumer tracking. Keep current installation and a bounded rollback; an unused cache must not retain a binary forever. Record a short cleanup result rather than archiving every removed payload.

**Suggested delivery groups.** R01 and R02 can be prepared together. R03 precedes R04. R05 and R06 follow the deployed retirement providers. Every intermediate release must keep the existing case/tool route usable; no brief is submitted by this plan.

## Batch correctness: Phase 3 extensions

### B17 — Make pinned case-read contracts consistent and recoverable

**Status.** Implemented in the B03/H06 source integration for the next rollout. Assignment-local guidance preserves immutable v1 registrations. Matching redundant selectors remain compatible; field-specific errors preserve authorization and pinned views. H06's compact-context compatibility checks are updated with its source.

**Submission.** Make reading pinned case-data views reliable through the existing tools. Keep the advertised read contract, shared agent guidance and Core validation consistent so authorized workers can retrieve their current assignment's evidence and correct invalid arguments locally. Preserve snapshot boundaries, permissions and replay behavior, and distinguish malformed calls from missing or forbidden evidence.

**Problem.** An authorized Deployer can repeatedly fail to read an existing recovery view because it adds a `purpose` selector that Core rejects for assignment snapshots. The tool reports the generic message `case view outside admitted snapshot`. Mediator interprets that message as a missing-authority problem, and repeated owner approvals and corrected routing instructions leave the read failing. The worker cannot inspect the actual deployment failure or reconcile its original target.

**Outcome.** Give each supported read mode a clear contract that workers can derive from the admitted context and advertised tool guidance. A valid current-assignment reference must remain usable through the ordinary reader. Handle optional fields consistently with the selected read mode. Identify an incompatible field precisely and provide a bounded, actionable correction while the assignment can still continue. Preserve existing purpose-based selective views and calls already admitted under the current contract.

Keep guidance, validation and diagnostics aligned across Deployer, Mediator and the other roles that use the same reader. A corrected read uses a fresh invocation identity and retains the failed call as evidence. Distinguish malformed arguments, unavailable records, wrong revisions and actual permission failures. Preserve the exact assignment/case/source binding, immutable snapshot, cross-case restrictions and independent evidence requirements. Owner authority already granted to the same case remains recorded as the format error is corrected.

**Evidence of completion.** Fresh and reused workers can discover and read their own pinned views, including deployment recovery, after a malformed call and across a return or restart. Genuine unauthorized reads remain denied. A recovery worker can then inspect the referenced bounded release-check log and original deployment receipt through existing tools, keeping target reconciliation and the case's required acceptance checks authoritative. Tester chooses the concrete checks.

**Case example.** Canceled H06 used deployed source `e9667d2`. Its recovery records existed at revision 1. Deployer repeatedly submitted `purpose` with `section` and `revision`, and Core rejected the request before the authority check. Mediator supplied the correct two-field procedure, but subsequent Deployer turns repeated the invalid selector and returned to an owner gate. The saved release also failed compatibility checks in `tests/compact_context.py`, which still expected inline batch context. Those release failures remain separate work for the H06 retry. Retained source, regression and bounded evidence are under `.ascin/retained/deferred/h06-minimal-batch-handoff/`; the external copy is under `bey/agents/ascin/deferred-code/h06-minimal-batch-handoff/`. These historical details explain the problem. The new case should work for arbitrary authorized assignments.

Parent: H03–H06 and P3-08.7 recovery. Install before the next managed retry. Preserve H06's original regression and eight open combined-build checks. Source implementation replaces the planned standalone submission; installed proof remains due.

### B18 — Discard cleared batch work without requeueing its members

**Status.** Implemented for the next rollout. The operator's explicit `Discard` disposition atomically cancels a case-owned intake and removes its placement. Cancellation also reconciles already-relocated open drafts; active frozen attempts and unresolved holds remain authoritative. Shared intakes are rejected for individual discard rather than canceling another case. Normal deferral remains available. Owning retirement removes closed membership references after backup, retaining replay fences and genuine consumers.

**Submission.** Make owner-requested batch discard and cleanup reliable while preserving intentional deferral. Clearing canceled or already-integrated work must close its live batch memberships and prevent automatic follow-ups from placing it in another draft. Preserve other active members, unresolved operation holds and the evidence needed for recovery. Keep the result consistent across concurrent scheduling, retries, restart and data retirement.

**Problem.** The current revision API expresses member removal as a deferral with a next owner. A `Batcher` deferral automatically relocates accepted work into a fresh draft. When clearing a batch and canceling its member jobs in separate steps, the follow-up consumer can relocate a member between those steps. Removing the original batch then leaves the replacement placement active. That placement can also keep the canceled case data held against retirement.

**Outcome.** Give clearing/discarding work a durable disposition that the coordinator and owning cleanup utilities honor throughout the lifecycle. Prevent eligibility or follow-up admission for the affected discarded work before a replacement placement can appear. Close or remove its applicable live memberships, deferrals, follow-up state and parent/child links as a consistent, recoverable operation. Retained historical records expose their terminal disposition and remain excluded from ready drafts and scheduling.

Preserve deliberate deferral and relocation for work the owner intends to continue. Canceling a parent delivery by itself preserves unrelated accepted member work unless the owner's instruction also discards those members. A canceled member must not acquire a fresh live placement from an earlier queued or replayed follow-up. Respect still-running preparation, publication, deployment and shared-dependency reconciliation before releasing their holds or deleting their data. Keep other jobs and the frozen membership of an active unrelated batch intact.

Apply the same disposition during normal execution and owning-utility pruning. Cleanup and foreign-key preservation must retain genuine active consumers while allowing discarded membership and follow-up data to settle. Restart, duplicate requests and delayed callbacks preserve one discard result. Expose any remaining reconciliation hold and its reason so the operator can tell why cleanup is incomplete.

**Evidence of completion.** Clear a draft while a follow-up is eligible to run, including a concurrent scheduling attempt and restart between disposition and cleanup. Discarded members remain absent from new ready drafts and cannot be silently requeued. Existing replacement placements for already-canceled work can be reconciled and closed. A deliberately deferred member can still relocate normally, and unrelated accepted or active work remains usable. Tester chooses the concrete checks.

**Case example.** The earlier B11/B12 batch was cleared by a revision with `next_owner=Batcher`, followed by job cancellations. The live follow-up records contain the clear reason and completed relocation groups for both members. B11 was placed in the new draft later joined by B03; B12 entered another new draft. Both origin jobs are canceled, and the original batch job is retired. This demonstrates replacement placement during the clear sequence. Diagnostic evidence is under `.ascin/retained/diagnostics/batch-clear-requeue-20261205/finding.json`. Use this history as context for the general lifecycle fix.

Parent: B03–B04 effect reconciliation, B09 deferrals and R05 owning-utility cleanup. Integrate and install alongside B17/B19. Source implementation replaces the planned standalone submission; live workflow verification remains due.

### B19 — Retain exact parent evidence for a utility child

**Submission.** Give a generated utility child durable access to the exact parent plan and recipe it needs, without copying them into every handoff or authorizing unrelated batch data. Preserve the link through mediation, owner continuation and restart. Repair waiting children created before this binding existed.

**Problem.** B03's utility Mediator included the parent partial recipe in a diagnostic proposal. The next assignment failed with HTTP 500 because manifest projection could not establish custody for that parent artifact. The child had also needed an owner clarification for assertion IDs already present in the frozen parent plan.

**Outcome.** Core materializes a reviewed dependency section from its own stored parent/child link and frozen member plan. Import only the exact settled recipe's invocation, digest and size. Make the section discoverable through the child manifest and preserve it immutably. Report text alone must never create access to another case's artifact.

**Status.** Implemented with B17/B18 for the next rollout. Regression coverage reproduces the nested diagnostic failure, verifies resumed manifest projection and exact approved assertions, and rejects unrelated-case access, changed content bindings and ambiguous parents. Utility authoring, independent review, signing and activation remain required; this change does not create the missing live deployment controls or waive a test.

### B20 — Carry every approved member dependency into a shared utility child

**Source status.** Implemented in the authorized integration rollout. Explicit selected dependencies, bounded legacy repair, paged custody, registered-tool reads and same-parent utility activation are covered by targeted regressions. Existing single-member inputs remain supported. Normal future requests declare their full selection at admission; the recovery endpoint allows one guarded legacy v1-to-v2 repair and exact replay.

**Submission.** Let a generated utility child work for several members of the same frozen batch. Give it durable, scoped access to the approved plans, assertion IDs and exact evidence required by its request, so it can proceed without an owner copying missing criteria into a handoff. Preserve existing tools, single-member children, authority boundaries and required acceptance checks.

**Problem.** A utility request can describe work for several members, while its structured dependency and child view name only one member. The child then asks the owner for criteria that already exist in the frozen batch. More prose in the request does not supply validated access to those records.

**Outcome.** Represent the requested member/assertion dependencies explicitly and validate them against the same frozen revision and candidate. Expose the selected approved plans and exact authorized evidence through the child's durable catalog. Keep shared instructions concise and retrieve the case data through registered tools. Free text must not expand authority, change acceptance scope or substitute an approved plan. Link approved interaction criteria when present; otherwise let the normal planning/review path develop interaction checks against the existing member requirements without claiming a new product requirement was approved.

Add the provider and compatible readers before new requests depend on them. Preserve current single-member requests and admitted snapshots. Recover a waiting child through a new validated binding/assignment rather than overwriting its immutable earlier view. Utility authoring, independent review, signing and activation must still precede automatic resumption of the same parent batch.

**Evidence of completion.** A shared child finds the two selected members' criteria and required evidence without an owner export, survives a return/restart, and lets the frozen parent resume after normal utility activation. Changed revisions, mismatched artifacts, unapproved assertions and unrelated members remain denied. Existing single-member children and their tools continue to work. Update the affected regressions, scripted workers and rehearsal setup together; Tester chooses the checks.

**Case example.** B04/B05 revision 5 composed at `13dc002`. Implementer requested `utility.compare-observation.v1` for eight B04 and six B05 assertions. The child received B04's plan through B19, while the approved B05 plan remained in the parent. Scoper correctly requested clarification. This example motivates the general dependency fix; its fourteen assertions are not the new brief's prescribed test plan. Run evidence: `.ascin/retained/batch-runs/b04-b05-r5/utility-context-gap.json`.

Parent: B19 and the frozen batch evidence/utility-enrollment path. Implemented directly for the authorized rollout, not submitted as a new coding case. No test is waived by this brief or its temporary owner clarification.

### B21 — Resume an owner-narrowed batch without corrupting optional plan data

**Source status.** Implemented in the authorized integration rollout. The projection preserves missing optional fields; replacement planning follows the blocked planner occurrence, or no parent for a member-origin dependency. Real HTTP regressions cover dispatch, replay/restart, frozen records, malformed metadata, shared dependencies and authority checks. The historical revision-5 rejection is not reopened or rewritten.

**Submission.** Let a batch continue through independent planning after the owner accepts responsibility for one unsupported test. Preserve optional plan data, the original frozen members and the exact owner decision so the continuation cannot reject a valid plan or silently change other acceptance requirements. Keep existing tools and already admitted cases compatible.

**Problem.** A valid owner waiver can be recorded successfully, then its effective-scope projection introduces an invalid optional field. Utility discovery rejects that projected plan before the replacement planner can run. The owner decision exists, but the managed continuation has failed.

**Outcome.** Derive the effective plan without changing the original frozen records or manufacturing malformed optional metadata. Keep the meaning of absent, empty and supported legacy optional forms consistent across scope projection, utility discovery and downstream readers. A waiver removes only its exact bound criterion from the required checks and labels it owner-assumed and unproven. Preserve every other member, assertion, source/evidence binding, shared utility dependency and unresolved-effect hold. Genuinely invalid data must still be diagnosed rather than accepted as an empty dependency list.

The same authenticated decision should resume the normal independent planning/review path once, with consistent results after restart and replay. Keep case-only decisions bound to their named candidate and revision; do not silently reuse them for a changed attempt or create a standing exception. Historical rejected attempts remain attributable; any supported recovery must retain their failure and require the appropriate fresh admission/authority rather than rewriting terminal records.

**Evidence of completion.** A planner-generated utility request can be waived when its frozen member has no member-level utility-request array, and the replacement planner is dispatched without a false format rejection. Existing explicit request arrays and supported legacy representations still work. Check unchanged frozen records, the remaining required criteria, exact decision replay, restart, and dependencies shared with another criterion. Update affected source regressions, scripted responses and rehearsal setup together. Tester chooses the concrete checks.

**Case example.** In B04/B05 revision 5 at `13dc002`, the owner waived only `hold-original-publication` through the authenticated Core interface. The scope projection turned B04's absent `utility_requests` into `null`; discovery then rejected the batch with `invalid utility request in a frozen acceptance plan`. The decision remains owner-assumed and unproven, and thirteen assertions remain required. Diagnostic evidence: `.ascin/retained/batch-runs/b04-b05-r5/waiver-resumption-failure.json`. The affected owners are `owner_test_scope::overlay` and `production_batch::dispatch_member_utility`; the example is context, not a pre-built acceptance plan.

Parent: B14 owner test scope and the batch utility discovery/continuation path. Separate from B20's multi-member child access. Install before another waiver-dependent batch attempt. Implemented directly for the authorized rollout, not submitted as a new coding case.

### B14 — Apply owner-signed responsibility for a specific unsupported test

**Status.** Source is implemented, pushed and qualified with the imported batch features. Remaining production Flow rollout is owner-paused. R01–R06 are now the operational maintenance priority. Manual source integration did not mark the original blocked managed batch accepted; preserve B14's unproven/owner-assumed distinction.

**Submission.** Let the authenticated case/batch owner narrow the test scope when the system lacks the capability to perform a specific check. Present the exact unproven test, the missing capability and the impact, then let the owner explicitly accept responsibility for that test on the named candidate and batch revision. Store and apply that decision through all remaining gates so the batch can continue with its other checks. Keep the excluded test visibly owner-assumed and unproven, with its evidence and follow-up retained; never represent the sign-off as a passing test. Offer an explicit remember option that makes the same scoped owner decision available to future Mediators through a durable shared exception store in the project SourceSet. Without that option, do not add an entry to the shared exception file.

**Problem.** Batch `approved-batch-68f73aae4f5fff47a4067cf32cad8a04a661` composed successfully but waits for a utility whose disposable publication-fixture provider is unavailable. The owner requested taking `uncertain-publication-stays-open` outside this batch. Core can record a continuation on the utility child's Mediator gate, but the frozen parent requirements and utility dependency have no corresponding narrowly bound owner-responsibility disposition. Instructions alone cannot change the acceptance obligation.

**Outcome.** Give Mediator and the owner interface a validated proposal naming the exact case/member, criterion, capability diagnostic and evidence, frozen candidate/source, batch/revision, and the explicit responsibility the owner would accept. Core authenticates the authorized owner and records an immutable decision bound to that proposal, actor and UTC time through the existing owner connection. Approval applies the narrowly revised acceptance scope once; an agent, utility child or ordinary report cannot grant the exception. Keep an attributable link from the original requirement to the owner's decision and any later superseding decision. An owner instruction can prepare the proposal, but only an exact authenticated sign-off activates it.

**Optional remembered exception.** Present two explicit choices: this case/batch only, or remember the approved exception for future matching work. Default to this case/batch only. Only the owner's explicit remember instruction authorizes a shared entry; silence, a local continuation or an agent recommendation does not. Keep every decision's normal Core audit record, but do not add, update or refresh an exception-file entry when remember was not selected. The current owner's request to defer the B02 test is not by itself a remembered-policy approval.

Maintain a durable, versioned owner-exception file as an enrolled project SourceSet resource, available through scoped reads to all authorized individual and batch Mediators, including fresh and replacement workers. Reuse the existing project data/SourceSet and Core decision mechanisms rather than storing policy only in a lane, handoff, scratch directory or local transcript. Each remembered entry identifies the project/owner authority, exact test meaning and matching conditions, excluded proof scope, concise reason, owner-responsibility statement, originating signed/authenticated decision receipt, policy revision and creation/supersession/revocation metadata. Permanent means effective for matching future work until explicitly revoked or superseded; no repeated owner question is needed for an unchanged match. Keep unrelated projects and owners outside that authority.

When Mediator encounters a blocking test, read the current authorized exception-store revision before requesting the same owner decision again. A valid matching standing exception lets it propose the narrowed route with that entry and decision receipt cited. Core validates the policy's provenance, authority, match and current revocation state before applying it to the particular case/batch. A file edit or a similar test name alone grants no exception. Each application gets its own durable receipt binding the policy revision to the candidate, batch revision and precise excluded criterion; all later gates consume that binding. Changed test meaning or conditions outside the remembered scope require a fresh owner decision. Keep old SourceSet revisions readable for historical evidence while checking the current policy state before a new application, so revocation is effective and active assignments do not silently rewrite their admitted context. Unsupported or unreadable policy yields an explicit diagnostic and normal owner routing, not an assumed exception.

Flow, Core and the acceptance/deployment receivers must consume the same effective requirement set. Support this decision on an already frozen, waiting batch without discarding the composed source, successful receipts or unrelated members. Reconcile and retire the specific utility dependency only if no remaining criterion needs it; preserve shared dependencies and any still-running admitted effects. Revalidate the adjusted plan through the existing independent route. All remaining checks, source/receipt integrity, execution permissions and independent-review gates remain enforced. A test that actually failed is a different disposition and must not be silently relabelled as unavailable capability.

**Continue the existing blocked batch.** The implementation must resume `approved-batch-68f73aae4f5fff47a4067cf32cad8a04a661` from its existing waiting state after rollout, with all three placements and composed commit `a50bd3ea151692d6d2e88d0fb77e3657f177b130` retained. Cover the current utility child `batch-utility-case-1bb3ff7d92673d38d2172e11e614dd1b98b0c308`, whose latest owner gate is `occ-0974d2923c1a216559b01f6d82f080eedce6`. Verify these identities and live state before application. The precise continuation is criterion-level scope adjustment for B02's `uncertain-publication-stays-open`, not whole-member deferral, batch cancellation or a successor case.

Use the saved authenticated owner continuation on `occ-00e09170de0f7d4fb4e0fcb54496ac3bc81d` as decision provenance. Validate its exact applicability; if the new explicit responsibility contract needs information the old decision did not contain, request only that missing sign-off once, with a bound proposal. Never silently reinterpret the earlier deferral as broader responsibility or remember permission, and never ask the same already-satisfied scope question at subsequent gates. Retain the original frozen requirements and attach a versioned, validated effective-scope decision rather than editing historical snapshots or receipts in place.

Apply the exception and reconcile the parent utility wait durably as one recoverable transition. Detach or settle only the no-longer-required dependency after its admitted effects settle; the child shares the originating job and must not cancel that member/job. Keep its source, reports and pending follow-up. Return the parent to the appropriate test-planning/independent-review step on the retained composition; do not require utility activation for the excluded criterion. Reuse receipts still valid for the effective inputs and renew only those whose bindings changed. Continue through combined acceptance, publication readiness and deployment with every other member criterion intact. Prove compatibility with this pre-upgrade batch/child state, including restart between decision application, dependency reconciliation and dispatch. The terminal result must expose the narrow owner exception and must not count the deferred test as system-proven.

Status, combined acceptance, publication/deployment summaries and retained release evidence distinguish tests passed by the system from tests explicitly assumed by the owner. Later gates must honor the exact accepted exception rather than re-opening the same missing-capability gate. Changed candidate, criterion, membership or batch revision must trigger explicit applicability validation against any remembered policy, or renewed approval when outside it; never carry a stale case-only exception silently. Restart and replay preserve one decision and one continuation. Retain the original test and missing-provider work as a traceable follow-up, without automatically authorizing that work or claiming it was done.

**Evidence of completion.** A frozen batch blocked on one unsupported test can proceed after the correct owner's exact sign-off while other criteria remain enforced. Rehearse the retained three-member batch and its actual utility-child owner gate, including the previously recorded continuation; show the same batch resumes without losing a member or reopening the excluded-test gate. Forged, wrong-owner, wrong-test, stale-source and cross-batch decisions fail precisely. Duplicate delivery and restart do not repeat effects; unresolved provider/tool effects remain reconciled. Final evidence shows the owner-assumed exception as unproven. Prove case-only approval leaves the shared exception file unchanged, while explicit remember creates one durable entry visible to fresh individual and batch Mediators. A later matching case applies it without another owner gate; a different test, unrelated owner/project, altered file, revoked entry or changed meaning cannot reuse it. Concurrent updates and restart preserve policy history and once-only per-case application. Tester chooses the checks.

Parent: P3-08.7 owner-approved scope changes, B09 scope-only deferral and current batch acceptance. Extend the existing Core decision/receipt model; do not patch frozen records manually or weaken gates globally. Establish compatible decision storage, validation and downstream consumers before enabling the new route. Source evidence and the recorded owner deferral are retained under `.ascin/retained/batch-runs/b02-sidebar-h05-r20/owner-test-deferral.json`. Implemented locally December 5 with the retained three-member batch code; focused real-Core tests and the copied current-batch continuation pass. Full release qualification and deployment remain pending. No separate Flow case was submitted.

### B01 — Match all inputs before reusing a batch receipt

**Problem.** A succeeded batch operation can be reused after its requested inputs change.

**Outcome.** Identical replay returns the original receipt; changed input under the same identity is rejected before it can count as evidence. Historical receipt inspection remains possible after execution authority expires. Restart after the effect but before acknowledgement does not repeat the effect.

Parent: P3-07A.3a. Existing owner: `flow/native_batch.py` and Core replay validation. Independent of other new briefs.

Run: submitted December 4 as `b01-exact-batch-receipt-reuse` on the schema-47 production Flow. Intake succeeded, signed originating-thread opt-in was recorded, and the first confirmed stage is Scoper. Evidence: `.ascin/retained/case-intakes/b01-exact-batch-receipt-reuse/`. Batch delivery remains a separate request.

### B02 — Keep uncertain Git publication open for reconciliation

**Problem.** A push may succeed while its acknowledgement and immediate readback fail, leaving a permanently cached failure.

**Outcome.** The original publication remains unresolved until the remote can be observed. An exact candidate match settles once; an observed different head takes the existing stale-source route. An unavailable read is not treated as proof of failure or permission to republish blindly.

Parent: P3-07A.3b. Preserve its existing fast-forward, source and acceptance guards.

### B03 — Hold disposable reservations during cancellation of preparation

**Problem.** Cancellation can reject a batch while its admitted preparation/install operation is still running.

**Outcome.** Cancellation stops new work but retains the disposable reservation until the original operation and actual target state are reconciled. A second batch cannot enter the same target during that interval. Restart preserves the hold and evidence.

Parent: P3-07A.3c. This action covers disposable preparation only.

### B04 — Reconcile admitted publication before completing cancellation

**Source status.** Passed individual acceptance and joined B04/B05 revision 5. Its exact composition `13dc002` is imported into local main for the authorized B20/B21 integration rollout. One runtime assertion is owner-assumed and unproven for that failed attempt; the other seven remain pending. Source integration does not mark the managed batch accepted.

**Problem.** A canceled batch can release its state while its admitted publisher still advances main.

**Outcome.** Reconcile the original publication before declaring cancellation complete. Record whether the candidate was published, prevent unapproved installation, and retain the source disposition for later recovery. A canceled request not yet admitted produces no publication.

Parent: P3-07A.3b–3c. Depends on B02; separate from B03's disposable-target effect.

### B05 — Retain the source disposition after installed rollback

**Source status.** Passed independent review after correction and individual acceptance, then joined B04/B05 revision 5. Its exact composition `13dc002` is imported into local main for the authorized B20/B21 rollout. All six combined runtime assertions remain pending; the old attempt rejected during waiver continuation.

**Problem.** Restoring an installed release does not remove already published code from main.

**Outcome.** Record the published candidate, restored installation, affected members and unresolved source deltas durably. Removing a member from a draft cannot claim its code was removed. Restart retains that distinction without rewriting main automatically.

Parent: P3-07A.3d. Reuse durable case/batch records and existing recovery evidence.

### B06 — Reconcile rolled-back published code before another release

**Problem.** A later batch can inherit failed published code without its criteria, or try to reapply a retained patch already present.

**Outcome.** A later delivery must account for unresolved published deltas and carry the required member checks or a reviewed compensating change. Preserve source history, independent review and exact-candidate acceptance. Unrelated work cannot silently reintroduce the failed behavior.

Parent: P3-07A.2e and P3-07A.3d. Depends on B05; this action adds the delivery guard rather than another rollback executor. Submitted December 6 as `b06-reconcile-rolled-back-source` with this thread's signed callback opt-in. B05 is deployed in `0d91095`. The B06 source from accepted commit `324d719` is now imported through exact composition `635781e`; combined runtime assertions remain open.

### B07 — Mediate unresolved batch planning handoffs

**Problem.** Some nonpassing source/check-planning reports reject the batch even when they describe a missing prerequisite or interpretation question.

**Outcome.** Preserve the blocked planning stage and evidence, give Mediator the scoped context, and resume the exact stage after an authorized correction. Use an owner gate only for an unresolved or out-of-authority decision. Existing composition, migration and utility recovery paths continue to work.

Parent: P3-07A.3a.2 and P3-08.7. Limit this action to planning handoffs that lack an existing continuation. Submitted December 6 as `b07-batch-planning-mediation` with this thread's signed callback opt-in. B07 source from accepted commit `c27f376` is now imported through exact composition `635781e`; combined runtime assertions remain open.

### B08 — Resume combined acceptance after a resolvable blocker

**Problem.** Combined acceptance can need clarification or a prerequisite without needing new source or a terminal rejected attempt.

**Outcome.** Mediate that blocker and resume the same frozen candidate when the decision permits it. Preserve passing evidence and every outstanding criterion. Changed source/membership requires renewed acceptance; failed behavior cannot be approved away. Existing test-program and missing-utility request paths remain available.

Parent: P3-07A.3a.1–3a.2. Separate from B07's earlier planning stages.

### B09 — Resolve a scope-only deferral without inventing replacement code

**Problem.** Managed deferrals exist, but an unchanged accepted version sent for a scope decision lacks a narrow return to placement.

**Outcome.** A scoped resolution can return the still-valid version to Batcher once. A decision changing source or acceptance requirements uses the existing rework and independent-acceptance path. Old holds, evidence and decisions stay attributable across restart.

Parent: P3-07A.2c.1. Extend the existing follow-up consumer; do not replace it.

### B10 — Run a batch while development jobs are safely paused

**Submission.** Allow a ready batch to run while unrelated development jobs are paused. Preserve those jobs and their evidence, and prevent development lanes from starting or resuming until the batch clears. An approved continuation during the batch must remain visibly held and available afterward. Keep the existing batch membership, review, acceptance and deployment requirements intact.

**Problem.** A paused development job should not require cancellation or completion before accepted work can proceed through batching. Its lane must also stay paused throughout that batch so a resume cannot overlap the protected delivery window.

**Outcome.** Admit the batch when paused development assignments and their previously admitted tool effects are confirmed settled. Record the delivery hold durably in Core and enforce it on every development start, continuation, retry and replacement-worker path. Batch workers and authorized batch repair remain able to run. Preserve the paused job's source pins, receipts, allowance decisions and original pause reason. A continuation approved during the hold records permission without prematurely dispatching work; release of the hold does not bypass any remaining owner decision or allowance requirement.

The batch acquires the hold atomically with admission so a concurrent development resume cannot slip through. Release it only after the batch has settled and relevant publication, deployment or recovery effects are reconciled. Cancellation, failure, restart or an uncertain external outcome must not silently drop the hold or strand it forever. Expose the holding batch and reason in job status. Starting a batch must not silently add paused jobs to its membership or treat their unfinished criteria as passed.

**Evidence of completion.** A ready batch progresses with a paused unrelated development job; that job cannot restart through an existing or replacement lane during delivery. An authorized continuation remains held and becomes eligible once the batch clears. Concurrent batch/start requests, restart and batch cancellation preserve the same exclusion and retained evidence. Unresolved admitted development effects still prevent unsafe admission. Tester chooses the concrete checks.

Parent: P3-07A batch admission and P3-08 concurrency/continuation. Reuse existing Core authority, reservations and invocation records. Add the compatible admission hold before switching any scheduling consumer to rely on it; preserve already admitted work and the existing no-overlap guards until the replacement is active. Draft only; not submitted.

### B11 — Reuse contract-aware evidence verification across cases

**Submission.** Give Tester-authored checks a reusable helper for verifying recorded evidence through Ascin's supported contracts. Start with proving that an assignment read its exact pinned case context, using H05's corrected verification as the first consumer. Other cases should supply their expected references and use the same helper without custom receiver actions or case-specific branches. Preserve permissions, receipt provenance and existing callers.

**Problem.** H05's new rehearsal treated a public invocation receipt as if it contained the original input, which is stored internally but absent from that response contract. Two installed rehearsals crashed at the same assertion. Coder corrected the check using the returned case-record identity and provenance, but leaving this logic inline makes future cases rediscover and reimplement it.

**Outcome.** Provide a small, supported helper available to authorized generated tests through the existing tooling and packaging path. Verify operation identity, successful receipt state, authoritative assignment-call linkage, and expected case-record identity/provenance. For the first context-read consumer, check case, section, revision, occurrence and originating receipt against the admitted pinned reference. Return verified references and precise missing/mismatch diagnostics. Distinguish the tool invocation receipt from the case record's originating receipt. Consume public read results and existing authorized bindings; do not require hidden invocation inputs, broader inspection rights or direct database access.

Keep expected bindings separate from the evidence under examination. Make the supported checks composable so another case can verify different permitted records and expectations without a new action per assertion or hard-coded job/stage IDs. Add contract adapters only when a genuinely different evidence format needs one. Unknown or incomplete contracts must report unsupported/missing proof instead of passing. Matching provenance does not prove arbitrary feature behavior; the case's generated test still supplies its behavioral assertions. Handoff-size limits, read-volume measurements and H05's no-self-lookup rule remain separate consumer checks.

**Starting point.** Inspect retained H05 candidate `a29e36ce668c92867049fb1922c16d8b8404818c`, `tests/flow.py` around lines 699–717. Its corrected loop checks successful reads and the returned section/revision/occurrence/receipt tuple. Supplemental regression artifact `agent-a614f74606d763cde53cdcc5973a7817f3d870fa` reproduces the prior receipt-shape crash and rejects wrong revision, occurrence, originating receipt, failed reads and forbidden self lookup. These are source examples, not a declaration that the entire candidate has passed installed acceptance. Add the case and assignment-linkage checks required above when extracting the helper.

**Retained helper source.** The narrow extraction is saved under `.ascin/retained/brief-inputs/b11-evidence-helper/`: `context_read_excerpt.py`, `regression_cases.py` and `provenance.json`. The manifest records original commit/artifact digests and verification of three public-receipt positives plus four mismatch/failure negatives. These are source excerpts for implementing this brief, not an installed helper or the complete H05 patch.

**Extraction boundary.** Reuse only the receipt/context verification logic and the helper-specific regression cases. Do not import or cherry-pick the complete H05 candidate, its minimal-handoff implementation, routing/controller changes, provider bootstrap, deployment repairs or unrelated test-suite edits for this brief. The source commit and artifact above are inspection references, not instructions to merge their full contents. Move shared validation into the helper and adapt the existing consumer narrowly; keep H05-specific metrics and policy assertions in that consumer. Any required provider prerequisite gets its own additive change and qualification before a consumer relies on it.

**Evidence of completion.** H05's context-read consumer and a distinct case with different record references use the same helper. Missing/failed receipts, wrong operation, cross-case or unlinked evidence, stale revision and forged provenance receive specific failures. Existing public receipt shapes and authorized callers remain compatible. Tester chooses the concrete regressions and acceptance plan.

Parent: P3-08.8.5e/H05 and the existing registered evidence/case-read tooling. Retain H05's exact source and receipts. Deploy any required additive provider or packaging support before consumers depend on it; preserve the existing verification until extraction is qualified. Submitted December 5 as `b11-contract-aware-evidence-verification` with this thread's signed callback opt-in. First confirmed stage: Scoper. The owner requested including the accepted result with B12/B13 in the planned batch; preserve the existing independent checks until the helper is deployed and qualified.

### B12 — Log shared-test-tool opportunities during review and deployment

**Submission.** When enabled in central runtime settings, let Reviewer and Deployer briefly record opportunities for reusable test helpers they notice during their normal work. Capture who observed the difficulty, the affected check and a generic description of the helper that could have made verification straightforward or avoided returning the case to Coder. Save these observations in a durable project log that we can scan later. Reporting must remain optional and must not delay decisions, weaken checks or open tool-development work automatically.

**Problem.** Review and deployment repairs expose repeated evidence-verification and testing workarounds, but the opportunities for shared tooling remain buried in worker transcripts. We need inexpensive diagnostic observations during this phase, without adding another review stage or requiring agents to design a helper.

**Outcome.** Extend the existing operator-owned `runtime-settings.json` and its active-settings readback with one validated reporting switch. Preserve existing files, defaults and startup compatibility; an absent new switch is disabled. Document and expose when changes take effect, following the existing settings application boundary. Enable reporting for this diagnostic phase through that central switch when the capability is deployed, rather than embedding it in individual brief/handoff text. Disabling future reporting retains existing observations.

Give Reviewer and Deployer a short shared instruction and a bounded, validated diagnostic submission outside the narrative handoff and decision contract. They may submit a short note when a concrete opportunity is already apparent; no note or extra investigation is required on an ordinary pass. Record a generic capability description, what made the check difficult, how a helper could simplify it, and whether a Coder return occurred or was avoided. Treat the benefit as an observation/proposal, not proof that tooling would have prevented the failure. The system binds the reporting role/principal, case/job, assignment, stage, source pin, UTC timestamp and relevant check/failure receipt references from authoritative records. Avoid copying transcripts, complete test outputs, credentials or case-specific implementations into the log.

Persist accepted records as versioned JSON Lines in `.ascin/logs/shared-test-tool-opportunities.jsonl`, a project-level operational log outside source, scratch and disposable datasets. The service owns the path and appends; agents cannot choose arbitrary filesystem destinations. Each entry has a stable identity so retries do not duplicate it. Concurrent workers, restart, dataset replacement, lane archival and normal scratch cleanup preserve complete records. If append is temporarily unavailable, retain the accepted note for bounded background retry and expose a diagnostic; logging alone must never block or reroute case processing. Use the existing durable job/receipt infrastructure for submission and retry where suitable. The resulting file must be directly scannable without reopening the worker chats.

**Evidence of completion.** Enabled Reviewer and Deployer observations produce attributable, compact records in the same durable log. Disabled reporting and an older settings file preserve the existing workflow. Duplicate delivery, concurrent writers and restart do not lose or multiply accepted notes; logging failure leaves the normal review/deployment decision usable. Report the same generic capability from different cases without introducing case-specific log actions. Tester chooses the concrete checks.

Parent: Phase 3 diagnostic follow-up to B11 and existing central settings/worker reporting. Independent of B11's helper implementation and B10's admission hold. This brief collects opportunities only; later human review decides which shared tools to build. Add compatible settings and persistence before instructing workers to use them. Submitted December 5 as `b12-shared-test-tool-opportunities` with this thread's signed callback opt-in. Flow accepted intake on deployed source `611d4b7`; first confirmed stage: Scoper.

### B13 — Keep a reviewable log of Mediator actions and decisions

**Submission.** When enabled in central runtime settings, automatically log Mediator's actions and decisions in durable project logs so we can review where the workflow needed intervention and identify opportunities to simplify it. Include the issue it was resolving, its concise stated reason, the decision or requested route, and what the system actually applied. Cover individual and batch mediation. Reuse existing reports and execution records rather than requiring a separate reasoning turn or a second narrative report.

**Problem.** Mediator's corrections, returns and escalations are scattered across case histories and worker chats. It is difficult to scan them together and distinguish a proposed correction from an applied route, a repeated blocker or an owner decision still pending.

**Outcome.** Add an independently controlled Mediator decision-logging switch to the existing operator-owned `runtime-settings.json` and active-settings readback. Old settings files remain valid and an absent switch is disabled. Expose when the setting takes effect using the established settings application boundary. Enable this diagnostic phase centrally after deployment; disabling recording leaves the retained history available. Keep this switch separate from B12's optional helper-opportunity reporting.

Record every Mediator assignment's lifecycle while enabled, including individual and batch variants. Capture entry reason/blocked stage, submitted decision and concise stated rationale, requested action/route, validation rejection or correction, owner escalation/continuation, and the actual dispatch or terminal disposition. A failed, interrupted or cancelled Mediator attempt without a report remains visible as that outcome, with its diagnostic; never invent a decision. Link proposals, later applications and superseding corrections without rewriting history or counting a retried event twice. Distinguish requested, validated, owner-pending, applied, rejected and unresolved outcomes so a proposal cannot appear to have been executed.

The system attaches UTC event time, role/principal, case/job and batch binding when applicable, assignment/attempt, before/after stage, source pin and decision/evidence/owner receipt references from authoritative records. Reuse existing timing and usage counters when available; do not add polling or transcript analysis to obtain them, and label missing measurements unavailable. Record concise operational reasons and evidence references, not private reasoning traces, transcripts, raw test output or credentials. Preserve current handoff/report contracts; do not ask Mediator to write arbitrary files or embed logging metadata in handoffs.

Persist the canonical versioned records in `.ascin/logs/mediator-decisions.jsonl`, outside source, scratch and disposable datasets. Provide an easily readable `.ascin/logs/mediator-decisions.md` view grouped by case and ordered by event time, showing the problem, decision, reason and actual outcome with receipt references. Generate that view from the same retained records without an agent call. The service owns the paths. Reuse durable event/receipt identities and a retryable append path so parallel work, restart, dataset replacement and sidebar cleanup preserve records. Logging or view-generation failure is visible and retried without blocking mediation, dispatch or owner decisions.

**Evidence of completion.** A normal correction, rejected routing proposal, owner escalation and unsuccessful Mediator attempt are all reviewable with their true outcomes. Replay and restart retain one record per event; disabling recording and loading older settings preserve normal workflow. Individual and batch mediation appear in the same review surface with correct attribution. Tester chooses the checks. Historical activity before enablement must not be presented as completely captured.

Parent: P3-08.7 mediation and existing central settings/durable execution records. Separate from B12's opportunistic test-tool suggestions. Reuse a qualified logging foundation where available; if shared persistence is required, deploy it before enabling this consumer, while keeping each brief independently compatible. Submitted December 5 as `b13-mediator-decision-log` with this thread's signed callback opt-in. On the owner's instruction, its reviewed source and case snapshot were saved and the case canceled before the B11/B12 batch attempt. Reviewed commit `e0b344b8b8bab106ce110e4089468719e93c9bd2`, exact patch and original regression are retained under `.ascin/retained/deferred/b13-mediator-decision-log/`, with a verified copy at `/media/microworx-deliveries/data/bey/agents/ascin/deferred-code/b13-mediator-decision-log/`. Integrate after the batch attempt. Migration continuity and individual/combined acceptance remain unproven; B16 covers the runner resource limit that stopped fixture setup.

### B15 — Let Mediator revise the remaining case plan across agents and operations

**Submission.** Let Mediator repair a case's remaining execution plan through validated durable job data. It should be able to select, insert, reorder or retry supported agent stages and registered operations, reuse still-valid evidence, and resume normal processing at an appropriate stage. A successful matching operation receipt should be usable without rerunning unrelated agents. Preserve the case, its history, existing tools, required proof, permissions and owner-approved scope.

**Problem.** The routing queue permits agent destinations but cannot directly retry a deterministic operation or consume an independently verified operation receipt as stage evidence. Ordinary recovery therefore requires an operator handoff or repeats unrelated coding, review and compilation.

**Case example — planning context only.** B13's reviewed migration was initially blocked by receiver policy. After the operator enabled persistent migration authority, inspection succeeded, but Mediator's routing contract still offered only agent destinations. Deployer lacked an inspection-dispatch tool, and Flow could not consume the operator's successful receipt as its own migration-stage evidence. This illustrates the general problem; it is not a supplied test plan or a requirement to reproduce B13. Tester chooses the regression and acceptance plan without depending on historical B13 data or receipts.

**Outcome.** Extend the existing case-owned routing queue to cover both agent work and registered deterministic operations. Mediator controls the remaining plan for this case through a validated action, with an explicit return to normal processing. Resolve operation inputs and authority from the admitted case and registered contracts. Keep routing state and evidence bindings in durable job data; handoffs carry only the current task and authorized references. Preserve existing single-target routes and admitted assignments during migration.

Support a fresh attempt of a settled failed operation and adoption of an existing successful receipt. Before reuse or adoption, validate its actual operation, inputs, case authority, source/candidate/artifact, target and starting-state bindings as applicable. Retain the original failure and append the new attempt or adoption with provenance; an agent's summary cannot satisfy a machine gate. Stale, unrelated or inaccessible proof gives a precise recoverable diagnostic. Source or input changes invalidate only affected downstream proof. Reconcile uncertain external effects before retrying an operation that could repeat them.

Version and audit plan changes. Core validates permissions, evidence prerequisites and dispatch; Flow executes the accepted plan once and advances or clears its pending queue only after the appropriate acknowledgments. Restart, worker replacement and lost replies must preserve the same progress. Case-local planning must not rewrite shared routes, past receipts or other cases. Owner-approved criteria, independent review and target-specific deployment approvals remain enforced; scope changes use the existing owner decision path.

**Evidence of completion.** A case recovers from a failed registered operation through a validated Mediator plan and continues its required gates without unrelated reauthoring. Mixed agent/operation plans and adoption of matching proof work through the normal contracts. Replay and restart preserve progress, mismatched evidence is rejected, and independent review and acceptance remain enforced. Existing single-target and legacy workers stay usable. These are observable outcomes; Tester determines the concrete checks.

Parent: P3-08.7.2 case-owned routing and managed migration recovery. Reuse current case records, operation contracts and receipt custody. Add compatible operation planning before consumers rely on it. Mediator logging may observe the result when deployed but is not a prerequisite for execution. Drafted December 5; not submitted. The owner-authorized single-target Coder return obtained a fresh successful Flow inspection for B13. A later runner resource limit stopped its fixture, and the owner deferred its saved source and canceled the case before the B11/B12 batch attempt. This workaround does not complete B15.

### B16 — Configure source-test file budgets in central settings

**Submission.** Put the source-test runner's per-file size budget in the existing central runtime settings. Give legitimate generated tests enough bounded space for their fixtures, apply the configured limit in the trusted runner, and report resource exhaustion clearly so Flow can arrange correction. Preserve existing tool contracts, isolation and required assertions.

**Problem.** `case.check.v1` embeds a runner that hard-codes a 1 MiB per-file ceiling. Tests cannot raise that hard limit themselves. A fixture can therefore fail before reaching the behavior it is meant to test, while a retry in the same environment repeats the failure.

**Outcome.** Add a validated operator-owned setting with a documented bounded default and the established settings application boundary. Older settings files remain valid. Expose the active budget and bind the applied value to the check's execution evidence. Treat fixture-file allowance separately from diagnostic-output truncation; keep memory, CPU, wall-time, scratch and storage safeguards enforced and make incompatible budgets diagnosable. Agents do not grant themselves higher limits by changing a regression or patch.

An exhausted budget identifies the actual resource and limit as an execution-environment prerequisite. It must not masquerade as proof of the product's failing baseline or cause an assertion to be waived. After an authorized settings change, the same case can rerun its exact saved test and patch through normal tool and evidence contracts.

**Case example — context only.** B13's historical SQLite fixture reached exactly 1 MiB and failed before its new migration ran. Raising the limit inside the test was prohibited by the inherited hard ceiling. This illustrates the resource problem; Tester designs the checks without depending on B13's historical data or receipts.

**Evidence of completion.** Configured budgets reach the real runner, valid older settings still work, and invalid or exhausted budgets produce useful diagnostics. A previously constrained fixture can run under a sufficient authorized budget while its original assertions, isolation and other resource bounds remain enforced. Tester chooses the concrete regression and acceptance plan.

Parent: shared runtime settings and `case.check.v1`. Deploy the settings provider and runner together before any case relies on the new field; retain existing callers throughout. Drafted December 5; not submitted. Scheduled after the B11/B12 batch attempt, alongside integration of B13's deferred source.

## Component boundaries: Phase 4 integration steps

### C01 — Give packaging and change detection the same membership rules

**Problem.** A runtime dependency can be missed by change detection yet rejected or included differently by packaging.

**Outcome.** Both consumers agree on supported component membership, including helper additions, removal and rename. Preserve path/type/digest checks, rollback to old signed flat packages, and cases pinned before upgrade. Existing service commands keep working.

Parent: P3-07A.3c.2 and Phase 4 integration. Foundation for later source moves; no mass reorganization in this case.

### C02 — Put enrollment catalogs under their actual owner

**Problem.** Operational role/profile catalogs live among examples despite being consumed by enrollment and signed packaging.

**Outcome.** Give them an enrollment-owned source home while supported old source pins still package and install correctly. Catalog-only edits must change the Flow component, and enrollment must work outside the checkout.

Parent: P3-07A.3c.2. Depends on C01. Preserve immutable enrolled role identities.

### C03 — Let runtime clients use HTTP without importing the scheduler

**Problem.** Many runtime modules import the workflow scheduler just to make Core requests.

**Outcome.** Provide a small shared HTTP client boundary and migrate its consumers while keeping existing imports compatible. Receivers can start independently of the scheduler, with the same authentication, timeout and error behavior.

Parent: Phase 4 shared tooling. Depends on C01. No route or permission changes.

### C04 — Share canonical serialization without changing stored identities

**Problem.** Common JSON/digest helpers are coupled to workflow modules and repeated across components.

**Outcome.** Consumers can use a small shared serialization boundary while persisted digests, signed inputs and historical route definitions retain their exact encoding. Keep compatibility imports during migration.

Parent: Phase 4 shared tooling. Depends on C01. Distinct from C03's network behavior.

### C05 — Make the remote Python tool worker independently installable

**Problem.** The remote client needs a sandbox runner and HTTP helper from the source checkout layout.

**Outcome.** Install it away from the checkout, execute a pinned pure-tool claim, return its result, and recover a saved claim after restart using packaged dependencies. Preserve the existing sandbox boundary.

Parent: Phase 4 worker tooling. This is not leased Cargo build offloading.

### C06 — Give the test receiver the same supported runner dependency

**Problem.** The example receiver also depends on the sandbox runner, so fixing only the external worker leaves another deployment gap.

**Outcome.** An independently installed receiver uses the supported shared runner revision and produces the same scoped result/evidence. Core's existing embedded/native caller stays compatible.

Parent: Phase 4 receiver tooling. Depends on C05; migrate this consumer separately.

### C07 — Separate connector transport from the test receiver

**Problem.** Monitor and bridge clients import the test receiver merely for its HTTP helper.

**Outcome.** Package those clients with an explicit transport dependency and their real reader dependencies. Both start outside the checkout without needing the test receiver implementation. Keep registered operations and data-access boundaries unchanged.

Parent: Phase 4 connector integration. Coordinate with C03; do not force distinct protocols into one oversized client.

### C08 — Define the launcher file inventory once

**Problem.** Launcher building and test installation duplicate the component file list.

**Outcome.** Both use one supported inventory, while identical component bytes and supported schemas produce the same archive digest. Fixed bootstrap/recovery entry points remain distinct and older installed launchers remain readable.

Parent: P3-07A.1b.6 and Phase 4 host tooling. Consolidate the inventory before any launcher source relocation.

### C09 — Give the shared Podman helper explicit execution ownership

**Problem.** Core embeds the same Podman isolation source that Flow imports, but its source/package ownership remains tied to Flow's layout. Moving it without accounting for both consumers breaks delivery.

**Outcome.** Give that helper an explicit shared execution home and package mapping. Both consumers retain one supported source revision, equivalent isolation and receipts. Core's embedded runner and installed Flow still work independently, with Podman remaining the default.

Parent: Phase 4 test tooling. Depends on C01. Extract one helper, preserving compatibility entry points.

### C10 — Package optional VM support through the same runtime boundary

**Problem.** Optional VM helpers already have shared sources but cross Core/Flow ownership and packaging boundaries.

**Outcome.** Supported VM requests use the same reviewed helper revision in both consumers without changing Podman/shared-disposable selection or making ordinary cases boot QEMU. Preserve explicitly requested VM capability and historical evidence.

Parent: Phase 4 test tooling. Depends on C01. Optional follow-up to C09, not a requirement for the first managed batch.

### C11 — Make scratch-cleanup verification reusable by another case

**Problem.** The historical cleanup check is recognized by a literal case ID in multiple components.

**Outcome.** A second case can exercise equivalent cleanup behavior through an enrolled capability and its own recipe, without receiver edits for that ID. Historical receipts remain readable and another case's scratch remains inaccessible.

Parent: P3-07B–07C and Phase 4 reusable tools. Keep narrow cleanup ownership guards.

### C12 — Generate a useful implementation inventory

**Problem.** File locations and seed tool counts do not clearly identify actual implementation ownership and runtime dependencies.

**Outcome.** Generate a source inventory showing tool/entry point, owner, contract, required authority and checks, including each check's purpose and runtime requirement. Distinguish it from an optional live-binding inventory. A missing or inconsistent source entry is visible without manually editing duplicate lists.

Parent: Phase 4 integration documentation/tooling. Inventory first; no broad directory move.

### C13 — Separate the build handoff from the main Flow advance method

**Problem.** Build handoff logic lives within a large workflow method, making reuse and review difficult.

**Outcome.** Isolate that responsibility behind the existing Flow entry point without changing admitted requests, receipts, failure routes or restart behavior. Scope this case to build handoff only.

Parent: P3-04 and Phase 4 Flow integration. Depends on the qualified W01 build boundary.

### C14 — Separate installed-check preparation from normal stage advancement

**Problem.** Installed-check preparation is intertwined with unrelated stage handling.

**Outcome.** Isolate preparation while preserving Tester-authored plans, utility requests, scoped inbox reads and deferred acceptance obligations. Existing and replacement workers consume the same retained references.

Parent: P3-07A.3a.1 and P3-08.8.4. Follow C13 in a later batch; do not simultaneously rewrite the whole advance method.

The prioritized H01–H06 follow-ups own selective retrieval and minimal agent-facing handoffs. Preserve that behavior here; C14 isolates the existing preparation code rather than implementing those changes again.

## Reusable execution and Flow ownership: Phase 4

### W01 — Run the existing Rust build through an enrolled profile

**Problem.** The review/build contract is tied to Ascin-specific orchestration rather than a reusable execution boundary.

**Outcome.** An enrolled profile runs the existing reviewed Rust inputs and retains equivalent build/check artifacts and diagnostics. Existing Flow remains a working caller. Wrong source or independent-review evidence is rejected.

Parent: P3-02 execution boundary and Phase 4 tool integration. Keep native compilation and current disposable test selection.

### W02 — Observe a long build without launching it again

**Problem.** A caller's observation timeout can be confused with completion or failure of a longer build.

**Outcome.** Persist and resume observation of the same invocation across client/worker/Flow restart. Distinguish queue time, build progress and the profile's actual deadline; never restart the build just because a poll expired.

Parent: Phase 4 build tooling. Depends on W01; preserve current allowances and owner decisions.

### W03 — Use the same build capability through a manual chain while Flow is offline

**Problem.** A supposedly reusable execution contract is not proven independent of the workflow process.

**Outcome.** Direct, manual-chain and Flow callers can obtain equivalent evidence for the same authorized inputs. A chain completes with Flow stopped, then restarting Flow produces no duplicate pending handoff.

Parent: P3-01 and P3-03. Depends on W01; this is a boundary proof, not a second build implementation.

### W04 — Identify supported batch route contracts explicitly

**Problem.** Core derives workflow compatibility from compiled route digests and named versions.

**Outcome.** New work must identify a supported enrolled contract before admission. Unknown contracts fail clearly, while already admitted legacy attempts continue on their original semantics. No stage ownership changes yet.

Parent: P3-07A.2a. Keep the existing authority and evidence checks.

### W05 — Compare one Flow routing decision with the existing decision

**Problem.** Core and Flow both participate in batch policy, making ownership changes difficult to qualify.

**Outcome.** For readiness-to-review only, record Flow's proposed next decision beside the authoritative existing decision. Demonstrate agreement through success, correction and restart; disagreements are visible and cause no second dispatch.

Parent: P3-04 and P3-07A.3a. Depends on W04. Observation only; existing writer remains authoritative.

### W06 — Let Flow propose that one qualified transition

**Problem.** Even after agreement is proven, the same workflow decision remains duplicated in Core.

**Outcome.** Move only the qualified readiness-to-review choice to the pinned Flow route. Core still atomically validates caller, predecessor, route/source pins, evidence and independence. Keep one writer and preserve old attempts and rollback compatibility.

Parent: P3-07A.3a. Depends on deployed W05. Later transitions require separate briefs after this proof.

### W07 — Select drafts by enrolled compatibility

**Problem.** Available capacity alone does not establish that accepted units belong in the same delivery family.

**Outcome.** Explicit and automatic placement account for product/job type, release line, target and build-profile compatibility. Recheck compatibility and expected membership revision transactionally. Today's Ascin family keeps its current behavior.

Parent: P3-07A.2b–2c and Phase 4 multi-product integration. Preserve source/dependency summaries for Batcher.

### W08 — Reserve the physical target rather than a receiver alias

**Problem.** Multiple delivery families or receiver aliases must not bypass serialization for one installation.

**Outcome.** Independent targets may progress concurrently, but aliases for the same physical target contend for one reservation. Hold that reservation through uncertain effects and restart. Preserve the existing single shared-disposable lane.

Parent: P3-07D and P3-07A.3c. Depends on W07 and B03–B04. This is not authorization to add more shared lanes.

### W09 — Build and test a small Java fixture through the profile contract

**Problem.** The reusable execution boundary is not yet proven with a different language and binary/result format.

**Outcome.** A pinned fixture using its own checked-in build wrapper produces a retained JAR and attributable JUnit results. A compile failure returns an actionable diagnostic through the existing repair route. Do not assume Gradle or change a real product repository.

Parent: Phase 4 Workflow integration. Depends on W01–W02; no premature generalization of every language adapter.

### W10 — Build and test a locked JavaScript fixture

**Problem.** Frontend outputs need dependency and artifact identities independent of Ascin's executable contract.

**Outcome.** A fixture uses its checked-in package-manager lockfile, records tests and retains a versioned output digest. Changed locked inputs invalidate reuse; missing dependencies return a clear build result. It uses the same execution/evidence boundary as Rust and Java.

Parent: Phase 4 Workflow integration. Depends on W01–W02. Separate case from W09.

### W11 — Exercise two Workflow fixture changes in one combined delivery

**Problem.** Passing individual language adapters does not prove a combined non-Ascin delivery.

**Outcome.** Two compatible fixture changes produce one composed build, member-specific and cross-member acceptance results, and exact installed component identities. Restart reuses completed work. Any deferred installed criteria settle at the assigned acceptance stage before release completion.

Parent: Phase 4 Workflow pilot. Depends on W07–W10 and the managed Ascin batch baseline. Real Workflow source enrollment/production cutover remains separately scoped.

## General efficiency and maintenance: Phase 5

### S01 — Select runnable cases without scanning retained history

**Problem.** Flow scans and sorts all cases to select one runnable case.

**Outcome.** Selection cost is governed by runnable work rather than accumulated completed history. Preserve fairness, owner waits, unpublished eligibility and restart ordering. Record query plans and comparable timings with six active cases and increasing historical volume.

Parent: P3-08A scheduler behavior; Phase 5 implementation. Choose the mechanism from measurements, not an imposed replacement queue.

### S02 — Advance scheduler ordering without a full-table maximum

**Problem.** Every scheduling touch computes the maximum across retained cases.

**Outcome.** Maintain durable ordering without that history-wide operation. Preserve round-robin fairness and exact restart semantics with no duplicate or skipped work.

Parent: Phase 5 scheduling. Depends on S01's selected ordering contract; separate from the eligibility query change.

### S03 — Renew worker presence without rewriting readiness on every idle poll

**Problem.** The remote worker's fast polling loop repeatedly replaces unchanged SQLite readiness rows.

**Outcome.** An idle worker makes substantially fewer readiness writes while picking up queued work promptly. Startup, changed revisions, reconnect and stopped-worker expiry remain correct.

Parent: Phase 5 worker efficiency. No change to worker authority or current lease guarantees.

### S04 — Reuse an immutable migration catalog within one review

**Problem.** Batch review repeatedly reads the same exact repository/commit catalog and scripts.

**Outcome.** Each distinct immutable catalog is read once per review, preserving ordered identities, exact bytes/digests and collision detection. A different repository or commit cannot borrow another catalog. Record the reduction in Git subprocesses.

Parent: P3-07A.1c and Phase 5 efficiency. Attempt-local reuse; do not introduce an unbounded or stale global cache.

### S05 — Keep utility Git reads outside the shared database lock

**Problem.** Utility proposal inspection holds Core's shared lock while invoking external Git work.

**Outcome.** Unrelated admissions remain responsive during slow Git reads. Capture immutable inputs under authority, perform the read, then revalidate mutable authority/revision before committing any result. Revocation during the read must still take effect.

Parent: P4-08 overload and Phase 5 refinement. Narrow lock-duration fix, not a wholesale SQLite replacement.

### S06 — Establish the supported status of the historical migration helper

**Problem.** `src/migration_path.py` has no identified current checked-in caller, but historical/operator use may remain.

**Outcome.** Inventory registered consumers, installed scripts and recovery guidance; label the helper's supported purpose. Retire it only when that inventory proves it unused and a compatible path exists. Retain historical evidence and do not delete it on absence of source imports alone.

Parent: Phase 5 maintenance. A compatibility audit; deletion is not the default success criterion.

## Recommended delivery batches

These are planning groups, not approved batch requests. Each member remains a separate case with its own independent acceptance and placement. Start with sequential authoring for overlapping files; exercise parallel authoring on independent components after the first managed baseline. Test interactions on the composed candidate before publication. A later group starts from the deployed predecessor when it needs that predecessor's tooling.

The newly prioritized [H01–H06 groups](HANDOFF-LOOKUP-BRIEFS.md#recommended-next-delivery-groups) run next after B01. The table below retains the broader architecture dependency plan; its B01/B02 grouping is the earlier recommendation, not the current next submission.

| Order | Group | Separate cases | Entry condition and combined focus |
| --- | --- | --- | --- |
| 1 | Reliable replay and publication | B01, B02 | Best first two-case coding batch. Prove exact replay and lost-reply reconciliation together. Both touch `native_batch.py`; author sequentially first. |
| 2 | Cancellation at effect boundaries | B03, B04 | After B02. Cancel preparation and publication separately; no reservation released while an effect is unresolved. Shared Core state-machine changes need combined review. |
| 3 | Recovery records and planning continuation | B05, B07 | Preserve rollback source history and blocked planning context across restart. Keep existing migration/repair continuation intact. |
| 4 | Complete the recovery loop | B06, B08, B09 | After batch 3. Account for source after rollback, resume acceptance and resolve unchanged scope deferrals. Reprove P3-07A.4 and overlapping isolated cases before broad structural work. |
| 5 | Package foundations | C01, C05, C08 | Current runtime remains usable while new package rules, detached worker deployment and launcher inventory are qualified. These are relatively independent authoring areas. |
| 6 | Move the first consumers | C02, C03, C06 | After batch 5 is deployed. Exercise catalog-only updates, scheduler-independent HTTP and the independently installed receiver. |
| 7 | Complete small client boundaries | C04, C07, C11 | After batch 6. Preserve canonical identities; run detached connectors and cleanup verification under a second case ID. |
| 8 | Runtime reuse and discoverability | C09, C12 | After C01. Prove the shared Podman helper and generated source inventory without changing runtime selection policy. |
| 9 | Build and route contracts | W01, W04 | Preserve the current Rust route while introducing explicit execution and workflow compatibility contracts. |
| 10 | Observe and compare before changing ownership | W02, W03, W05 | After batch 9. Exercise long builds, Flow-offline chains and non-authoritative route comparison. |
| 11 | One policy cutover and compatible placement | W06, W07 | After W05 has been deployed and compared. Migrate one transition only; exercise legacy cases and compatible drafts. |
| 12 | Isolated targets and the first new adapter | W08, C13, W09 | After batches 10–11. Qualify target identity, isolate build handoff and build the Java fixture. Review shared Flow edits together. |
| 13 | Installed-check boundary and another adapter | C14, W10, C10 | After C13 is deployed. Preserve deferred criteria and prove JS output identity. C10 is optional; defer it if optional VM packaging is not useful yet. |
| 14 | Combined Workflow fixture proof | W11 | After adapters/placement/target prerequisites and the managed Ascin baseline. One integration case joining already qualified capabilities. |
| 15 | Measured efficiency improvements | S01, S03, S04 | Phase 5. Independent scheduler, worker-presence and migration-read changes with before/after evidence. |
| 16 | Ordering, lock duration and legacy audit | S02, S05, S06 | After S01 for S02; Phase 5. Preserve authority and history while reducing work. S06 can finish with a supported-status decision rather than deletion. |

Do not use a later batch to repair a prerequisite deliberately omitted from an earlier release. Keep compatibility entry points until all supported consumers have moved. Shared-file overlap is a reason to review and test composition carefully, not a reason to combine several problems into one large case.

## Existing proof checkpoints to reuse

P3-07A.4 still owns the continuous, managed two-member Ascin rollout. A signed operator rollout of main is separate evidence. Carry the accepted member plans through batch acceptance, publication, install, per-member production behavior and cleanup. Record every manual intervention rather than counting it as automatic completion.

P3-08A and P3-07D.1 still own overlapping cases with isolated disposables. The configurable six-worker pool is implemented; these reviews do not justify another worker-pool implementation. Use those runs to verify the schema-47 case records, compact context, read-first lines and frozen evidence already deployed.

P3-07A.3d.1 owns production behavioral proof; P3-08.3.1–3.2 own allowance/owner callbacks. Verify them during appropriate real cases. Do not queue already-shipped foundations as new coding work merely because an older review called them missing.
