# Small actions from the December architecture reviews

Prepared December 4, 2026 against `2ab6bf5aef234531c434c7136a4c4d89821d4932`.

These are problem descriptions for future Flow cases, not implementation instructions or submitted jobs. Each action has one observable outcome. Tester develops the checks during the case; Reviewer decides whether they prove the stated outcome. A required installed or combined check remains explicitly pending until its assigned acceptance stage. It must neither block an earlier stage for unavailable evidence nor disappear from final acceptance.

**Simpler intake.** Submit the brief's problem, desired behavior and essential compatibility constraints. Keep dependencies, suggested evidence exercises and delivery groups as operator planning notes. Do not append testing schedules, role-routing instructions, example packets or a stock acceptance-stage reminder. The system should produce and route its own test plan through the existing contracts. For the next handoff cases, the explicit short **Submission** paragraphs in [H03–H06](HANDOFF-LOOKUP-BRIEFS.md) are the complete intended request text. H01/H02 remain on their original admitted scope.

The original reviews are preserved unchanged: [support programs](archive/architecture-review-20261204/Ascin-External-Program-Review.md), [architecture](archive/architecture-review-20261204/Ascin-Phase-3-Architecture-Review.md), and [batch rollout](archive/architecture-review-20261204/Ascin_Batch_Rollout_Review_2026-12-02.txt). They examined older commits. Their measurements and fault reproductions describe those sources, not the current installation.

## Direction and refinements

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

## Batch correctness: Phase 3 extensions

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

**Problem.** A canceled batch can release its state while its admitted publisher still advances main.

**Outcome.** Reconcile the original publication before declaring cancellation complete. Record whether the candidate was published, prevent unapproved installation, and retain the source disposition for later recovery. A canceled request not yet admitted produces no publication.

Parent: P3-07A.3b–3c. Depends on B02; separate from B03's disposable-target effect.

### B05 — Retain the source disposition after installed rollback

**Problem.** Restoring an installed release does not remove already published code from main.

**Outcome.** Record the published candidate, restored installation, affected members and unresolved source deltas durably. Removing a member from a draft cannot claim its code was removed. Restart retains that distinction without rewriting main automatically.

Parent: P3-07A.3d. Reuse durable case/batch records and existing recovery evidence.

### B06 — Reconcile rolled-back published code before another release

**Problem.** A later batch can inherit failed published code without its criteria, or try to reapply a retained patch already present.

**Outcome.** A later delivery must account for unresolved published deltas and carry the required member checks or a reviewed compensating change. Preserve source history, independent review and exact-candidate acceptance. Unrelated work cannot silently reintroduce the failed behavior.

Parent: P3-07A.2e and P3-07A.3d. Depends on B05; this action adds the delivery guard rather than another rollback executor.

### B07 — Mediate unresolved batch planning handoffs

**Problem.** Some nonpassing source/check-planning reports reject the batch even when they describe a missing prerequisite or interpretation question.

**Outcome.** Preserve the blocked planning stage and evidence, give Mediator the scoped context, and resume the exact stage after an authorized correction. Use an owner gate only for an unresolved or out-of-authority decision. Existing composition, migration and utility recovery paths continue to work.

Parent: P3-07A.3a.2 and P3-08.7. Limit this action to planning handoffs that lack an existing continuation.

### B08 — Resume combined acceptance after a resolvable blocker

**Problem.** Combined acceptance can need clarification or a prerequisite without needing new source or a terminal rejected attempt.

**Outcome.** Mediate that blocker and resume the same frozen candidate when the decision permits it. Preserve passing evidence and every outstanding criterion. Changed source/membership requires renewed acceptance; failed behavior cannot be approved away. Existing test-program and missing-utility request paths remain available.

Parent: P3-07A.3a.1–3a.2. Separate from B07's earlier planning stages.

### B09 — Resolve a scope-only deferral without inventing replacement code

**Problem.** Managed deferrals exist, but an unchanged accepted version sent for a scope decision lacks a narrow return to placement.

**Outcome.** A scoped resolution can return the still-valid version to Batcher once. A decision changing source or acceptance requirements uses the existing rework and independent-acceptance path. Old holds, evidence and decisions stay attributable across restart.

Parent: P3-07A.2c.1. Extend the existing follow-up consumer; do not replace it.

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
