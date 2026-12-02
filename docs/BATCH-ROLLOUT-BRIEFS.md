# Phase 3 batch rollout briefs

The next release milestone is one explicitly requested Ascin production batch. Two maintenance jobs can reach Test Acceptor in sequence on one worker and supply its members. Build each checkpoint through the working maintenance route where available. Use an isolated receiver for the production side of rehearsals. The live gate at the end requires the enrolled production target. [Delivery order](../IMPLEMENTATION-BRIEFS.md#delivery-order) · [Role handoffs](../DESIGN.md#maintenance-and-batch-delivery) · [Original proposal](archive/Ascin_Two_Flow_Changes_and_Batch_Delivery.txt)

**Starting point.** The native maintenance route ends at production eligibility. Core already correlates publication, disposable deployment, observation and Acceptor receipts. Its existing batch trigger creates a record from an issue list, composes on the observed production commit and moves from combined verification to promotion. Any non-passing set of production reports currently enters recovery. Keep the evidence checks and replay protections as the new Flow definitions take over policy. The automatic disposable receiver currently requires the existing schema. [Maintenance route](../flow/native-maintenance.json) · [Batch progression](../src/production_batch.rs) · [Disposable receiver](../flow/native_receiver.py) · [Existing fixture](../tests/production_batch_flow.py)

Give each numbered checkpoint its own assignment and hand off its receipts before opening the next. Existing cases keep their definition and role pins. A deliberate conversion records authority, old and new revisions, and position. Select a model and effort when enrolling a new inference role. Store its versioned brief, profile, JobType, SourceSets, actions and completion contract in Core. Agent Provisioning resolves the assignment. Flow owns routing. The stable migration Verifier and routine Git, build, install and observation operations run as registered tools.

The first Flow prepares and tests each reviewed patch on its pinned source artifact. Its disposable acceptance hands Batcher the patch pin and evidence. Implementer belongs to the batch Flow, where it composes the accepted changes on `main` for combined testing. [Disposable patch brief](../IMPLEMENTATION-BRIEFS.md#p3-07a1b1-deploy-the-reviewed-patch-to-disposable)

## P3-07A.1c Prepare and retain migration paths

Use the selected role briefs to carry data intent through the individual job. Scoper names affected records and what must survive, Tester supplies a before-and-after case, Coder describes the mapping, and Reviewer confirms it against the criteria and regression. Give Migrator those exact handoffs and receipt references. [Maintenance role brief data](../examples/maintenance-role-briefs.json)

**First assignment.** Register Migrator’s brief and chosen profile for the disposable maintenance job. Give it the admitted cases’ data intent, observed starting release and proposed target. For one schema change, prepare a script declaring what it expects, changes, preserves and verifies, with interruption and recovery instructions. Commit the script before its first disposable rehearsal. Hand off its Git commit, path, digest, target and successful rehearsal on a copy of the starting dataset. Use the schema 33 to 34 optional tool input as the reference case. Preserve the existing version 1 check that binds the prior tool schema, serving generation and target artifact, permits the declared addition and rejects an unrelated edit. Conflicting data mappings return to Mediator and, if the intended result is unsettled, to the owner. [Current verifier](../src/migration_snapshot.py)

**Historical upgrades.** From a fresh clone, have Migrator assemble an ordered path across skipped releases and another from a known off-main release that joins the first path. Pin “latest” once to the accepted release on canonical GitHub `main`. Rehearse both complete paths on disposable copies, including two starting releases with the same schema number. Hand off the manifest of exact script references and results. When a transition is missing, Migrator prepares and commits the bridge. Accepted scripts stay reachable in Git with the release. The installation receipt records which versions were used.

## P3-07A.1d Verify a schema change before disposable acceptance

1. Wire the standalone Verifier into the single-job disposable installation. Under that target’s grant, check its generation and actual release, schema and relevant data or configuration. Select the one rehearsed path that matches. Verify digests and each step’s result in order. Hand off the starting release, ordered script identities, final artifact and outcome. Show an unknown or ambiguous start holds before writes and returns to Migrator. Repeat a settled request after restart and verify its effects occur once.
2. Run one schema-changing case through the existing maintenance path on disposable. Use the job’s own artifact, rehearsed package, enrolled probe and an independent Test Acceptor receipt. Also exercise an ordinary same-schema case. If the first Verifier needs bootstrapping, record the signed disposable setup separately. The proof is the subsequent case reaching acceptance using the registered path. These receipts let Batcher accept work that changes Core’s own data.

## P3-07A.2a Enroll the batch job and its roles

1. Register `ascin_maintenance_batch` as an ordinary JobType. Open a batch job with its own ID, job SourceSet, history and scoped grants. Record a revision containing references to member jobs and their exact accepted versions. A corrected member creates a new accepted version. Prove an authorized direct client can inspect the job with Flow offline and a membership reference alone confers no access to another job’s source or evidence.
2. Enroll Batcher and Installer. Bind Migrator’s existing brief to its batch assignment and give Implementer the batch composition assignment. Reuse Test Deployer, Test Acceptor and Mediator through separately scoped assignments. Pin both Flow definitions and each role brief. Inspect provisioned inputs and permitted operations, including denial of production installation to Batcher and migration authors. Hand off role, worker and definition receipts. Preserve existing eligibility and receipts on upgrade. Exercise a deliberate intake of a previously accepted version and show replay keeps one reference.

| Role to provision | Context and actions under its job grant | Required return |
| --- | --- | --- |
| Batcher | Read the recipient-scoped accepted package, dependencies and open batch revisions. Classify, propose splits, open a compatible job and record placements. | Membership revision and all allocations, or a visible hold with its owner and next action. |
| Migrator | Read candidate, actual release, data intent, registered configuration and migration history. Prepare scripts in the authorized Git source and request isolated rehearsal. | Git-pinned package with supported starts, expected results, rehearsal and recovery evidence. Independent acceptance and production signing use separate authority. |
| Installer | On a failed or uncertain installation, read the admitted attempt, prior release, signed package, launcher journal and live observation. Request only recovery actions permitted for that target. | Reconciled effect, chosen remedy, observed serving state or a named decision for Mediator or the owner. |

### P3-07A.2a.1 Pin the release manifest on a job

**Queued for managed Flow.** Run this brief after batch job enrollment and before Batcher’s first placement. Give Scoper this request when the checkpoint opens.

> When I open a job that prepared a release, I want to see exactly which package it produced for that revision. If the job prepares a revised package, I want to be able to find both. Someone receiving the work should be able to verify the package they were given using the access they already have.

**Assignment.** Record a reference to the published manifest on that exact job and candidate revision. Use the existing release publication’s `release_id` and `manifest_sha256`. The digest identifies the manifest bytes, which in turn identify the released artifacts. Jobs can open before a manifest exists. The JobType selects the manifest format and the tools that consume it. Ascin can describe its executable and migration package, and a Java job can describe a client JAR and pinned libraries.

**Handoff.** Test Acceptor carries the individual candidate’s reference in its evidence for Batcher. The combined batch revision acquires its own reference during shared release preparation. Combined acceptance, guarded publication and production installation use that same reference. Keep their receipts and target-specific approvals separate. Storing the reference grants no additional access to its contents.

**Stop point.** Starting with an ordinary disposable job, retrieve the exact published manifest under the recipient’s existing authority and check its digest. Replay the attachment across restart, reject a different digest for the same revision, and show a superseding revision retains both references. Exercise an unauthorized reader and an older job with no reference. Once batch jobs exist, demonstrate that a member reference cannot stand in for the combined manifest.

## P3-07A.2b Place accepted work with Batcher

1. Append Batcher after a passing single-job Test Acceptor. Hand it the accepted job/version, type, patch and digest, pinned base, candidate tree, checks, artifacts, dependencies, target and recipient-scoped preparation, install, observation and acceptance receipts. Start with whole jobs. Batcher searches open batches by JobType, repository, target and compatible content. It chooses an eligible batch, opens one if needed, or records the reason and next action for a hold. The registered placement operation checks the expected revision and writes the allocation once.
2. Open two incompatible batches, deliver two compatible members to one and replay a handoff across a restart. Show each member/version is allocated once per intended delivery and that a closed batch sends a later arrival to an open one. Flow 1 finishes when all required placements are durably acknowledged. Release the authoring slot and report the placement and pending delivery. Unplaced work stays visible and resumable.

Race a placement against closure in the fixture. The member must appear once, either in the frozen revision or in a subsequent placement, with a receipt identifying where it went.

## P3-07A.2c Preserve split work and dependencies

Give Batcher a change with independently deliverable parts and a second change with coupled parts. For each split, record parent job, accepted version, scope, content, dependency, target, placement and history. Independently review and validate the exact subset that will ship. Keep coupled parts together or enforce their release order. Hand off a replayed allocation with no missing or duplicate parts. Deliver one unit in a fixture and show the parent remains partly delivered until every required unit and dependency is verified.

## P3-07A.2d Admit an explicit Batch Deploy Request

Start Flow 2 against an **existing** batch job and revision. Bind the caller, authority, target, stable request/attempt ID, requested member versions, expected GitHub `main` head and independently observed production release, artifact and generation. Close that revision to ordinary arrivals. Replaying the request returns the admitted attempt. A stale revision or changed request with the same ID is rejected. Queue another request for a busy target and recheck the baseline on admission to the effect. Hand off the frozen snapshot, visible wait and proof Batcher can still place later work elsewhere.

## P3-07A.2e Compose the candidate and revise membership

Implementer composes the reviewed changes against the expected canonical main head. Account for production-only changes and published changes awaiting deployment. Record how the proposed release preserves or intentionally replaces affected behavior. Migrator handles the transition from the actual installed state. Exercise an unresolvable conflict. Keep the original membership, create a successor revision listing actual inclusions and dependent exclusions, and give every excluded unit a reason and next owner. Still-valid work returns to Batcher, source defects to coding and review, and scope or authority questions to Mediator. If a changed selection exceeds the request’s authority, hold for the revised approval. Renew affected checks. Hand off the candidate commit, actual membership, member-to-change mapping and evidence for any resolutions.

If `main` advances before publication, record the expected and observed heads in the stale-base receipt and return the batch to Implementer for recomposition. Run fresh independent checks, build and combined acceptance for the new tree. Use Mediator for conflicts or scope decisions. If mediation leaves the prerequisite unresolved, retain one owner gate across restart and request the specific decision needed. Verify an unchanged stale candidate cannot trigger repeated publication attempts.

## P3-07A.3a Rehearse and accept the combined release

1. Migrator assembles the Git-tracked package for the actual batch revision, including applicable runtime components, files, configuration, registrations and data. Preserve each member’s intended data changes and recovery requirements. Commit any new scripts before freezing the source to test. Test Deployer uses the registered build recipe for that exact candidate. Reuse retained bytes only when source, inputs, recipe, platform and digest match. Hand off one retained build and the manifest binding it to the migration paths. Use the same handoffs for Rust and later Java recipes.
2. Use [P3-07D](../IMPLEMENTATION-BRIEFS.md#p3-07d-reserve-disposable-through-test-acceptor) when the individual and batch flows share disposable. Reserve through installation, independent observation and Test Acceptor. Accept the installed combined artifact against member criteria, original regressions, interactions and migration results. Hand off separate member results and one combined decision bound to this revision, package and observed serving digest. A changed candidate repeats affected checks. A blocked test retains its evidence and named prerequisite.

## P3-07A.3b Publish the tested commit to GitHub main

Implement the guarded remote fast-forward as a registered operation with a grant scoped to the repository, branch, expected head and tested candidate. Have Flow advance from the confirmed Git receipt.

Only after combined disposable acceptance, invoke the registered Git operation against the expected old head. Fast-forward canonical GitHub `main` to the **exact tested commit** with its accepted scripts. Confirm the remote head and record old/new commits, batch revision, manifest, artifact and acceptance receipt. On a lost reply, read the remote before retrying. If it already matches, settle once. If it moved elsewhere, recompose and retest before publication. Prove a local-only update, stale acceptance or different commit cannot authorize production installation.

## P3-07A.3c Install and reconcile the production release

Implement the native receiver operations that stage, install, observe and recover a combined release. Connect them to the existing signed launcher and retain their operation IDs and results across receiver restart.

1. Enroll separate disposable and production receiver identities, grants and signing authority for the registered batch operations. Deliver the accepted bytes and migration package after the canonical Git receipt settles. Recheck the target generation and supported starting state, let Verifier consume its rehearsed path and let Launcher complete the signed switch. Independently observe the running release, package and migration result. Hand off the observation under the stable installation operation ID.
2. Interrupt between publication and installation, then lose a reply after the switch. Installer reconciles the original operation, journal and serving state before any retry. Show one effective installation, a held second request on the same target, and an explicit new plan on an incompatible starting state. Fixture evidence must pass before enabling this path on the production receiver.

## P3-07A.3d Settle member outcomes and recovery

1. Give Test Acceptor a separate production assignment with the serving observation, member criteria and target-specific grants. Record passed, failed or blocked per unit on the actual release. Exercise a passing member beside one blocked on an unavailable service. Preserve the pass, route the blocker through Mediator with evidence and hold the target while effects are unresolved. A source defect returns for rework. Hand off the release and per-member dispositions.
2. Exercise a recovery requiring Installer. Reconcile the operation and follow the authorized, rehearsed rollback or forward-recovery path. After new writes, recovery must preserve them. Observe the resulting release, release settled holds and schedule [P3-07C cleanup](../IMPLEMENTATION-BRIEFS.md#p3-07c-reclaim-scratch-after-production-acceptance). Replaying cleanup uses its own receipt and preserves serving, recovery and evidence pins.

## P3-07A.3e Report the batch and member lifecycle

Extend the existing Flow status operation so a caller can follow either an authorized member or the batch job. Show placement or a named hold, requested and actual membership revisions, current attempt and waiting party, individual results, what is currently serving, and cleanup disposition. Follow a split member across two batches, a deferred member returned to Batcher and an installed member that later rolls back. Verify the original pass stays visible on its release, current availability follows the observed target and other jobs’ private evidence remains scoped. Link any originating-thread notices to the same receipts.

## P3-07A.4 Prove the first batch rollout

Run the whole sequence on isolated targets first. Then take two compatible, independently accepted jobs produced sequentially through the installed Flow. Have Batcher place both in one batch and record the explicit authorized request for that revision. Require one combined disposable acceptance, one confirmed canonical main update, one signed production installation, an independent serving observation and a production result for each included member. Confirm a fresh job on the installed release can use the delivered change. Retrieve both jobs’ evidence after cleanup. Record all bootstrap or manual intervention alongside the receipts.

**Gate for multiple threads.** Once the installed batch receipt and its member results are recorded, proceed to the two-worker and two-live-job briefs with their scratch, callback and shared-target prerequisites. The six-issue exercise follows that pilot. [Concurrency prerequisites](../IMPLEMENTATION-BRIEFS.md#p3-08a-run-two-live-jobs-through-disposable)
