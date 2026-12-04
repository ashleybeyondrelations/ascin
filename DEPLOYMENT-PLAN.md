# Ascin deployment and Agent Workflows transition

**Schema-47 rollout prerequisite (case records).** Build and review a new launcher package with this Core release before either host installs schema 47. The package builder derives its supported schemas from Core's migration catalog and includes the current `migration_snapshot.py`, which classifies the durable case tables and permits only the exact schema-46 source-read input extension. The installed production and disposable launcher bundles inspected on December 4 support schemas 5–44; those bundles cannot validate this release. Rehearse historical continuity against a WAL-aware private database copy, retain every case revision and frozen batch binding, then follow the authorized launcher/Core rollout with rollback ready. Source fixture and package checks do not establish installed acceptance; launcher refresh and Core rollout remain pending.

The next Phase 3 release is an explicitly requested production batch built from independently accepted Ascin maintenance jobs. Deliver it using the single-worker authoring path, then exercise concurrent jobs. Core remains a standalone registry and command interface. Flow owns both maintenance workflows. [Architecture and handoffs](DESIGN.md#maintenance-and-batch-delivery) · [Batch rollout briefs](docs/BATCH-ROLLOUT-BRIEFS.md)

## Production target

The designated production copy is the native Ascin installation on `brs-ubuntu`, with its original dataset in the checkout’s `.ascin/state/` and launcher-managed datasets under `.ascin/production/datasets/`. Preserve job history. On the planned route Batcher places individually accepted work into open batch jobs. An explicit request names an existing batch revision. Combined disposable acceptance and confirmed publication on GitHub main precede the signed production installation and independent per-member verification.

### Recorded rollout history

**Current patch-based disposable route.** Signed release `phase3-patch-route-bad14bf75bbd` is serving at production generation 11 and disposable generation 2 on schema 34. Core source pin `78ef025` contains the recovered Migrator helper and the patch-based route support. The original Tester regression passed on that pin. On the exact release binary, a scripted case reached Test Acceptor on its pinned patch while `main` advanced. An unresolved blocker after mediation opened one owner gate. The installed Flow definition takes new cases from Compile to disposable deploy, and the original Migrator case remains paused at its previous checkpoint. [Installed route source](flow/patch-maintenance.json)

At designation the hub was offline. An offline rehearsal on a WAL-aware copy migrated schema 4 to 29, passed SQLite integrity checking and retained all 8 jobs and 17 successful calls. The signed native launcher confirmed generation 1 on schema 29 from source commit `09de23d` as `commission-baseline`. The original dataset and pre-commission database backup were retained. Coordination and Flow ran as separate enabled user services. A registered Flow status call verified the receiver through Coordination. The fixture operations at that time still needed native release receivers.

For the first live rehearsal, the owner authorized provider use ahead of automatic budget enforcement. Keep the test and production selection separate. Both hosts start at the same generation-1 artifact. The native Flow definition calls for disposable acceptance, promotion, and a fresh production acceptance. Use the release bridge to check and build the reviewed case commit, publish it, run separate validation and migration rehearsal, and stage the resulting artifact. Final activation still requires consumption of the disposable acceptance evidence. [Native Flow route](flow/native-maintenance.json) · [Release preparation](flow/native_release.py)

The assignment-allowance release `assignment-allowances-813c3b5` is confirmed as generation 2 on both hosts. Both serve artifact `70cacd9fa35414da3299b5baf21eb27e16ec033563ca4013720f7d9f7ff31f6a` from schema 30. The installed candidate commit `db2e55b` has the same tree as reviewed commit `813c3b5`. The schema-29 verifier could not classify the new tables, so the updated verifier ran against a consistent copy of production to generate the migration receipt. The signed cutover compared the quiesced source database to that snapshot, preserved the old dataset, and confirmed the candidate executable. The disposable Flow test verified allowance continuation before production promotion. Flow remains stopped and disabled while the live feature rehearsal is paused.

The original per-job promotion rehearsal enrolled distinct Production Deployer and Production Acceptor roles. That fixture gives the disposable and production stages separate jobs and operation grants. Production promotion receives the exact candidate publication, disposable verification receipt, Acceptor report and approved artifact digest. The production observation must match the disposable digest and reviewed source commit before production acceptance. Enroll the delivery jobs against the native receiver with `flow/enroll.py --definition flow/native-maintenance.json --native-receiver RECEIVER`. Deploy and promote grants are issued for the exact operation inputs. The scripted route proves these handoffs. The live native receiver is selected as `ascin-native-targets` and uses the native launcher and the installed Ascin API. For a candidate, its protected approval directory carries the staged release receipt, signed approvals for both hosts and an artifact-pinned API probe. The receiver keeps delivery outcomes across restarts. Observation rejects a missing or mismatched deployment receipt, and promotion requires passing disposable evidence for the same artifact.

Release `checked-publication-f202495` is confirmed as generation 3 on both hosts at schema 30. The installed candidate commit `ca6dc51` matches the reviewed tree at `f202495`. The native rollout validated the same artifact on disposable and production. Flow restarted with the live issue `read-first-line-scopes-v3` pinned to this generation.

Release `provisioned-role-threads-2dbfecb` was confirmed as generation 4 on both hosts at schema 30. Both served artifact `67befd511da7ab39b6f944508956f8b06a1ac07eeba003a1e0a1f4343118f939`. Agent Provisioning creates top-level role threads, applies stable role numbers and releases the provider writer for same-thread continuation. A live provider probe confirmed project membership and read access from a second client. The desktop can open a named test thread from history, and its sidebar still omits the provider project membership. The previous read-first rehearsal remains closed.

The initial P3-07A route records production eligibility after per-job disposable Test Acceptor. Its prototype batch trigger takes an issue list and depends on separately enrolled combined-batch operations. The new route adds Batcher to the individual flow and admits delivery against an existing batch job. The briefs below cover receiver enrollment and the installed proof.

The P3-07A pilot patch received two operator corrections to the migration array length and the launcher schema list for schema 31. The corrected tree passed 17 standard tests and the isolated batch test. The disposable launcher confirmed `pilot-batch-integrated` at generation 2 from source pin `a1f0aae`. The operator cancelled the original pilot job `production-batch-brief` at the publication gate with its patch and receipts retained.

The production build pinned the same Git tree at `424dd75`, passed all 17 standard tests and release smoke validation, and produced the same artifact digest as the disposable installation, `8ea0b810cb2bc17f928b3341194bfaec004fc4e0f049fd95463d50c5be0c35aa`. After a rehearsal against the production snapshot, the signed launcher confirmed `production-batch-v31-release` at generation 5 and schema 31. The prior schema-30 dataset remains on disk. Coordination, Flow and the native receiver were verified running, and the batch queue was idle.

The compile-only P3-07 publication preflight first went live as `publication-preflight-v32`, production generation 6 and schema 32. Flow requests an isolated Linux compile of the exact reviewed candidate before asking for a publication grant. The granted input names both the independent review and passing compile receipts. The operator deployed source tree `6c33371` at serving pin `b930e7d` after all 17 standard tests passed. A scripted rehearsal on the release executable reproduced the migration-count error, routed a mechanical repair, independently checked the replacement, held for a matching grant and reached disposable acceptance. Coordination and Flow are running. The planned checkpoint at that release was one managed case through disposable Test Acceptor.

Production previously served `preflight-artifact-v33`, generation 7 and schema 33, at source pin `43f177d`. Flow builds the exact reviewed Rust candidate once before publication. The release preparation tool reuses that executable and its digest, while independent release checks and installed verification still run. All 17 release checks passed. A scripted Flow run on the release executable verified artifact reuse, rejected a substitute build receipt and reached disposable acceptance. The signed cutover preserved the prior dataset and occurrence pins. Coordination, Flow and the native receiver are running.

Generation 8 served `batch-status-v33` on schema 33. The release tree matched GitHub main `4aef1e1` and included the reviewed status message and thread-naming fix. All 17 release checks passed. A disposable Flow run on the exact release binary verified that an eligible case reports the waiting message and its Test Acceptor receipt. The signed compatible cutover kept the generation-7 dataset.

**Previous schema-34 production release.** The signed launcher activated `phase3-patched-d61535556795` at generation 10, schema 34. The signed host rollout first activated the schema 33 verifier bridge at generation 9. The new launcher passed its recovery trial, and the bridge rehearsed `originating-thread.v34` on a copy of the serving database. During cutover the release executable migrated a fresh copy and the verifier checked the permitted change against the same patch. The old dataset remains available. Both databases passed SQLite integrity checks and retained the same 11 role definitions and 17 occurrences. The production activation receipt is `phase3-patched-d61535556795-cutover`.

Production Flow and the native receiver are serving the route through disposable Test Acceptor. Flow can issue single-use publication and disposable deployment grants tied to the reviewed build. The receiver uses the separate `ascin-production-disposable-v34` host and its own signing key. A host-level copy operation delivers only content-addressed executables and release evidence to that target. Enroll each brief’s installed behavior check in its disposable policy. A passing Test Acceptor report marks the case production-eligible. The production health call `phase3-gen10-flow-readiness` succeeded, and an isolated scripted case on the serving executable and route reached eligibility. The last installed proof documents per-job eligibility. The next planned release is the explicit batch path below.

For `cleanup-disposable-scratch-live-v2`, run the updated Flow and native receiver scripts before disposable verification. The signed disposable installation and artifact-pinned API probe identify the case publication. Verification uses the installed disposable worker and its offline build toolchain to settle two builds at that exact source pin. The native receiver retains the case evidence before it calls the installed API to reclaim the selected build's scratch. The API observes both targets and the receiver retrieves the archived executable and exact case evidence again after cleanup. The installed executable checks missing-evidence refusal in a temporary private fixture. The native receiver hands the resulting Coordination artifact receipt to `flow-acceptor`. Test Acceptor evaluates that receipt and Flow publishes eligibility after the passing report includes the exact artifact read.

## Starting evidence

The code reviewed is the `409ddd5` implementation in checkout `751b1d6` (schema 26). The standard suite passed again on this checkout on 2026-11-30 (three Rust tests and eleven integrations). The earlier project-host runs separately exercised browser/API, remote rollout, migration and native Linux takeover. The external review reported a launcher regression under an alternate interpreter on PATH. A locally successful run and the separately reproduced failure both matter for the next native takeover. [Historical results](docs/archive/implementation-briefs-751b1d6.md#acceptance-coverage-after-the-linux-implementation) · [Architecture evaluation](docs/archive/ascin-architecture-evaluation-409ddd5.md)

Existing tests cover delegated tool/check/consumer registration, selection while old calls retain pins, and SourceSet replacement for future jobs. Two installed self-maintenance takeovers were recorded with a scripted provider. Those tests establish mechanics. The separate Flow process, its restartable agent chain and the two live features authored through that chain are planned acceptance work. [Capability fixture](tests/capability.py) · [Installed fixture](tests/self_maintenance.py) · [Review reconciliation](IMPLEMENTATION-BRIEFS.md#disposition-of-the-external-briefs)

The standalone Core read and revocation checkpoint passed on a disposable Linux hub. P3-02–04 record role enrollment and separate Flow rehearsal evidence. [P3-01 results](IMPLEMENTATION-BRIEFS.md#p3-01-prove-standalone-coordination)

## Phase 3. Managed feature authoring and in-place self-maintenance

**Next deployment milestone.** Deliver one `ascin_maintenance_batch` from the three sequentially accepted changes in the current Phase 3 order. Prove the reviewed-patch disposable route with Migrator, then add the standalone Verifier so a schema-changing job can reach Batcher. An authorized Batch Deploy Request starts the second Flow with Implementer composing the combined candidate. The two-worker pilot depends on this installed batch release. [Ordered briefs](IMPLEMENTATION-BRIEFS.md#delivery-order) · [Detailed batch assignments](docs/BATCH-ROLLOUT-BRIEFS.md)

**Current priority.** Start with reusable disposable checks for manifest history and managed read-first hints, with [handoff overflow](IMPLEMENTATION-BRIEFS.md#p3-088-keep-handoff-overflow-in-the-case-sourceset) and [Mediator routing](IMPLEMENTATION-BRIEFS.md#p3-087-let-mediator-route-work-to-another-stage) early in the queue. Finish manifest history, then run the scope-decision and managed-hints briefs through independent Test Acceptor. Use all three accepted changes and their reviewed recipes in combined disposable acceptance. The installed marker rehearsal at `6a4921c` proved the same-schema individual handoff. [Active execution order](IMPLEMENTATION-BRIEFS.md#delivery-order)

| Rollout order | Evidence to hand to the next stage | Brief |
| --- | --- | --- |
| 1. Prove patch-only disposable acceptance and reusable migrations | Reach Test Acceptor using the reviewed patch on its pinned source. Commit migration scripts before rehearsal and retain released versions on GitHub main. Prove Verifier selects the matching path for an older main-based and a known off-main Core, and one schema-changing job reaches disposable Test Acceptor. | [P3-07A.1b.1](IMPLEMENTATION-BRIEFS.md#p3-07a1b1-deploy-the-reviewed-patch-to-disposable), [P3-07A.1c.1](docs/BATCH-ROLLOUT-BRIEFS.md#p3-07a1c1-author-migration-packages-through-flow), P3-07A.1d |
| 2. Place accepted work | Enroll the job type and scoped role briefs. Pin the individual release manifest with the accepted version. Batcher offers compatible batches, records accepted split units and dispatches deferred work. Replayed placement completes once. | P3-07A.2a–2c, [P3-07A.2c.1](docs/BATCH-ROLLOUT-BRIEFS.md#p3-07a2c1-dispatch-splits-and-deferrals) |
| 3. Request and compose a batch | Freeze the requested revision, expected main head and observed production state. Return composition diagnostics to Implementer for repair or a proposed exclusion with its dependency impact. Retain the original evidence when a successor revision is needed. | P3-07A.2d–2e, [P3-07A.2e.1](docs/BATCH-ROLLOUT-BRIEFS.md#p3-07a2e1-route-composition-conflicts-to-managed-repair) |
| 4. Accept the combined release | Independently review Implementer’s combined recipe, fixtures and any build setup against the composed candidate. Pin the combined manifest on the batch revision. Reserve disposable through Batch Test Acceptor, install with any rehearsed migration, and run the reviewed member and interaction checks. Batch Test Deployer routes preparation and acceptance failures. | P3-07D, [P3-07A.3a.1](docs/BATCH-ROLLOUT-BRIEFS.md#p3-07a3a1-carry-member-and-interaction-checks-into-the-batch), [P3-07A.3a.2](docs/BATCH-ROLLOUT-BRIEFS.md#p3-07a3a2-recover-combined-preparation-and-acceptance-failures) |
| 5. Publish, then install | Confirm the guarded update of canonical GitHub main to the tested commit. Enroll distinct target authority, install the accepted package and observe production. Installer plans recovery and the authorized executor reconciles uncertain effects. Coordination confirms its release and queues any required registered component installers, including the dedicated Flow installer. | P3-07A.3b–3c, [P3-07A.3c.3](docs/BATCH-ROLLOUT-BRIEFS.md#p3-07a3c3-dispatch-registered-installers-after-coordination-confirms), [P3-07A.3c.1](docs/BATCH-ROLLOUT-BRIEFS.md#p3-07a3c1-execute-approved-recovery-plans) |
| 6. Settle delivery | Require a behavioral proof for each member on the observed release. Report the waiting party, partial delivery and current availability for each member and batch. At final settlement send the batch case ID to Provisioning for background lane release. Retain recovery inputs and run scratch cleanup. | [P3-07A.3d.1](docs/BATCH-ROLLOUT-BRIEFS.md#p3-07a3d1-require-behavioral-evidence-in-production-acceptance), P3-07A.3e, P3-07C, [P3-05A.2](IMPLEMENTATION-BRIEFS.md#p3-05a2-release-settled-desktop-lanes-in-the-background) |
| 7. Prove the installed path | Rehearse on isolated receivers, then deliver the three sequentially accepted members in one explicitly requested production batch. Link the Git receipt, signed switch, independent observation, per-member results, fresh consumer and cleanup evidence. | P3-07A.4 |
| 8. Prove multi-agent threading | After the first installed batch, finish per-job cleanup, owner-interface callbacks and repeated-blocker escalation. Prove two workers overlap and provide two isolated disposable slots. Run two live cases through overlapping installed acceptance and Batcher placement. Scale to six logical issues afterward. | P3-07B, [P3-08.3](IMPLEMENTATION-BRIEFS.md#p3-083-route-callbacks-to-the-job-owner), [P3-08.6](IMPLEMENTATION-BRIEFS.md#p3-086-escalate-repeated-blockers), [P3-07D.1](IMPLEMENTATION-BRIEFS.md#p3-07d1-assign-an-isolated-disposable-to-each-case), P3-08A.0, P3-08A, P3-08 |

**Lower-priority Phase 3 follow-up.** Automate retries of transient production cleanup failures after the first installed batch proof. [P3-07C](IMPLEMENTATION-BRIEFS.md#p3-07c-reclaim-scratch-after-production-acceptance)

**Other Phase 3 gates.** P3-01–04 cover standalone Core, the separate Flow process and recoverable handoffs. P3-05, P3-05A and P3-06 track managed authorship of excerpts and their use for role-thread visibility and a scoped session-usage connector. P3-07 retains independent check ownership and signed rollback. P3-11 covers two successive live installed self-maintenance changes. P3-09 is deferred until build offloading is planned. Evidence may satisfy several briefs when it exercises the same artifact, authority and checks.

**Phase gate.** Link the Core-only read, resumed Flow occurrence, live features’ failing and passing checks, both installed takeovers and the first batch’s Git, migration, production and per-member receipts. Include both cases’ target reservations and acceptance receipts from the overlapping two-worker pilot. Trace authorized source scope, actual reads, independent approval and observed serving revision. Exercise direct administration with the portal offline, launcher and migration continuity, sandbox coverage, and pause and recovery. Record fixture, live-provider and installed evidence separately. [Ordered briefs](IMPLEMENTATION-BRIEFS.md#delivery-order) · [Four-document coverage](IMPLEMENTATION-BRIEFS.md#coverage-of-the-four-review-documents)

## Phase 4. Integrate workflow tools with scoped access

Start after Phase 3 is stable. Bring the existing Workflow tools into Ascin Flow and qualify the specialist workflows in a scoped pilot. Coordination owns authorization, source provenance and execution records. Workers and connectors enforce the assigned scope at the point of use. Flow carries the registered references and receipts through the workflow. Keep direct administration and inspection available with Flow offline.

| Brief | Deliverable | Depends on |
| --- | --- | --- |
| [P4-01](#p4-01-track-inference-and-deterministic-tool-time) | Separate inference, deterministic tool time and elapsed job time | Stable Phase 3 |
| [P4-02](#p4-02-delegate-scoped-administration) | Named grant managers, bounded registration and attributable recovery | Stable Phase 3 |
| [P4-03](#p4-03-record-authority-and-source-provenance) | Reconstruct the authority and dataset scope of one invocation | P4-02 |
| [P4-04](#p4-04-enforce-file-command-and-connector-scope) | Enforce actions, paths, command recipes and connector data at execution | P4-02, P4-03 |
| [P4-05](#p4-05-expose-authorized-discovery-and-scheduled-results) | Discover allowed operations, owner checks and pinned scheduled results | P4-03 |
| [P4-06](#p4-06-enforce-optional-hard-excerpts) | Limit disclosure to authorized pinned ranges across all read paths | P4-03, P4-04 |
| [P4-07](#p4-07-enforce-operating-limits) | Bound capacity and consumption while keeping short work and polls responsive | P4-01, P4-03 |
| [P4-08](#p4-08-verify-overload-and-recovery) | Verify bounded writes, uncertain outcomes, cold boot and fenced takeover | P4-03, P4-07 |
| [P4-10](#p4-10-bring-in-specialist-led-issue-workflows) | Integrate registered Workflow tools and pilot specialist-led routes | Stable Phase 3 and applicable Phase 4 scope gates |

### P4-01 Track inference and deterministic tool time

Record active inference, deterministic tool wait and elapsed job time separately. Pause the inference allowance while the provider waits for a test or build, then resume it when the provider can continue. Keep tool deadlines, cancellation and the overall job limit in force. Preserve the timing record through interruption and continuation.

Use provider timing when available. Use observable turn and tool boundaries as an estimate when reliable. If timing cannot be split reliably, use a separately enforceable inference limit and a longer, bounded job window for registered deterministic work. Report which timing or limit was applied.

**Acceptance.** Run a slow synchronous regression check and verify it consumes tool time and job time while leaving the remaining inference allowance intact. Exercise a held wait, a timed-out tool and a restart with work pending. Count elapsed time once. Verify that the fallback allows deterministic work within its job window while still enforcing the inference limit.

### P4-02 Delegate scoped administration

Give named administrators separate authority to appoint grant managers, issue or revoke grants, and register approved resources. Bound delegated authority by recipient, role, action, receiver, source and lifetime. Record issuer, revoker, authority reference and effective times. Keep bootstrap recovery attributable and available through Coordination’s direct interface.

**Acceptance.** Appoint two managers with different scopes. Verify a permitted registration or grant, deny an out-of-scope action and revoke one manager’s authority without disturbing the other’s. Recover administrative access with Flow and the primary key holder offline and verify the audit trail.

### P4-03 Record authority and source provenance

At job open, record the available SourceSet revisions and pinned members. At admission, retain the caller, delegation, JobType and policy revisions, matching grant or shared rule, selected bindings and executable digest. Recheck revocable authority before claim. Settle queued work whose authority was revoked and reconcile effects for work already claimed. Apply scoped read authority to receipt handoffs.

Resolve answers three separate questions: what sources the job could access, which bindings the invocation selected and which data versions the connector observed. Record repository and commit, SourceSet generation, API or query contract and binding revision, and an upstream version or snapshot when available. For an unversioned source, retain its observation time and an authorized result reference or digest. Keep advisory starting lines and actual reads as separate evidence.

**Acceptance.** Revoke a grant, replace a source and restart Coordination. A managed agent and a direct client reconstruct the same original decision and dataset scope from their authorized views. Deny the same inspection to an unrelated caller.

### P4-04 Enforce file, command and connector scope

Resolve repository and dataset identities to pinned inputs. Give proposed changes an isolated writable workspace. Enforce path and action scope at the worker or connector, including after symlink resolution. Match commands against the registered recipe, executable or runtime, validated arguments, permitted inputs and outputs, target and side effects. Recheck changed recipes and targets. Keep endpoint credentials with the owning connector.

**Acceptance.** Exercise the same granted operations through Flow and direct calls. Deny changed arguments, changed targets, unauthorized job data, path aliases and symlink escapes. Verify a usage connector can read only the job covered by its effective authority.

### P4-05 Expose authorized discovery and scheduled results

Apply managed assignment visibility to invocation search and use queries. Show available actions by source role, which actions require grants and which owner checks apply. Give each poll schedule a durable reference so subscriptions can select that schedule rather than every use of its tool. Include the serving implementation pin in the returned evidence.

**Acceptance.** Run two schedules against the same tool. Verify each subscription delivers only its selected results across restart and replay. Confirm that authorized callers can correlate each result with its exact source binding and serving implementation.

### P4-06 Enforce optional hard excerpts

Allow an authorized source owner or delegate to restrict disclosure to explicit ranges when binding a pinned source to a job. Retain ordinary full-file access where granted. Enforce restricted ranges across readers, bundled responses, workspaces, artifacts, exports and handoffs. When a receiver cannot enforce the range, give it only the permitted excerpt. Recheck live authority on reads and handoffs.

**Acceptance.** Deny adjacent lines, wider exports, alternate read paths and a different commit for a range-restricted job. Verify revocation and independence of other jobs using the same shared source set. Test a separate job with ordinary full-file access.

### P4-07 Enforce operating limits

Extend the Phase 3 limits into registered quotas by participant or role. Apply limits to jobs, calls, packets and retained bytes. Bind provider reservations to launch policy, expiry, model, effort and spend. Schedule due polls fairly and retain admission latency, queue growth and poll lag.

**Acceptance.** Run a long build, short work and due polls under load. Confirm that caps apply to the intended participant or role, unrelated jobs remain responsive and replay uses the original reservation. Inspect the recorded reason for a held or denied admission.

### P4-08 Verify overload and recovery

Move synchronous store writes off the HTTP executor into a bounded writer queue. Acknowledge accepted work after durable commit. Settle permanent receiver rejections and reconcile uncertain effects before a repeat can execute. Rehearse VM cold boot and independently fenced two-host takeover before enabling either deployment mode.

**Acceptance.** Overload the queue and verify that accepted work remains durable and a slow or blocked receiver leaves unrelated calls responsive. Interrupt a state-changing call and verify replay reconciles its effect before retry. Rehearse cold boot and takeover from a fenced prior host, retaining the launch, fencing and recovery evidence.

### P4-09 Clean up retired Ascin lanes and restart role numbering

> Add a utility to clear inactive Ascin agent lanes from the desktop sidebar and permanently delete eligible idle or archived lanes. Show the owner the exact cleanup list first. After the selected project’s retired lanes are gone and no assignment still reserves a lane, restart its role numbering at one.

**Assignment.** Inventory visible and archived threads by exact provider ID, host and enrolled Ascin project. Match them to Provisioning records and classify each lane by case, writer state, reservation and retention eligibility. Preview the exact deletions, any evidence that must be retained and the lanes still held by running, paused, queued or resumable work. Apply only an owner-approved snapshot. Recheck the hold and writer state immediately before each deletion, and keep user conversations and other projects outside the inventory.

**Evidence and numbering.** Preserve the required case receipts, artifacts and any retained transcripts before removing the desktop threads. Record each deletion and unknown outcome against its exact thread ID and reconcile it before retrying. Once the approved cleanup is complete, confirm that the selected numbering scope has no existing or reserved role lanes. Reset its role counters under the same reservation control used to create lanes. Preserve old lane IDs and their case history in receipts so reused display numbers remain distinguishable.

**Acceptance.** Rehearse with idle sidebar lanes, archived lanes, reserved paused work and an unrelated project. Verify preview, approval, restart during a partial cleanup, safe replay and evidence recovery. With all eligible lanes removed, create a fresh lane for each test role and verify it starts at one. Run simultaneous lane claims to verify that numbering stays unique within its project and role. Reject a reset while any lane or reservation still occupies that scope.

### P4-10 Bring in specialist-led issue workflows

After the Phase 3 gate passes, carry its Ascin maintenance route, starting excerpts and independent acceptance into the pilot. At the Phase 4 integration pilot kickoff, review the then-current Agent Workflows implementation against its catalog and select the routing, handoff, evidence and limit mechanisms to reuse for the pilot. Use the Agent Workflows work catalog, durable request flow, scope issuance and guarded issue transitions as references for existing behavior. Keep office-specific steps in versioned chain definitions, role profiles and registered adapters. Start with the existing generic Maintainer and Tester where they fit. Define specialized roles with a purpose, permitted actions, SourceSets, model/effort, budget and completion receipt when a separate trust or evidence boundary requires one.

The starting chain gives specialists authority to decide the next step within the issue's approved scope. An intake specialist can route to investigation, ask a named question, or propose a plan. A reviewer or Tester can send a proposal back for rework, ask for evidence, or recommend moving forward. Flow records each recommendation with its evidence and reason against the issue's pinned definition. Core admits only an authorized transition with matching grants, budgets and current parent state. Scope expansion, publication and deployment follow their own approval paths. Cap repeated rework and surface a specific blocker when the same transition lacks new evidence.

| Increment | Registered workflow and tools | Gate |
| --- | --- | --- |
| Offline rehearsal | Parent request, intake, issue and source evidence readers, plan and scope proposal, human question and answer, bounded handoff and status/reply delivery. Use fixture adapters. | Exact retries preserve one job and reply. Restart preserves an awaiting question. Cancellation stops downstream work. A blocked step records one actionable reason and resumes after new evidence or an authorized decision. |
| Read-only Operations pilot | Route approved intake to scoped issue history and pinned Git readers. Return an attributed finding or a question to the originating channel. Reuse field limits, evidence custody and guarded parent scope. | Compare results in shadow mode and verify scope, issue attribution, data versions and reply routing. Give one system authority to reply for each request. |
| Private implementation and test | Follow an approved plan through isolated authoring, build and independent test. Add registered Java/Gradle recipes through the worker profile when needed. Return a reviewable diff, build evidence and tested proposal to Operations. | Five consecutive requests reach a tested proposal and a reply through the registered chain, without manual transfers. Separately record missing scope, rework, budget exhaustion and test failure. |
| Guarded writes and deployment | Add issue transition, publication, installation and notifier adapters one at a time. Bind approvals to exact revisions, destinations, expected state and evidence. Preserve independent tests and unknown-outcome reconciliation. | Each adapter passes stale-state, interruption and replay tests, with verified destination readback and explicit approval for the selected live scope. |

Workflo maintenance gets its own JobType with approved Workflo database and Java client sources. Apply its configurable scope-approval rule when a proposed change touches more than six files or more than 100 changed lines. The reviewed counting method, including renames and binary files, awaits the Workflo owner’s decision. This is a change-review trigger. The Scoper's suggested reading ranges are independent of it. A shared Workflo build can serve several issues, each with its own acceptance result. The user decides production readiness.

Record parity by workflow, with an owning hub, target service, evidence requirement and a rollback procedure. Keep Agent Workflows serving while Ascin runs fixtures and read-only shadow traffic. For a cutover, freeze new intake on the old route for that slice, account for pending jobs and replies, then transfer the route to one authoritative writer. Preserve historical IDs and receipts by reference. Rehearse restoring routing and reconciling outstanding work before retiring the old route. Start with the read-only Operations slice. Move other office workflows after their own gates pass.

**Phase gate.** Collect passing evidence for the applicable briefs. After revocation, source replacement and restart, verify provenance reconstruction, scoped file and command denials, isolated scheduled callbacks and bounded operation under load. Record any deployment mode still awaiting its recovery rehearsal. Use the resulting contracts and evidence when starting Phase 5.

## Phase 5. Stability and general improvements

Track these three issues as lower-priority follow-ups after Workflow tool integration. Each can be delivered independently. Verify the existing rollback path during the current rollout’s preflight.

### P5-01 Verify off-drive retention

Registered archive and cleanup tools copy retained Git pins, candidate manifests, executables, recovery packages, test reports, and approval and failure receipts to the chosen off-drive destination. Verify repository identity, commit or content digest by readback and record the location. Release local evidence after the work is approved, retention is verified, and active holds are released. Sync staged bytes and the directory entry before acknowledging a durable artifact.

**Acceptance.** Archive and read back one release evidence package. Interrupt archive publication and check that the destination contains either an intact package or no published package. Keep two repositories with the same commit distinguishable. Exercise missing and corrupt copies, active consumers, and retried cleanup. Verify local evidence stays available when readback fails or a hold is active.

### P5-02 Rehearse upgrade drain

Rehearse draining a live upgrade with a held session and again with a yielded slot. Extend P3-01's migration inventory to classify each new Phase 3 record as retained, rebuilt, or ephemeral and document the permitted transformations.

**Acceptance.** Show which calls were held, yielded, or admitted before the drain and how their state carries across activation. Verify the migration rehearsal detects a missing authority row or source hint and records which prerequisite failed. [Migration snapshot](src/migration_snapshot.py) · [Native fixture](tests/native_rollout.py)

### P5-03 Prove rollback and backup restore

Rehearse compatible rollback and restore-based recovery from an incompatible upgrade as distinct exercises. Keep the timestamped failure, affected operation, last known outcome, and user-visible warning outside the replaceable dataset.

**Acceptance.** Recover the attributed failure and last known outcome after each recovery mode. Apply a safe, preauthorized rollback when the operation contract supports it. When recovery requires a decision, keep the evidence available and pause for the owner. [Launcher journal](src/host_journal.py) · [Native fixture](tests/native_rollout.py)

[Ascin design](DESIGN.md) · [Implementation and acceptance briefs](IMPLEMENTATION-BRIEFS.md) · [Agent Workflows work catalog](https://github.com/BeyondRelations/Agent-Workflows/blob/ffe492fe2b2f11d7c6c3da455d823997c565ebea/docs/WORK-CATALOG.md) · [Request flow](https://github.com/BeyondRelations/Agent-Workflows/blob/ffe492fe2b2f11d7c6c3da455d823997c565ebea/docs/REQUEST-FLOW.md) · [Read scope](https://github.com/BeyondRelations/Agent-Workflows/blob/ffe492fe2b2f11d7c6c3da455d823997c565ebea/docs/READ-SCOPE-ISSUANCE.md)
