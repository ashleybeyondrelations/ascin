# Ascin deployment and Agent Workflows transition

First deliver standalone Core Coordination and a separately deployable Ascin Flow State (Flow) that can recover an agent handoff through Core’s public interface. Then use that agent chain to build the excerpt feature on the running Linux hub and use it on the next issue to group Flow’s role threads in the app. The [design](DESIGN.md#core-coordination-and-ascin-flow) defines ownership and the [implementation briefs](IMPLEMENTATION-BRIEFS.md#delivery-order) give the execution order.

## Production target

The designated production copy is the native Ascin installation on `brs-ubuntu`, with its original dataset in the checkout’s `.ascin/state/`. The launcher-managed datasets are under `.ascin/production/datasets/`. Preserve the job history when commissioning the service. Flow deploys each candidate to a disposable Linux receiver and records its individual Test Acceptor result. An authorized batch trigger selects the production changes. Deployer promotes the combined artifact verified on disposable, and Production Acceptor verifies the serving revision and each selected issue before closure.

At designation the hub was offline. An offline rehearsal on a WAL-aware copy migrated schema 4 to 29, passed SQLite integrity checking and retained all 8 jobs and 17 successful calls. The signed native launcher confirmed generation 1 on schema 29 from source commit `09de23d` as `commission-baseline`. The original dataset and pre-commission database backup remain on disk. Coordination and Flow run as separate enabled user services. A registered Flow status call verified that the receiver responds through Coordination. The fixture deployment operations still need an Ascin release receiver for disposable and production acceptance.

For the first live rehearsal, the owner authorized provider use ahead of automatic budget enforcement. Keep the test and production selection separate. Both hosts start at the same generation-1 artifact. The native Flow definition calls for disposable acceptance, promotion, and a fresh production acceptance. Use the release bridge to check and build the reviewed case commit, publish it, run separate validation and migration rehearsal, and stage the resulting artifact. Final activation still requires consumption of the disposable acceptance evidence. [Native Flow route](flow/native-maintenance.json) · [Release preparation](flow/native_release.py)

The assignment-allowance release `assignment-allowances-813c3b5` is confirmed as generation 2 on both hosts. Both serve artifact `70cacd9fa35414da3299b5baf21eb27e16ec033563ca4013720f7d9f7ff31f6a` from schema 30. The installed candidate commit `db2e55b` has the same tree as reviewed commit `813c3b5`. The schema-29 verifier could not classify the new tables, so the updated verifier ran against a consistent copy of production to generate the migration receipt. The signed cutover compared the quiesced source database to that snapshot, preserved the old dataset, and confirmed the candidate executable. The disposable Flow test verified allowance continuation before production promotion. Flow remains stopped and disabled while the live feature rehearsal is paused.

The native route enrolls distinct Production Deployer and Production Acceptor roles. It gives the disposable and production stages separate jobs and operation grants. Production promotion receives the exact candidate publication, disposable verification receipt, Acceptor report and approved artifact digest. The production observation must match the disposable digest and reviewed source commit before production acceptance. Enroll the delivery jobs against the native receiver with `flow/enroll.py --definition flow/native-maintenance.json --native-receiver RECEIVER`. Deploy and promote grants are issued for the exact operation inputs. The scripted route proves these handoffs. The live native receiver is selected as `ascin-native-targets` and uses the native launcher and the installed Ascin API. For a candidate, its protected approval directory carries the staged release receipt, signed approvals for both hosts and an artifact-pinned API probe. The receiver keeps delivery outcomes across restarts. Observation rejects a missing or mismatched deployment receipt, and promotion requires passing disposable evidence for the same artifact.

Release `checked-publication-f202495` is confirmed as generation 3 on both hosts at schema 30. The installed candidate commit `ca6dc51` matches the reviewed tree at `f202495`. The native rollout validated the same artifact on disposable and production. Flow restarted with the live issue `read-first-line-scopes-v3` pinned to this generation.

Release `provisioned-role-threads-2dbfecb` was confirmed as generation 4 on both hosts at schema 30. Both served artifact `67befd511da7ab39b6f944508956f8b06a1ac07eeba003a1e0a1f4343118f939`. Agent Provisioning creates top-level role threads, applies stable role numbers and releases the provider writer for same-thread continuation. A live provider probe confirmed project membership and read access from a second client. The desktop can open a named test thread from history, and its sidebar still omits the provider project membership. The previous read-first rehearsal remains closed.

New maintenance cases pin the P3-07A routing. Per-job Test Acceptor approval makes a reviewed change eligible for a batch. Production batching requires an explicit authorized trigger and an enrolled combined-batch receiver. The combined receiver operations are still outstanding, so production batching is unavailable.

The P3-07A pilot patch received two operator corrections to the migration array length and the launcher schema list for schema 31. The corrected tree passed 17 standard tests and the isolated batch test. The disposable launcher confirmed `pilot-batch-integrated` at generation 2 from source pin `a1f0aae`. The operator cancelled the original pilot job `production-batch-brief` at the publication gate with its patch and receipts retained.

The production build pinned the same Git tree at `424dd75`, passed all 17 standard tests and release smoke validation, and produced the same artifact digest as the disposable installation, `8ea0b810cb2bc17f928b3341194bfaec004fc4e0f049fd95463d50c5be0c35aa`. After a rehearsal against the production snapshot, the signed launcher confirmed `production-batch-v31-release` at generation 5 and schema 31. The prior schema-30 dataset remains on disk. Coordination, Flow and the native receiver were verified running, and the batch queue was idle.

The compile-only P3-07 publication preflight first went live as `publication-preflight-v32`, production generation 6 and schema 32. Flow requests an isolated Linux compile of the exact reviewed candidate before asking for a publication grant. The granted input names both the independent review and passing compile receipts. The operator deployed source tree `6c33371` at serving pin `b930e7d` after all 17 standard tests passed. A scripted rehearsal on the release executable reproduced the migration-count error, routed a mechanical repair, independently checked the replacement, held for a matching grant and reached disposable acceptance. Coordination and Flow are running. The next live checkpoint is one managed case through Test Acceptor on disposable.

Production previously served `preflight-artifact-v33`, generation 7 and schema 33, at source pin `43f177d`. Flow builds the exact reviewed Rust candidate once before publication. The release preparation tool reuses that executable and its digest, while independent release checks and installed verification still run. All 17 release checks passed. A scripted Flow run on the release executable verified artifact reuse, rejected a substitute build receipt and reached disposable acceptance. The signed cutover preserved the prior dataset and occurrence pins. Coordination, Flow and the native receiver are running.

Production serves `batch-status-v33` at generation 8 on schema 33. The release tree matches GitHub main `4aef1e1` and includes the reviewed status message and previously merged thread-naming fix. All 17 release checks passed. A disposable Flow run on the exact release binary verified that an eligible case reports the waiting message and its Test Acceptor receipt. The signed compatible cutover kept the generation-7 dataset. Coordination, Flow and the native receiver are active, and the production batch queue is idle.

For `cleanup-disposable-scratch-live-v2`, run the updated Flow and native receiver scripts before disposable verification. The signed disposable installation and artifact-pinned API probe identify the case publication. Verification uses the installed disposable worker and its offline build toolchain to settle two builds at that exact source pin. The native receiver retains the case evidence before it calls the installed API to reclaim the selected build's scratch. The API observes both targets and the receiver retrieves the archived executable and exact case evidence again after cleanup. The installed executable checks missing-evidence refusal in a temporary private fixture. The native receiver hands the resulting Coordination artifact receipt to `flow-acceptor`. Test Acceptor evaluates that receipt and Flow publishes eligibility after the passing report includes the exact artifact read.

## Starting evidence

The code reviewed is the `409ddd5` implementation in checkout `751b1d6` (schema 26). The standard suite passed again on this checkout on 2026-11-30 (three Rust tests and eleven integrations). The earlier project-host runs separately exercised browser/API, remote rollout, migration and native Linux takeover. The external review reported a launcher regression under an alternate interpreter on PATH. A locally successful run and the separately reproduced failure both matter for the next native takeover. [Historical results](docs/archive/implementation-briefs-751b1d6.md#acceptance-coverage-after-the-linux-implementation) · [Architecture evaluation](docs/archive/ascin-architecture-evaluation-409ddd5.md)

Existing tests cover delegated tool/check/consumer registration, selection while old calls retain pins, and SourceSet replacement for future jobs. Two installed self-maintenance takeovers were recorded with a scripted provider. Those tests establish mechanics. The separate Flow process, its restartable agent chain and the two live features authored through that chain are planned acceptance work. [Capability fixture](tests/capability.py) · [Installed fixture](tests/self_maintenance.py) · [Review reconciliation](IMPLEMENTATION-BRIEFS.md#disposition-of-the-external-briefs)

The standalone Core read and revocation checkpoint has passed on a disposable Linux hub. The next brief enrolls the scoped roles and worker for the maintenance chain. [P3-01 results](IMPLEMENTATION-BRIEFS.md#p3-01-prove-standalone-coordination)

## Phase 3. Managed feature authoring and in-place self-maintenance

The next milestone is [two live jobs through disposable acceptance](IMPLEMENTATION-BRIEFS.md#p3-08a-run-two-live-jobs-through-disposable). Finish the in-progress single-case disposable path and prove the automatic disposable release path on a fresh case. Deliver the originating-thread callback next, then complete per-job scratch cleanup, the shared disposable reservation, and the two-worker provisioning checkpoint. Once those checkpoints pass on the intended disposable setup, start P3-08A as the two-issue test. Use production eligibility as the stop point for both cases.

| Checkpoint | Deliverable and evidence | Briefs |
| --- | --- | --- |
| Core stands alone | Deploy Core without Flow. Register a read-only connector and call it directly and in a manual chain. Retain the receiver, source, grant and result receipts. Keep signed activation and recovery with their current owners. | P3-01 |
| The Flow chain is ready | Register the scoped roles and common handoff contract. Enroll the independent Coordination admin and rehearse a direct grant and revocation with the primary key holder unavailable. Run Flow as a separate client with its own SQLite store. Exercise the same connector and a fixture maintenance issue. Stop Flow at a handoff, use Core manually, restart Flow and recover the same assignment exactly once. | P3-02–04 |
| First live Flow issue | Submit one outcome to the rehearsed chain. Using the existing pinned readers, its agents scope, test, author, review, integrate, deploy and accept “start here” excerpts. A fresh job opens with hints and a consumer expands the actual excerpt on the approved revision. Keep the Flow occurrences and Core receipts together. | P3-05 |
| The chain uses its own feature | The Scoper receives an outcome-only brief and supplies pinned starting lines for building the Ascin Flows app project and visible role threads. Capture actual reads and compare time and read counts with the excerpt rehearsal. | P3-05A |
| Session usage | Use the promoted reader to build the scoped session-usage connector. Call it directly, through a manual chain and through Flow under equivalent authority. | P3-06 |
| One live disposable acceptance | Resolve the installed verification access denial. Prove one approved artifact goes from publication through release preparation, installed verification and Test Acceptor. Stop when the case is production-eligible. | P3-07A.1 |
| Automatic disposable release | Enroll test-only signing and exact grant delegation. Reuse the reviewed executable and stop at Test Acceptor without individual release approval. | P3-07A.1b |
| Originating-thread callback | Deliver one scoped owner question to the initiating thread and resume after an authenticated answer. Prove acceptance and failure notices in separate checkpoints. | P3-08.3 |
| Per-job scratch cleanup | Reclaim disposable checkouts and build targets as jobs settle. Preserve handoff and recovery evidence, verify selected NAS copies, and exercise failure, cancellation and restart. | P3-07B |
| Shared disposable target | Reserve the target before deployment and hold it through Test Acceptor. Verify that waiting jobs can keep authoring or building and that restart preserves the reservation. | P3-07D |
| Two provisioning workers | Show two Coder assignments overlap. Verify Deployer can also start while Coder is active and a third assignment waits for capacity. | P3-08A.0 |
| Two overlapping live jobs | Run two small independent cases with separate artifacts and acceptance receipts. Both reach production eligibility while the production queue stays idle. | P3-08A |
| Explicit production batches | Admit an authorized batch and verify the combined artifact on disposable. Advance main to the exact tested commit, record the Git receipt, then deploy that artifact once with a separate acceptance result for each issue. Keep one production run per target through acceptance and recovery. | P3-07A.2–3 |
| After production acceptance | Reclaim completed batch scratch once holds are released. Verify selected NAS copies and retain the serving and rollback releases, datasets and per-job evidence. Keep cleanup retryable independently of deployment. | P3-07C |
| Scale and installed acceptance | Exercise receiver-specific checks, six active logical issues, shared builds, bounded rework, a leased builder, archive and recovery. On a disposable Linux host the same Flow chain drives two successive live changes and a fresh job on the final release. | P3-08–11 |

The excerpt build begins after the separate Flow process passes its handoff rehearsal. The Scoper initially has ordinary authorized whole-file access. The new hint-bearing job-open contract and reader are products of that issue. Initial trust enrollment and signed owner selection are expected. A human preparing the patch, choosing each next role or carrying evidence between agents leaves an open self-maintenance gap. Native changes use build, rehearsal and Launcher. Compatible registered tools can be promoted on their enrolled runtime. [Registered development tools](DESIGN.md#the-first-registered-development-tools)

**Phase gate.** Link the Core-only read, the resumed Flow occurrence, each live feature's failing/passing checks and promotion, and both installed takeovers. Trace the authorized source scope, actual reads, independent approval and observed serving revision for each change. Exercise direct administration with the portal offline. Verify launcher and migration continuity, sandbox coverage for every ownership mode, pause/recovery and off-drive archive readback. Record the fixture, live-provider and installed evidence separately. [Ordered briefs](IMPLEMENTATION-BRIEFS.md#delivery-order) · [Four-document coverage](IMPLEMENTATION-BRIEFS.md#coverage-of-the-four-review-documents)

## Phase 4. Enforce security provenance and scoped access

Start after Phase 3 is stable. Coordination owns authorization, source provenance and execution records. Workers and connectors enforce the assigned scope at the point of use. Flow carries the registered references and receipts through the workflow. Keep direct administration and inspection available with Flow offline.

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

**Phase gate.** Collect passing evidence for the applicable briefs. After revocation, source replacement and restart, verify provenance reconstruction, scoped file and command denials, isolated scheduled callbacks and bounded operation under load. Record any deployment mode still awaiting its recovery rehearsal. Use the resulting contracts and evidence when starting Phase 5.

## Phase 5. Bring in specialist-led issue workflows

After the Phase 3 gate passes, carry its Ascin maintenance route, starting excerpts and independent acceptance into the pilot. At Phase 5 kickoff, review the then-current Agent Workflows implementation against its catalog and select the routing, handoff, evidence and limit mechanisms to reuse for the pilot. Use the Agent Workflows work catalog, durable request flow, scope issuance and guarded issue transitions as references for existing behavior. Keep office-specific steps in versioned chain definitions, role profiles and registered adapters. Start with the existing generic Maintainer and Tester where they fit. Define specialized roles with a purpose, permitted actions, SourceSets, model/effort, budget and completion receipt when a separate trust or evidence boundary requires one.

The starting chain gives specialists authority to decide the next step within the issue's approved scope. An intake specialist can route to investigation, ask a named question, or propose a plan. A reviewer or Tester can send a proposal back for rework, ask for evidence, or recommend moving forward. Flow records each recommendation with its evidence and reason against the issue's pinned definition. Core admits only an authorized transition with matching grants, budgets and current parent state. Scope expansion, publication and deployment follow their own approval paths. Cap repeated rework and surface a specific blocker when the same transition lacks new evidence.

| Increment | Registered workflow and tools | Gate |
| --- | --- | --- |
| Offline rehearsal | Parent request, intake, issue and source evidence readers, plan and scope proposal, human question and answer, bounded handoff and status/reply delivery. Use fixture adapters. | Exact retries preserve one job and reply. Restart preserves an awaiting question. Cancellation stops downstream work. A blocked step records one actionable reason and resumes after new evidence or an authorized decision. |
| Read-only Operations pilot | Route approved intake to scoped issue history and pinned Git readers. Return an attributed finding or a question to the originating channel. Reuse field limits, evidence custody and guarded parent scope. | Compare results in shadow mode and verify scope, issue attribution, data versions and reply routing. Give one system authority to reply for each request. |
| Private implementation and test | Follow an approved plan through isolated authoring, build and independent test. Add registered Java/Gradle recipes through the worker profile when needed. Return a reviewable diff, build evidence and tested proposal to Operations. | Five consecutive requests reach a tested proposal and a reply through the registered chain, without manual transfers. Separately record missing scope, rework, budget exhaustion and test failure. |
| Guarded writes and deployment | Add issue transition, publication, installation and notifier adapters one at a time. Bind approvals to exact revisions, destinations, expected state and evidence. Preserve independent tests and unknown-outcome reconciliation. | Each adapter passes stale-state, interruption and replay tests, with verified destination readback and explicit approval for the selected live scope. |

Workflo maintenance gets its own JobType with approved Workflo database and Java client sources. Apply its configurable scope-approval rule when a proposed change touches more than six files or more than 100 changed lines. The reviewed counting method, including renames and binary files, awaits the Workflo owner’s decision. This is a change-review trigger. The Scoper's suggested reading ranges are independent of it. A shared Workflo build can serve several issues, each with its own acceptance result. The user decides production readiness.

Record parity by workflow, with an owning hub, target service, evidence requirement and a rollback procedure. Keep Agent Workflows serving while Ascin runs fixtures and read-only shadow traffic. For a cutover, freeze new intake on the old route for that slice, account for pending jobs and replies, then transfer the route to one authoritative writer. Preserve historical IDs and receipts by reference. Rehearse restoring routing and reconciling outstanding work before retiring the old route. Start with the read-only Operations slice. Move other office workflows after their own gates pass.

[Ascin design](DESIGN.md) · [Implementation and acceptance briefs](IMPLEMENTATION-BRIEFS.md) · [Agent Workflows work catalog](https://github.com/BeyondRelations/Agent-Workflows/blob/ffe492fe2b2f11d7c6c3da455d823997c565ebea/docs/WORK-CATALOG.md) · [Request flow](https://github.com/BeyondRelations/Agent-Workflows/blob/ffe492fe2b2f11d7c6c3da455d823997c565ebea/docs/REQUEST-FLOW.md) · [Read scope](https://github.com/BeyondRelations/Agent-Workflows/blob/ffe492fe2b2f11d7c6c3da455d823997c565ebea/docs/READ-SCOPE-ISSUANCE.md)
