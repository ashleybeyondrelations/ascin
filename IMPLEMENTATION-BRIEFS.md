# ascin implementation briefs

Baseline reviewed at `e842046`. Each numbered section is an assignment that a Maintainer can pick up against a pinned source set. The acceptance checks and suggested ordering are proposals. Record candidate, test and release evidence on the job that does the work.

## What works today

| Capability | Implemented | Next gap |
|---|---|---|
| Author and build | A Maintainer can read pinned Git source, propose a candidate, and hand its receipt to another job. Registered check and build tools test a pin and produce a digest-addressed executable. | A host needs a release record tying validation and exact executable bytes to an eligible destination. |
| State and restart | SQLite bootstrap migrations run transactionally through schema 4. One local process locks the state directory. Startup resumes queued work and marks running calls interrupted. | A replacement needs a stable hub identity, a drain boundary, recoverable data and a durable account of which executable owns which dataset. |
| Registration and authority | SQLite holds roles, profiles, job actions and source bindings. The API exposes them on loopback. The local operator uses one bearer token. | A release needs attributable approval. Tools and whole sets need independently published revisions, selectable per receiver while older revisions remain usable. |
| Execution and monitoring | The hub runs a tool worker and a separate provisioning worker. Callers can retrieve invocation status and results. | Remote enrollment, worker leases, pollers, subscriptions and hub-to-hub delivery still need implementation. |

Evidence in the checkout includes the [registered tools](tools.json), [startup and API routes](src/main.rs), [admission and recovery logic](src/store.rs), [worker and artifact handling](src/worker.rs), and [provisioning acceptance test](tests/provisioning.py).

## First milestone

From a maintenance job, a caller requests a tested release on one disposable Linux host and disconnects. The host completes or recovers the handoff while coordination is offline. On reconnect, the caller can retrieve the outcome by the original release ID and see which build and dataset are serving. Run the same acceptance on Windows x86-64 before claiming support there.

Start with brief 1. Once the release record has an agreed example, briefs 2 and 3 can use it independently. Brief 4 joins them for the first unattended takeover. Briefs 5 and 6 extend that result to ordinary tool rollout and upgrades of the launcher itself. These numbers describe work items. Registered names and contract versions are decided when their inputs and effects are defined.

### 1. Register the release candidate and its validation evidence

**Build on** the proposal, check and build receipts already available. Give a maintenance job a registered operation to publish an immutable release manifest. Link the source pin, passing check, artifact digest, native target, compatible schema and host protocol, previous release and applicable migration references. A tester runs a bounded check against the staged executable and attaches its result to that manifest. Return a release reference both managed and external callers can resolve.

**Done when** a fresh tester can start with only the reference and identify the exact tested executable. A mismatched source pin, substituted bytes or wrong native target fails validation. Publishing and validating a candidate leaves the serving selection intact. Its reference becomes the common input for briefs 2 and 3. [Registered build and release chains](DESIGN.md#registered-build-and-release-chains)

### 2. Rehearse migration and prove the rollback boundary

**Build on** the release manifest and existing SQLite migrations. Register a rehearsal tool that runs the declared migration on an isolated SQLite backup with external effects disabled. Include retained Git pins, referenced artifacts and access to separately provisioned service identity in the recovery inventory. Capture schema versions, applied migration IDs, continuity checks and the rollback method against the exact release.

**Done when** a rehearsal preserves a job, queued invocation, assignment, historical receipt and reachable artifact across migration and restart. For a compatible upgrade, use the old binary to read and continue work acknowledged by the new one. For an incompatible upgrade, demonstrate recovery before the first new authoritative write and a rehearsed reverse migration or forward recovery after it. Reject a release whose claimed recovery path fails. [Coordination database and recovery](DESIGN.md#coordination-database)

### 3. Build the host launcher and recovery entry point

**Build on** the manifest, a disposable service, and a stable logical hub ID. Define one host transaction that stages exact executables, verifies host-bound approval offline, checks the expected current generation, and journals its progress outside the hub database. Install a small recovery entry point that can resume a pending transaction with coordination offline. Start with a Linux process fixture. Preserve the same contract for native service integration on Linux and Windows.

**Done when** a duplicate release request resolves the recorded transaction, stale or wrong-host requests leave the serving instance alone, and a crash on either side of the executable/dataset selection commit recovers exactly one owner. Exercise operator-initiated takeover against the surviving dataset, including fencing the former owner when the host changes. Retain the previous verified executable. [Hub recovery](DESIGN.md#hub-recovery) and [cutover details](DESIGN.md#cutover-details-to-exercise)

### 4. Activate a coordinator release through coordination

**Depends on** briefs 1–3. Expose activation as a restricted registered action. Record who approved the exact release, target and expected generation under authority independent of the candidate author. The host must durably acknowledge the handoff before the hub pauses admissions and claims. Drain to a deadline, preserve outstanding IDs, reconcile ambiguous effects and switch the approved executable/dataset pair. Before reopening dispatch, check hub identity, digest and schema, then run an isolated invocation and verify its receipt.

**Done when** the initiating agent can disconnect and a replacement hub still records one outcome on the original job. Interrupt separate trials after shutdown and after migration. Queue work before cutover, accept work after it, exercise rollback, and account for a late worker receipt exactly once. Record interruption time and the selected generation. Run the native service test on each supported OS. [Unattended execution](DESIGN.md#unattended-execution)

### 5. Roll out a tool or tool set while calls are active

**Build on** the release and approval references. Let the hub publish and validate an immutable tool-set manifest, retain multiple approved revisions, and conditionally select one for each receiver. Record intended and confirmed bindings per service. Pin the implementation at admission so a queued call, a retry and a dependent call use the correct set.

**Done when** a managed author changes a tool, an independent tester validates it, and a fresh agent discovers and calls it after approval. Hold an old call open during activation and prove a new call completes on the new revision. Repeat with a producer/consumer set and one target offline. Retire the old revision after consumers, pins and the rollback window permit it. [Tool revisions and uninterrupted activation](DESIGN.md#tool-revisions-and-uninterrupted-activation)

### 6. Upgrade the launcher through the same release path

**Depends on** the host journal and recovery entry point from brief 3. Build the launcher as its own native release. Pin its digest for every active takeover. Trial a candidate launcher on a disposable service under the real service identity before changing the default. Keep the recovery entry point and last confirmed selection independently usable.

**Done when** a failed trial or reboot restores the last confirmed launcher, an in-flight hub release finishes with its pinned launcher, and a release requiring both upgrades confirms the launcher first. Verify restart and filesystem behavior on Linux and Windows. [Upgrading the host launcher](DESIGN.md#upgrading-the-host-launcher)

## Remaining design gaps

| Area | First observable result |
|---|---|
| Participant identity, grants and direct registration | Two independently identified grant managers can authorize or revoke within their scope. A managed and an external caller can register and resolve the same approved capability through coordination. Start with the narrow release approval needed in brief 4. |
| Chains, JobTypes and SourceSets | A registered chain can use multiple JobTypes and named SourceSets. Resolve shows which actions a participant can use on each binding. A diagnostic branch can access its logs while the monitoring step retains its original scope. |
| Remote monitoring and command | Enroll a test receiver over authenticated HTTPS through a registered connector. Observe health and change a sampling interval. Lose the acknowledgment, reconnect, and verify one applied command. This is the first non-build workload. |
| Packets, waits and subscriptions | Persist a result and its delivery cursor. Verify that a retry schedules one callback, `latest()` schedules none, and unsubscribe survives restart. Exercise deadlines, cancellation and holding or releasing a waiting inference slot. |
| Worker capacity and hub federation | Enroll a second worker and observe overlapping execution. Disconnect two hubs and reconnect them. Verify authorized summaries transfer once, preserve origin, and leave raw samples at the owning hub. |

The [design acceptance cases](DESIGN.md#acceptance-cases) give the fuller scenarios for these follow-on briefs.
