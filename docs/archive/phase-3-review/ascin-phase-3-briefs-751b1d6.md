# ascin Phase 3 implementation briefs and open-question answers

Reviewed at [`751b1d6`][repo] on 2026-11-30. The only changes since the code baseline `409ddd5` are planning documents, so every source reference below applies to both commits. Intended location in the repository: `docs/phase-3-review/phase-3-briefs.md`.

This document does three things: turns the Phase 3 plan into eleven assignable briefs in dependency order, answers the six plan-owner questions and the nine missing parameters from Q&A item 62, and lists the decisions that only the plan owner can make.

**Evidence labels used below**

- **Ran** means I executed it in a Linux sandbox against this commit while writing this document.
- **Read** means it comes from reading the cited source lines. It was not executed.
- **Proposed** means a design recommendation. Nothing in the repository implements it yet.

The sandbox has no systemd user manager, so the live self-maintenance fixture ([tests/self_maintenance.py L99][sm-systemd]) was not run. Nothing in this document was exercised with a live provider.

## Findings that change the plan

These seven points come from the source and are not yet reflected in the planning notes. Each one shapes a brief.

| # | Finding | Evidence | Consequence |
|---|---|---|---|
| 1 | A "job" in the Q&A is not a `jobs` row in Core. One maintenance cycle already spans several Core jobs, because an independent check must run in a different job with a different owner. | Read: [capabilities.rs L167-176][cap-indep], [self_maintenance.py L155-159][sm-loop] | The stable unit for limits, rework counters and closure has to be the **issue**. Core jobs stay as the pinned execution contexts underneath it. See brief 5. |
| 2 | Core runs one managed agent at a time. There is a single provisioning thread and its loop blocks until the adapter finishes. | Read: [main.rs L651-662][main-prov], [provision.rs L398-420][prov-run] | "Six concurrent jobs" cannot be demonstrated until provisioning is a pool. See brief 6. |
| 3 | Token usage is never recorded. The adapter drops every provider notification that has no request ID, and `assignments` stores only session, model and effort. | Read: [codex_adapter.py L77-78][adapter-drop], [provisioning.sql L20-26][prov-assign] | The session-usage connector must report tokens as unavailable until the adapter forwards usage. Token allowances depend on the same change. See briefs 4 and 6. |
| 4 | A wait lease is capped at 300,000 ms and a held wait keeps the assignment running. | Read: [waits.rs L46][waits-lease], [codex_adapter.py L96-101][adapter-hold], [rollout_host.py L79-90][drain] | A pause for user approval cannot be a held wait. It has to end the assignment and be recorded on the issue. See brief 6. |
| 5 | Job types, roles and agent profiles exist only as rows inserted by schema migrations. The registry tool has no kind for them. | Read: [registry_tool.rs L69-138][reg-kinds], [chains.sql L17-30][chains-seed] | Every Flow role would otherwise cost a schema migration and a coordinator release. See brief 2. |
| 6 | Nine persisted tables have no continuity category: `agent_actions`, `agent_profiles`, `agent_roles`, `job_actions`, `job_types`, `receiver_bindings`, `rollout_gate`, `source_sets`, `tools`. | Ran: compared every `CREATE TABLE` in `src/*.sql` with the 77 entries of [`_CATEGORIES`][snap-cat] | The verifier cannot currently detect a lost role, permission or tool definition, which is exactly what slice 5 of the notes asks it to prove. See brief 1. |
| 7 | Core has no rollback operation. The host launcher accepts a signed `rollback` action, but no registered tool reaches it. | Read: [host_launcher.py L117][hl-actions], [host_launcher.py L214-226][hl-rollback]; no match for "rollback" as a tool in `tools.json` | "Rollback as a distinct approved operation" is new work on the Core side, small on the host side. See brief 8. |

## How the briefs map to the plan

| Brief | Deployment plan item | Review-notes slice | Where the work lives |
|---|---|---|---|
| 1. Restore the regression baseline | Launcher and continuity | 5 | Host launcher, migration verifier |
| 2. Register job types, roles and profiles | Register runtime profiles and role definitions | 2, 4 | Core registry (data only) |
| 3. One execution boundary for every owner | Execution boundary | 3 | Core worker |
| 4. Session-usage connector through both clients | (first demonstration) | 1 | Registered connector, adapter |
| 5. Durable transition contract | (prerequisite for the live cycle) | 2 | Core, three tables and one route |
| 6. Allowances, pause and continuation | Execution boundary, lease renewal | 4 and closing paragraph | Core admission and provisioning |
| 7. Leased remote Cargo build worker | Runtime execution in workers | 3 | Registered worker, one upload route |
| 8. Named checks, pinned suites, lineage, rollback | Owner test suites, lineage, rollback | 5 | Core checks and release |
| 9. Flow client on a pinned definition | Live Maintainer to Tester to approver | 4 | External Flow process |
| 10. Retention, drain and recovery evidence | (gate evidence) | 5 | Registered tools, tests |
| 11. Gate run | Gate, external portal | 5 | Tests on an installed host |

Briefs 1 to 4 have no dependency on each other and can start today. Brief 5 needs brief 2. Briefs 6 and 9 need brief 5. Brief 7 needs brief 3. Brief 11 needs all of them.

## Briefs

The format follows [IMPLEMENTATION-BRIEFS.md][impl-briefs]. Each brief adds a line saying what stays in Core, what is a registered addition, and what belongs to Flow, so the Core footprint stays visible.

### 1. Restore the regression baseline

**Build on** the host launcher and the migration verifier. Two defects block every later acceptance run.

First, [launcher_bootstrap.py L187][lb-exec] re-executes with `argv[0]` set to the bare name `python3`. Every other call site passes the full path ([rollout_host.py L60][rh-python], [ascin-recover L5-10][recover]). Change the first list element to `/usr/bin/python3`. Also replace the bare `python3` used for operator-owned release validation at [release.rs L270][rel-python].

Second, add the nine tables from finding 6 to [`_CATEGORIES`][snap-cat]. Add a second map of rebuilt or ephemeral tables, each with a written reason, and make the verifier fail when any table in `sqlite_master` appears in neither map. Migrations do legitimately rewrite seeded registry rows, for example [capabilities.sql L28-30][cap-rewrite] removes two Tester actions and changes a handoff text. Let a migration declare such a change as `(table, key, reason)`. [`verify_continuity`][snap-verify] then fails on any difference that was not declared.

**Core, registered, Flow.** Host and verifier only. No new route, table or tool.

**Done when** `tests/launcher_upgrade.py` passes with a different `python3` first on `PATH`. A new table without a classification fails the verifier. A populated upgrade fixture that drops one `agent_roles`, `job_actions` or `tools` row fails, and the same change passes once declared with a reason.

**Evidence.** Ran: the launcher test fails at this commit in a sandbox where `/usr/local/bin/python3` precedes `/usr/bin/python3`, and passes after the one-element change at L187. The continuity change is proposed.

### 2. Register job types, roles, agent profiles and run profiles

**Build on** the registry tool, which already registers checks, consumer roles, workers, connectors, chains, source sets, source bindings and queue policies ([registry_tool.rs L69-138][reg-kinds]). Add four kinds using the same rule chains use: an identical re-registration succeeds, a different body under the same ID is a conflict, and a change takes a new versioned ID ([chains.rs L96-128][chains-register]).

- `job-type`: the ID and its actions, each `(tool, source role, operation)`. This is what the `job_types` and `job_actions` seeds do today ([chains.sql L17-22][chains-seed]).
- `agent-profile`: model and effort ([provisioning.sql L1-5][prov-profiles]).
- `role`: name, purpose, handoff text, job type, source set, default profile, a list of tools and one completion tool. Today's consumer-role registration takes a single tool ([capabilities.rs L247-251][cap-exposure]); this generalises it to the multi-tool roles the seeds already create ([chains.sql L23-30][chains-seed]).
- `run-profile`: the limits and failure contract for a tool. The schema is in the appendix. A second small table binds a tool to a profile, and the profile ID is pinned on the call at admission so the receipt shows which limits applied.

Keep registration operator-only for Phase 3. Scoped registration belongs to Phase 4.

**Core, registered, Flow.** Core gains four registry kinds and two tables (`run_profiles`, `tool_run_profiles`). Every role, job type and profile after that is registered data.

**Done when** a direct client registers a job type, a source binding, a three-tool role and a run profile with no schema migration and no restart. An agent provisioned in that role is offered exactly those three tools. Re-registering with a different body is refused. The registered rows survive a populated upgrade under the verifier from brief 1.

### 3. One execution boundary for every owner

**Build on** `worker.rs`, which the boundary review already identifies as the extraction seam. Six changes, all inside the worker:

1. **Select isolation by tool, not by owner.** Candidate code is sandboxed only when the job owner is a participant: [worker.rs L136-143][worker-iso], [release.rs L236-275][rel-iso] and [migration.rs L179-182][mig-iso]. Remove the three owner conditions and take the isolation mode from the tool's run profile. A tool that needs the host, such as the tests currently skipped with `enrolled_linux_host_`, gets an explicit `host` profile that only the operator can bind.
2. **Enforce a run deadline.** Only start deadlines exist ([registry.sql L2][reg-queue], [lifetime.rs L15-19][life-expire]). `execute` and `json_tool` block in `wait_with_output` with no limit except where a wrapper supplies one: 1,200 s for Cargo ([cargo_worker.py L36][cargo-timeout]), 15 s for schema tools ([python_worker.py L25][py-timeout]), 20 s for execution-protocol tools ([worker.rs L85-88][worker-timeout]), and none for the remaining path ([worker.rs L92-94][worker-none]). Replace the blocking wait with a supervised one: own process group, poll every 250 ms, kill the group at the profile's `wall_ms`, record `expired` with detail "Run deadline elapsed".
3. **Honor cancellation of running calls.** Cancel sets `cancel_requested` and settles calls that are still queued; a running call carries on ([lifetime.rs L60-65][life-cancel]). The same poll loop reads the flag and records `cancelled`.
4. **Apply CPU, memory, process and file-size limits from the profile.** The Python wrapper sets three of them already ([python_worker.py L11-14][py-limits]); the Cargo wrapper sets none.
5. **Separate long work from short.** There is one ordinary worker thread ([main.rs L675-680][main-worker]). Add a second lane for profiles marked `long`, so a 20-minute build does not hold up a 15-second tool. Brief 7 later moves that lane to a remote worker.
6. **Make artifact publication durable.** [`archive`][worker-archive] renames without syncing. Sync the staged file and its directory before the rename, as [`Launcher.commit`][hl-commit] does.

Extract [`execute_worktree`][worker-exec] plus the supervised wait into one helper. The local worker, [`capabilities::check`][cap-check] and brief 7's remote worker all call it. Approval, release selection, receiver confirmation and receipt recording stay in Core.

**Core, registered, Flow.** Core worker only. No new route or table beyond brief 2's profiles.

**Done when** one candidate test that tries to reach the network and to write outside its worktree fails identically for an operator-owned, participant-owned and assignment-owned job. A tool that sleeps past its deadline ends `expired` within two seconds of it and leaves no child process. Cancelling a running call ends it `cancelled`. A restart mid-run still yields `interrupted` ([store.rs L141-142][store-recover]). A short tool submitted during a long build finishes first. Killing the coordinator during `archive` leaves either no artifact or one whose bytes match its digest.

### 4. Session-usage connector through both clients

**Build on** the connector path that already exists. A connector revision is registered and selected through [main.rs L523-530][main-conn]. Registering an operation creates a `receiver-json.v1` tool and admits it to `ascin.monitor.v1` jobs ([connectors.rs L220-256][conn-op]). Chains already accept `receiver-json.v1` steps ([chains.rs L67-76][chains-allowed]). `examples/monitor_connector.py` is the working template.

The connector is a registered addition, not Core. Operation `session.usage.v1` on receiver `ascin.sessions` takes a job ID and returns, per assignment: role, state, session ID, model, effort, accepted, started and ended times, number of tool calls, and token totals. Every value carries its source. It reads Core's existing read routes, mainly [`GET /assignments/{id}`][main-assign] and [`/invocations/{id}/timing`][life-timing].

Do it in two steps.

- **Step A, no Core change.** Token fields are `null` with `tokens_source` set to "unavailable: adapter does not record provider usage". This alone satisfies "mark unavailable counts explicitly".
- **Step B, small Core change that brief 6 needs anyway.** The Codex app-server reports cumulative usage in `thread/tokenUsage/updated` notifications, with `inputTokens`, `cachedInputTokens`, `outputTokens`, `reasoningOutputTokens` and `totalTokens` ([Codex app-server README][codex-readme]). In [`handle`][adapter-drop], forward that notification for the assignment's own thread as a `usage` event. In [`provision::execute`][prov-exec], store the latest total in a new `assignment_usage` table and return it from the assignment lookup. Give `tests/fake_codex.py` a fixed usage event.

One limitation to accept knowingly: the receiver claim payload carries only the call ID, tool and input ([receiver.rs, claim payload][recv-claim]), so the connector cannot tell who asked. For the pilot it runs on loopback with a read credential and anyone admitted to the operation can read usage for any job they name. Scoped reads are Phase 4.

**Core, registered, Flow.** Registered connector and operation. Core gains one table and one adapter event in step B.

**Done when**, with Flow not installed, a direct client registers the revision and operation, selects it, calls it in a monitor job and reads the receipt. The same operation runs as the single step of a registered chain. Unavailable counts are `null` with a reason and never zero. After step B, a fixture assignment reports totals equal to what the fake provider sent. A Flow client enrolled as a participant gets a schema-identical result with the same pins. With the connector stopped, the call ends `expired` at its start deadline instead of hanging.

### 5. Durable transition contract

**Build on** three things that already behave the right way: idempotent chain starts keyed by run ID ([chains.rs L207-266][chains-start]), compare-and-swap on `expected_revision` for objects ([objects.rs L220-229][obj-cas]), and assignment reservation ([provision.rs L21-76][prov-reserve]). None of them can commit a workflow step and its dispatch in one transaction, which is the requirement in slice 2 of the notes.

Add an issue ledger to Core. Core records and enforces it. Core never decides what comes next.

- `issues(id, owner, flow_definition_sha256, position, state)`.
- `transitions(issue, occurrence, job, stage, kind, expected_position, input, base, criteria, scope, assignment, state)`, keyed by occurrence.
- `transition_reports(occurrence, reporter, body, accepted, received_ms)`, append-only.
- One route, `PUT /issues/{issue}/transitions/{occurrence}`, plus a read route. In a single transaction it checks the caller's authority on the job, compares `expected_position` with the issue's position, inserts the occurrence, advances the position and reserves the assignment. An identical replay returns the original result. A different body for the same occurrence is a conflict. A stale position is a conflict with no dispatch.
- One native tool, `transition.report.v1`, registered as the completion tool for Flow roles. Core accepts a report only from the assignment dispatched for that occurrence, only if it echoes issue, stage, occurrence and input, and only once. Anything later is stored with `accepted=0` as history, which is the rule in the handoff document.

The request and report schemas are in the appendix. They cover item 62's "API schemas for role handoffs".

**Rework with a new candidate.** Re-running a chain reuses the job's saved commit ([chains.rs L167-181][chains-jobpin]), and a job is opened idempotently on type, receiver and candidate ([jobs.rs L102-113][jobs-idem]). So a rework occurrence whose input changed runs in a new Core job opened with `candidate` set to a succeeded `source.apply.v1` receipt on the same receiver, which is the check that already exists ([jobs.rs L114-128][jobs-candidate]). The original job row and its pinned commit are never updated. The occurrence records both the base and the new revision, and Core additionally requires the new commit to descend from the base. This is the "fresh authorized occurrence" the notes ask for, built almost entirely from existing behavior.

**Core, registered, Flow.** Core gains three tables, one write route, one read route and one native tool. Flow and direct clients both use the same route.

**Done when** a duplicate submission produces one assignment. A conflicting replay and a stale position are refused without dispatch. A coordinator killed between insert and dispatch leaves neither. Cancelling an occurrence cancels its assignment and leaves the position unchanged. A late or duplicate report appears in history and changes nothing. A rework with a new candidate gets a new pin while `GET /jobs/{original}` still shows the original commit.

### 6. Allowances, pause and continuation

**Build on** brief 4's usage capture, brief 5's ledger and brief 2's run profiles. Nothing limits usage today: there is no job-count check in `jobs.rs`, no assignment deadline, and the adapter's 300-second limit is an idle limit that excludes time spent in tool calls ([codex_adapter.py L32][adapter-deadline], [L103][adapter-extend]).

- **Concurrency.** Count issues that are not closed and refuse a seventh. Store the number as a registered limit, default six. Run a provisioning pool of the same size instead of the single thread from finding 2. [`claim`][prov-claim] already selects and marks one queued assignment inside a transaction, so several threads should be able to share it; confirm that each adapter process gets its own working directory.
- **Wall clock and tokens.** The run profile for `agent.provision.v1` carries `wall_ms` and `tokens` per role. `provision::execute` checks both as usage events and tool calls arrive. Time spent while the slot is yielded to a wait does not count.
- **Pause.** On reaching either limit Core asks the adapter to interrupt the turn, ends the assignment as `failed` with a typed detail (`allowance:tokens` or `allowance:time`), and marks the issue `paused` with the consumed totals. No new call state is introduced, so chains, drain and recovery keep working unchanged. Other issues are unaffected.
- **Continuation.** A transition of kind `continuation` from an authorized principal records who granted how much. Flow then dispatches a new occurrence. The agent holding the assignment cannot grant its own continuation.

The rework counter and the token allowance are separate ledgers. Neither resets silently.

One provider caveat: an interrupted Codex turn may end without a final usage notification ([openai/codex issue 33880][codex-issue]). Record the last cumulative total and flag it as not final.

**Core, registered, Flow.** Core enforces. Flow decides how a workflow reacts to a pause or a continuation.

**Done when** a fake provider that reports usage above its allowance is interrupted and its issue shows `paused` with a reason and totals. No further dispatch for that issue is accepted until an authorized continuation. A yielded wait leaves consumed time unchanged. A seventh issue is refused and admitted after one closes. Six fixture assignments are observed running at once.

### 7. Leased remote Cargo build worker

**Build on** the worker pool. Pools are keyed by receiver and tool. A claim takes a 30-second lease that each repeated claim renews ([workers.rs L218-229][wk-lease]). An expired lease returns the call to `remote-queued`, or to `cancelled` if cancellation was requested ([workers.rs L176-184][wk-recover]). A report needs a live lease and is idempotent for an identical body ([workers.rs L296-304][wk-report]). The start deadline already covers `remote-queued` calls ([lifetime.rs L15-19][life-expire]).

Three gaps stand between that and a Cargo build:

1. Eligibility joins on a tool revision ([workers.rs L211-213][wk-eligible]), so only revisioned tools can be claimed. Allow a pool for the native `coordination.check.v1` and `coordination.build.v1`, matched on the job's pinned commit.
2. The worker should fetch the pinned commit from the registered Git source, not from Core.
3. A build produces a binary and worker outcomes are JSON. The only raised body limit is 16 MiB on bridge transfer content ([main.rs L625-629][main-limit]); a debug build of the coordinator measured 69 MB in the sandbox. Add one streaming upload route that writes through the same digest-verified `archive` path, and have the outcome reference the digest.

The worker process runs brief 3's helper under the tool's run profile and renews its lease by repeating its claim while Cargo runs.

**Core, registered, Flow.** The worker is a registered, separately running process. Core gains one upload route and a wider eligibility query.

**Done when** killing the worker mid-compile returns the call to the queue within one lease and a second worker completes it under the same invocation ID. The requesting client disconnecting changes nothing. A call not started by its start deadline expires. Cancelling during compilation ends `cancelled` and the worker stops Cargo. A report after a lost lease is refused and changes no state.

### 8. Named append-only checks, pinned suites, lineage and rollback

**Build on** `tool_checks`, which holds exactly one immutable vector per tool ([capabilities.sql L1-3][cap-sql], [capabilities.rs L113-139][cap-register]).

- **Named checks.** Key the table on `(tool, name)` and add a nullable receiver scope and the registering principal. Existing rows become the check named `baseline`. Rows are never updated or deleted. [`check`][cap-check] runs every baseline check plus those scoped to the binding receiver, and its receipt lists each name with its result. Activation requires all of them.
- **Who may add.** The operator registers baseline checks. A grant manager, whose record already names a receiver and tool ([control.sql, `grant_managers`][ctl-managers]), may add checks scoped to that receiver only.
- **Independence.** A job with no owner currently counts as independent of any other ([capabilities.rs L167-176][cap-indep]). Require two distinct, non-null owners.
- **Pinned suite.** For coordinator candidates, run the test directory from the serving commit against the candidate's sources, so a candidate cannot weaken its own tests. A regression the candidate adds must fail on the serving release and pass on the candidate. The fixture already asserts that pattern ([self_maintenance.py L217-218][sm-old]).
- **Lineage.** No ancestry check exists anywhere in `src/`. At release publication require the candidate commit to descend from the serving commit.
- **Rollback.** Add `release.rollback.v1` as its own tool, with its own job action and its own signed approval document, mapped to the launcher's existing `rollback` action ([host_launcher.py L214-226][hl-rollback]). It must not be reachable through `release.activate.v1`.

**Core, registered, Flow.** Core checks and release. Individual checks are registered data.

**Done when** two named checks on one tool both run and both appear in the receipt. A receiver-scoped check registered by a manager applies to that receiver only and cannot be added outside its scope. An attempt to change or remove a check is refused. A candidate that edits an existing test still runs the serving version of it. A candidate that does not descend from the serving commit is refused at publication. A rollback needs its own approval and leaves a receipt distinct from an activation.

### 9. Flow client on a pinned per-issue definition

**Build on** brief 5's route and brief 2's registered roles. Flow is an external process that authenticates as a participant. It owns the workflow definition, the choice of next role, waits, failure routing, rework and closure, as the boundary document sets out. It holds no authority of its own.

Flow keeps its own SQLite file with `definitions(sha256, body)` and `issue_flows(issue, definition_sha256, body)`. The body is copied when the issue opens, which is the per-job copy the Q&A confirmed. The digest is also written to Core on every occurrence, so receipts identify the rules that were in force. Flow never writes Core tables and Core never reads Flow's.

A definition lists stages, the role for each stage, a routing table for outcomes, the rework allowance and the shared-build group. For the first run use the agreed sequence Scoper, Tester, Coder, Reviewer, Implementer, Deployer, Acceptor, with Mediator as a detour and clarification as a flag on the current position.

Run it on the **Ascin maintenance** job type first. The Workflo job type needs the Workflo SourceSet, the 15 to 30 minute shared build and the file and line threshold, none of which the Phase 3 gate requires.

**Core, registered, Flow.** Flow only. Any Core change discovered here is a defect in brief 5.

**Done when**, on the fixture provider: a code defect routes to the Coder and a deployment defect to the Deployer. Two issues share one build artifact, one is accepted and closed while the other is reworked. A duplicate failed report counts once. After two failed reworks only the affected issue pauses, and a user continuation grants two more with history intact. A shared-build wait and a blocked test environment consume no attempt. Flow killed at any point resumes from the issue read route with no duplicate dispatch. With Flow stopped, a direct client completes a stage through the same route. Editing the definition file does not affect a running issue; an explicit migration occurrence does.

### 10. Retention, drain and recovery evidence

**Build on** the digest-addressed artifact store and the managed cutover.

- **Archive.** Registered tool `artifact.archive.v1` copies an artifact to a registered destination, reads it back, compares the SHA-256 and records digest, destination and verification time. Registered tool `artifact.release-local.v1` refuses to delete unless the issue is both implemented and approved and every retained class has a verified record.
- **Drain with a waiting agent.** Drain succeeds only when no call is `running`, within an approved 1 to 300 seconds ([rollout_host.py L27-29][rh-drain-range], [L79-90][drain]). An agent in a held wait keeps its assignment running. An agent that yielded its slot does not, and recoverable sessions are requeued on restart ([store.rs L141][store-recover]). Test both and write down which one the pilot uses.
- **Failure record outside rollback.** The launcher's `rollback` action requires the same dataset and schema version ([host_launcher.py L214-226][hl-rollback]), so receipts in the database survive it. The exposure is recovery from an incompatible upgrade, whose strategy is named `restore-before-write-forward-after`; I did not trace that path, but the name indicates the earlier dataset comes back. Append each failure to the launcher's journal as well, which the design keeps outside the hub database, and assert it is readable after both paths.
- **Recovery of a published artifact.** Interrupt between archive and publication and show the artifact is either absent or intact, using the sync from brief 3.

**Core, registered, Flow.** Two registered tools and tests. One launcher journal entry.

**Done when** local cleanup is refused before a verified copy exists and allowed after. A corrupted destination copy fails verification. Both drain cases have a recorded, repeatable outcome. A failure remains visible after a rollback and after a restore-based recovery.

### 11. Gate run

**Build on** `tests/self_maintenance.py`, which already has a `--live` mode ([L288][sm-live]) that needs a signed-in Codex executable ([L84-86][sm-codex]) and a systemd user manager ([L99][sm-systemd]). It already runs three generations and asserts that each change starts from the serving commit ([L155-159][sm-loop]).

Three changes turn it into the Phase 3 gate. Give the Maintainer only a description of the failing behavior; the live prompt currently also names the file and the regression format ([L160-166][sm-prompt]). Route the cycle through Flow and the issue ledger. Before dispatch, record on the job the host identity, provider profile and approval key fingerprint, and record for every check whether it used a fixture, a live agent or the installed service.

Run the external portal test (`tests/portal.py`, `examples/portal.html`) against the same API, then repeat one cycle with the portal stopped.

**Done when** the deployment plan's gate is met: a live author to tester to takeover cycle, a second managed change starting from the new release, recorded human approval and out-of-band work, passing launcher and continuity regressions, and sandboxed candidate checks for every owner.

## Answers to the six plan-owner questions

"From source" means the code settles it or strongly constrains it. "Owner decision" means the code cannot settle it; a default is offered so work can start.

| Question | Recommended answer | Basis | Status |
|---|---|---|---|
| First demonstration | Yes to the suggested order, split in two: connector with tokens marked unavailable, then with real totals once the adapter forwards usage. Apply self-maintenance follows. | Findings 3 and 5; brief 4 | From source |
| Check ownership | Owner-pinned baseline that applies to every consumer, plus receiver-scoped additions. Operator registers the baseline. A grant manager adds only within its receiver and tool. Nothing is ever removed. | One vector per tool today ([capabilities.sql L1-3][cap-sql]); managers already carry receiver and tool | From source, confirm who holds baseline authority |
| Rework inputs and flow revisions | The issue owner, or a principal holding a grant for that receiver, records a new occurrence with base and new revision. It runs in a new Core job opened on the new candidate receipt; the original pin is untouched. The flow definition is pinned by digest and changes only through an explicit migration occurrence when no assignment is outstanding. | [jobs.rs L114-128][jobs-candidate]; brief 5 | Mechanism from source, authorizer is an owner decision |
| Execution allowances | Wall clock 60 minutes per assignment, not counting yielded waits. Tokens: measure first, then set. Extensions are granted by the issue owner or delegated manager through a continuation. | The longest single tool call is the 1,200-second Cargo limit ([cargo_worker.py L36][cargo-timeout]), so an assignment needs room for at least two | Owner decision |
| Artifact retention | Retain the four suggested classes plus failure records. Verify by digest at the destination before local cleanup. Destination and period are not derivable from the code. | Brief 10 | Owner decision |
| Installed acceptance | A disposable Linux x86-64 host with a systemd user manager, bubblewrap, OpenSSL and a signed-in Codex executable. Provider profile `sol-6.1-medium.v1`, the only seeded one. Approval by the holder of the Ed25519 key the coordinator verifies against. | [self_maintenance.py L84-99][sm-codex], [provisioning.sql L36][prov-seed], [revisions.rs L263-305][rev-authorize] | Requirements from source, host and key holder are owner decisions |

## Item 62: the nine missing parameters

| Parameter | Proposed value | Basis | Status |
|---|---|---|---|
| Per-operation timeouts | Keep the values already in the code and register them as run profiles: schema tools 15 s, execution-protocol tools 20 s, Cargo check and build 1,200 s, provider idle 300 s, worker lease 30 s, drain 1 to 300 s, wait lease up to 300 s. New: release validation and migration rehearsal 300 s, connector calls 30 s to start. | [python_worker.py L25][py-timeout], [worker.rs L85-88][worker-timeout], [cargo_worker.py L36][cargo-timeout], [codex_adapter.py L32][adapter-deadline], [workers.rs L218][wk-lease], [rollout_host.py L27-29][rh-drain-range], [waits.rs L46][waits-lease] | Existing values from source. The two new values are placeholders to measure. |
| Token and time budgets, continuation | 60 minutes wall clock per assignment. Token allowance set to twice the measured usage of the first fixture-free run per role, under a provisional hard ceiling until then. A continuation grants the same amount again. | No token data exists to derive a number from (finding 3) | Owner decision. The Q&A says not to invent this from the pause policy, so the proposal is a procedure. |
| Archive destination, period, artifact list | List: candidate manifest, executable, test evidence, recovery package, failure records. Destination and period open. | Review notes; brief 10 | Owner decision |
| API schemas for failure contracts and handoffs | Given in the appendix: transition request, transition report, run profile with failure section. | Handoff document's assignment and return contracts | Proposed, ready for review |
| Rework counter scope and reset | One counter per issue, across all stages. It counts accepted reports with outcome `failed` on occurrences of kind `rework`. It does not count blocked outcomes, waits, cancellations, infrastructure expiry, duplicates, late reports, restarts or a replacement artifact. It never resets. Allowed attempts are two plus two per recorded continuation. | Handoff document; Q&A items 44 to 46 | Proposed. Per issue rather than per stage needs confirmation. |
| How Workflo files and lines are counted | `git diff --numstat` from the job's pinned commit to the candidate, with rename detection. Files are changed paths. Lines are added plus deleted. A binary file counts as one file and always requires approval. Approval when files exceed 6 or lines exceed 100. Measured by a registered tool on the Scoper's estimate and again on the Coder's candidate. | Q&A item 25 fixes "more than" and "or"; the rest is the simplest reproducible rule | Proposed, confirm added plus deleted |
| Version and update procedure for the per-job flow copy | Immutable copy identified by SHA-256, taken when the issue opens and recorded in Core on every occurrence. Changed only by an explicit migration occurrence naming old digest, new digest, authorizer and position mapping, and only while no assignment is outstanding. | Q&A item 15; brief 9 | Proposed |
| Changed rework inputs keeping the original pin | New occurrence, new Core job opened on the new candidate receipt, ancestry check against the base, original job row untouched. | [jobs.rs L114-128][jobs-candidate]; brief 5 | Mechanism from source |
| Final phase numbering | Adopt the deployment plan's numbering: Phase 3 self-authoring and self-maintenance, Phase 4 provenance and scoped access, Phase 5 specialist workflows. Treat the review notes' five slices as 3a to 3e and mark the earlier five-phase outline in Q&A item 4 as superseded. | [DEPLOYMENT-PLAN.md L13-37][plan-p3] | Owner decision, low risk |

Item 63 is unchanged by this review: the repository selects no production host or target. The one concrete selection in the code is the seeded profile `sol-6.1-medium.v1` with model `gpt-6.1-sol` at medium effort ([provisioning.sql L36][prov-seed]), and Core fails an assignment whose provider session reports a different model or effort ([provision.rs L306-311][prov-mismatch]).

## Decisions only the plan owner can make

Each has a default. Replying "accept defaults" is enough to start all eleven briefs.

1. **Unit of the six-job limit.** Default: six open issues, with a provisioning pool of six. The alternative is six Core jobs, which a single maintenance cycle would nearly exhaust (finding 1).
2. **First live allowance.** Default: 60 minutes wall clock per assignment and a measured token allowance as described above. Who may grant a continuation: the issue owner.
3. **Rework counter scope.** Default: per issue across all stages.
4. **Who may accept a replacement candidate.** Default: the issue owner or a delegated manager for that receiver.
5. **Baseline check authority.** Default: the operator only.
6. **Archive destination and retention period.** No default is possible from the code. A second Git remote or a mounted path outside the working drive would both satisfy the verification step.
7. **Acceptance host, provider sign-in and approval key holder.** No default is possible. The key holder should be a person, with the private key kept off the acceptance host.
8. **Workflo in Phase 3.** Default: no. Prove the workflow on Ascin maintenance and bring in the Workflo job type with Phase 5.
9. **Phase numbering.** Default: the deployment plan's.

## Core footprint if all eleven briefs land

| Addition | Count | Brief |
|---|---|---|
| Registry kinds | 4 | 2 |
| Tables | 8: `run_profiles`, `tool_run_profiles`, `assignment_usage`, `issues`, `transitions`, `transition_reports`, one registered limit, one archive record | 2, 4, 5, 6, 10 |
| Routes | 3: transition write, issue read, worker artifact upload | 5, 7 |
| Native tools | 2: `transition.report.v1`, `release.rollback.v1` | 5, 8 |
| Removed special cases | 3 owner-dependent sandbox branches | 3 |

Everything else is registered data, a registered tool, a registered worker or the external Flow process. That keeps to the goal of a small coordination core that provisions security and usage, with capability added through registered tool sets.

## Appendix: proposed schemas

All four are proposals for review. Field names follow the handoff document where it names them.

**Transition request**, body of `PUT /issues/{issue}/transitions/{occurrence}`:

```json
{
  "job": "core job that runs this occurrence",
  "stage": "coder",
  "kind": "advance | rework | detour | continuation | flow-migration | close",
  "expected_position": 7,
  "input": {"kind": "git-commit | artifact | receipt", "ref": "…", "sha256": "…"},
  "base": {"kind": "git-commit", "ref": "…"},
  "criteria": ["Regression fails on the serving release and passes on the candidate"],
  "scope": {"grant": "grant ID, or null"},
  "flow_definition_sha256": "…",
  "dispatch": {"tool": "agent.provision.v1", "input": {"role": "coder.v1", "instructions": "…"}}
}
```

Response: `{"issue", "occurrence", "position", "assignment"}`. Conflict on stale position, on a different body for a known occurrence, on a paused issue, or at the concurrency limit. `base` is required when `kind` is `rework` and `input` differs from the previous occurrence. `dispatch` is null for `continuation`, `flow-migration` and `close`.

**Transition report**, input of `transition.report.v1`:

```json
{
  "issue": "…", "stage": "coder", "occurrence": "…",
  "input": {"kind": "git-commit", "ref": "…"},
  "outcome": "passed | failed | blocked",
  "defect": "code | deployment | null",
  "output": {"kind": "receipt", "ref": "invocation ID of the candidate"},
  "evidence": [{"kind": "receipt", "ref": "invocation ID"}],
  "details": {}
}
```

Input and output versions are separate fields, as the handoff document requires. `defect` is what lets Flow route to the Coder or the Deployer without Core knowing the rule.

**Run profile**, the `run-profile` registry kind:

```json
{
  "isolation": "bwrap-offline | host",
  "lane": "short | long",
  "limits": {"wall_ms": 1200000, "cpu_s": 1200, "memory_mb": 4096, "processes": 256, "output_bytes": 1048576, "tokens": null},
  "failure": {
    "on_disconnect": "pause | fail",
    "reconnect_ms": 30000,
    "retry": "safe | check-first | never",
    "rollback": "none | manual | tool ID that reverses the effect",
    "record": "receipt-and-journal"
  }
}
```

The `failure` section is the per-operation failure contract from Q&A item 49: rollback behavior, waiting, timeout, retry safety and logging. `tokens` applies only to `agent.provision.v1` profiles.

**Session usage result**, output of `session.usage.v1`:

```json
{
  "job": "…",
  "assignments": [{
    "id": "…", "role": "maintainer.v2", "state": "succeeded",
    "session": "…", "model": "…", "effort": "…",
    "accepted_ms": 0, "started_ms": 0, "ended_ms": 0, "tool_calls": 0,
    "tokens": null,
    "tokens_source": "unavailable: adapter does not record provider usage",
    "tokens_final": false
  }]
}
```

## Sources

Planning inputs: [DEPLOYMENT-PLAN.md][plan-p3], [phase-3-notes.md][notes], [Core coordination and Flow boundary][boundary], [Flow roles and handoffs][handoffs], [consolidated Q&A][qa]. External: [Codex app-server README][codex-readme], [openai/codex issue 33880][codex-issue].

[adapter-deadline]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/codex_adapter.py#L32
[adapter-drop]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/codex_adapter.py#L77-L78
[adapter-extend]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/codex_adapter.py#L103
[boundary]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/docs/phase-3-review/ascin-core-coordination-and-flow-boundary.md
[cap-check]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/capabilities.rs#L157-L200
[cap-exposure]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/capabilities.rs#L247-L251
[cap-indep]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/capabilities.rs#L167-L176
[cap-register]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/capabilities.rs#L113-L139
[cap-rewrite]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/capabilities.sql#L28-L30
[cap-sql]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/capabilities.sql#L1-L3
[cargo-timeout]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/cargo_worker.py#L36
[chains-allowed]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/chains.rs#L67-L76
[chains-jobpin]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/chains.rs#L167-L181
[chains-register]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/chains.rs#L96-L128
[chains-seed]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/chains.sql#L17-L30
[chains-start]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/chains.rs#L207-L266
[codex-issue]: https://github.com/openai/codex/issues/33880
[codex-readme]: https://github.com/openai/codex/blob/rust-v0.151.0/codex-rs/app-server/README.md
[conn-op]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/connectors.rs#L220-L256
[ctl-managers]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/control.sql#L1-L5
[drain]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/rollout_host.py#L79-L90
[handoffs]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/docs/phase-3-review/ascin-flow-roles-and-handoffs.md
[hl-actions]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/host_launcher.py#L117
[hl-commit]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/host_launcher.py#L321-L323
[hl-rollback]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/host_launcher.py#L214-L226
[impl-briefs]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/IMPLEMENTATION-BRIEFS.md
[jobs-candidate]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/jobs.rs#L114-L128
[jobs-idem]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/jobs.rs#L102-L113
[lb-exec]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/host/launcher_bootstrap.py#L187
[life-cancel]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/lifetime.rs#L60-L65
[adapter-hold]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/codex_adapter.py#L96-L101
[life-expire]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/lifetime.rs#L15-L19
[life-timing]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/lifetime.rs#L123-L133
[main-assign]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/main.rs#L226-L239
[main-conn]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/main.rs#L523-L530
[main-limit]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/main.rs#L625-L629
[main-prov]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/main.rs#L651-L662
[main-worker]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/main.rs#L675-L680
[mig-iso]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/migration.rs#L179-L182
[notes]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/docs/phase-3-review/phase-3-notes.md
[obj-cas]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/objects.rs#L220-L229
[plan-p3]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/DEPLOYMENT-PLAN.md#L13-L37
[prov-assign]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/provisioning.sql#L20-L26
[prov-claim]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/provision.rs#L116-L153
[prov-exec]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/provision.rs#L252-L396
[prov-mismatch]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/provision.rs#L306-L311
[prov-profiles]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/provisioning.sql#L1-L5
[prov-reserve]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/provision.rs#L21-L76
[prov-run]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/provision.rs#L398-L420
[prov-seed]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/provisioning.sql#L36
[py-limits]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/python_worker.py#L11-L14
[py-timeout]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/python_worker.py#L25
[qa]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/docs/phase-3-review/Ascin_Questions_and_Answers_2026-11-30.txt
[recover]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/host/ascin-recover#L5-L10
[recv-claim]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/receiver.rs#L157
[reg-kinds]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/registry_tool.rs#L69-L138
[reg-queue]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/registry.sql#L2
[rel-iso]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/release.rs#L236-L275
[rel-python]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/release.rs#L270
[repo]: https://github.com/ashleybeyondrelations/ascin/tree/751b1d615a91faec4a60ee9e01c8b118be3878e4
[rev-authorize]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/revisions.rs#L263-L305
[rh-drain-range]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/rollout_host.py#L27-L29
[rh-python]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/rollout_host.py#L60
[sm-codex]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/tests/self_maintenance.py#L84-L86
[sm-live]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/tests/self_maintenance.py#L288
[sm-loop]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/tests/self_maintenance.py#L155-L159
[sm-old]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/tests/self_maintenance.py#L217-L218
[sm-prompt]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/tests/self_maintenance.py#L160-L166
[sm-systemd]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/tests/self_maintenance.py#L99
[snap-cat]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/migration_snapshot.py#L15
[snap-verify]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/migration_snapshot.py#L276
[store-recover]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/store.rs#L141-L142
[waits-lease]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/waits.rs#L46
[wk-eligible]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/workers.rs#L211-L213
[wk-lease]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/workers.rs#L218-L229
[wk-recover]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/workers.rs#L176-L184
[wk-report]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/workers.rs#L296-L304
[worker-archive]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/worker.rs#L12-L27
[worker-exec]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/worker.rs#L237-L299
[worker-iso]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/worker.rs#L136-L143
[worker-none]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/worker.rs#L92-L94
[worker-timeout]: https://github.com/ashleybeyondrelations/ascin/blob/751b1d615a91faec4a60ee9e01c8b118be3878e4/src/worker.rs#L85-L88
