# ascin

ascin is a prototype for a central monitoring and command bridge and a harness for collaborative tool use and development across agent threads. Its central hub will let participants define capabilities, connect execution chains, and exchange code and data across otherwise disconnected spaces. Simplicity, efficiency, speed, and scalability guide the design.

## The tools themselves are used to build and define ascin

The development tools used from outside the hub should also be registered with it. A managed agent with the appropriate access should be able to inspect ascin’s definitions and source, propose a change to either, test it, and submit it for review. Once approved, the change should reach other participants through the same publication and registration operations available to an outside developer.

A small starting set of tools can bring the hub online. From there, each registered tool can become an input to the development of another tool or of the hub itself.

One test of this principle is to ask a managed agent to add a tool that ascin lacks. The test succeeds when a second managed agent discovers and uses the reviewed version through an ordinary execution chain. If someone has to carry the patch between spaces or wire up the registry entry by hand, that step identifies a development capability the hub still needs.

The current target is Linux x86-64. The next Phase 3 milestone is an explicit production batch. The installed maintenance route supplies individual disposable Test Acceptor receipts. The planned extension gives those accepted jobs to Batcher, then uses a second Flow to deliver a named batch revision. Prove that path with two jobs accepted sequentially before running multiple live authoring threads. [Architecture and role handoffs](DESIGN.md#maintenance-and-batch-delivery) · [Batch rollout briefs](docs/BATCH-ROLLOUT-BRIEFS.md)

## Coordination and its clients

Coordination owns the registry, grant decisions, job history, invocation pins and dispatch. Direct clients use its authenticated HTTP API. The optional [operator page](examples/portal.html) is a static client for object registration and grant decisions. To use it, serve the file at `/portal` on a web server that proxies API paths on the same origin to the loopback hub. Use HTTPS for remote access. The page needs a participant token and has no separate database, build step or server process. The hub starts and serves API requests independently.

The design places issue workflow policy in Ascin Flow State (Flow), a separately runnable client. Core serves shared tools, APIs and manual chains on its own. Flow uses the public API to assign agent steps, track rework and determine per-issue acceptance. Registered workers perform the work, and Launcher owns installed service selection and recovery. [Core and Flow ownership](DESIGN.md#core-coordination-and-ascin-flow)

### Running Flow

[Flow](flow/ascin_flow.py) is a Python 3 executable with its own SQLite database. The [maintenance definition](flow/maintenance.json) and specialist routing live with that executable. Core handles authenticated occurrence admission, grants, source pins and receipts. Core keeps serving direct clients when Flow stops.

On a disposable Linux hub, run the [enrollment utility](flow/enroll.py) with an operator credential, the Core URL and an operator-controlled credential directory. Supply only the router and receiver tokens to the service. A deployment job can use a separate delivery token scoped to the enrolled target. The fallback security administrator manages the Flow start and status grants. Enroll any additional grant-management authority explicitly.

```sh
python3 flow/enroll.py "$CORE_URL" "$CREDENTIAL_DIR"
python3 flow/ascin_flow.py "$CORE_URL" flow "$FLOW_STATE" flow/maintenance.json
```

Enrollment reads `ASCIN_TOKEN`. Flow reads `ASCIN_FLOW_TOKEN`, `ASCIN_RECEIVER_TOKEN` and optionally `ASCIN_FLOW_DELIVERY_TOKEN`. Use a protected local state directory. The feature caller needs a job on the Flow receiver and a grant for `flow.start.v1`. Invoke it with a `request` string. Use the returned issue ID with `flow.status.v1` from the same job. An owner answers a clarification or approves further rework with a JSON string at `PUT /occurrences/{id}/continue`. The independent approver grants publication for the exact passing check and deployment for the exact publication. A target implements `maintenance.deploy.v1` and `maintenance.observe.v1` and returns the serving commit on observation.

Routine monitoring uses authenticated `GET /flow-status/{issue}`. Its `flow.status.compact.v1` summary contains at most 16 recent step receipt references, 16 owner-decision digests, four batch placements and 512 detail characters, within 16 KiB. Flow publishes one replaceable current row per case through its authenticated receiver; unchanged publications and read polls create no history. Settled cases stop being observed. The response's `observation_revision` identifies its exact contents. When durable evidence is needed, invoke `flow.status.compact.v1` with `issue` and that `revision`, reusing the invocation ID for unchanged observations. A changed revision fails explicitly so the caller can reread. Case access follows the owning job; receiver credentials cannot publish another receiver's jobs.

Deploy schema 48, the Flow publisher and compact tool enrollment before switching monitors. A missing provider is an explicit wait. Scenario and runtime monitors reuse one small receipt per observed transition and request the unchanged `flow.status.v1` full contract only when they need history beyond the compact window. Retired full observations return an explicit `retired` marker. Exact original receiver retries remain digest-acknowledged; changed outcomes conflict. A receiver replaying its retired reply sends the matching `retired_outcome_sha256` with the exact saved retirement marker. Deleted invocation identities return HTTP 410 to their authorized caller and cannot be admitted again.

#### Following the latest role brief

A Flow stage can set `"brief_revision": "latest"` alongside its enrolled `role` and `worker`. At case open, Flow reads `GET /resolve/role-briefs` once as its dispatcher and pins the highest compatible numbered revision for each opted-in worker. The native maintenance route definition opts in Scoper, Tester, Coder and Reviewer. Omit the field to use the enrolled role's exact instructions, or specify a compatible revision such as `coder.flow.v2` to pin it explicitly.

To publish new instructions, register a `scoped-role` in the same family with a higher `.vN` suffix through `registry.register.v1`. Change its purpose or handoff text and preserve its worker contract, including the profile, receiver, JobType, SourceSet, completion action and set of tools. New cases pick it up without restarting Flow. Provisioning records the concrete brief revision and instructions on each assignment. Rework and resume use the case's original pin, subject to the worker's current dispatch grant. Read `role_briefs` in `flow.status.v1` to see the selections for a case. [Initial maintenance briefs](examples/maintenance-role-briefs.json)

#### Originating-thread scope notices

For disposable acceptance, pass `--disposable-callback /path/to/callback.json` to the Flow enrollment installer. The protected configuration names the disposable `host` directory, exact `hub` ID, and a fixture owner `answer`. Optionally set `verification` to an installed Flow fixture with a `brief` and ordered `expected` pairs of stage and outcome. The installer creates the scoped fixture owner and job, starts a SQLite-backed callback inbox, and registers its actions. Keep the Flow database under the host's `flow` directory so Flow and the disposable batch receiver pick up the installed bindings on startup.

The signed fixture destination is the inbox. A callback is acknowledged only after it commits, and replay of the same notice ID reuses the stored record. Batch recipes use Core to read the exact delivery and case receipts. To share evidence with a desktop agent, use the existing case evidence or hand off exact receipts to a compatible registered participant with `PUT /handoffs/{receipt}/{participant}`. The recipient gets receipt read access through Core. Keep inbox database files and credentials on the disposable host.

To verify delivery to the Codex desktop, use the Codex app-server control socket shared with the app client. Install [the relay’s Python dependency](flow/desktop-relay-requirements.txt) in its environment. Run the relay on that app host under the authenticated ChatGPT account. Pin the account email, its Core participant ID, and the exact Codex thread ID in the relay configuration. Keep the socket access, signing key, Core receiver token, and relay state on the app host. Generate an EC P-256 signing key with `openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256` and export the public key with `openssl pkey -pubout`.

- Pass the SHA-256 of the receiver token to `flow/enroll.py --thread-relay-token-sha256`. Start the relay with `ASCIN_THREAD_RELAY_TOKEN` and a persistent SQLite path. Select receiver revision 1 after the relay reports health with the Core operator's `PUT /connectors/flow-thread-relay/1/select` and an empty JSON object.
- Start Flow with `--thread-public-key PUBLIC_KEY` and `ASCIN_FLOW_THREAD_DELIVERY_TOKEN` from the enrolled `flow-thread-delivery` key file.
- In the originating app thread, choose to opt in and use the relay's `start` command for that thread. It checks the signed-in Codex account and reads the selected thread through the app-server. It uses `ASCIN_THREAD_OWNER_TOKEN` to submit `flow.start.v1` with the signed binding. The owner still needs the ordinary Core job and start grant.

Use these arguments for both relay commands. Set the two Core bearer tokens in their respective command environments.

```sh
python3 flow/thread_relay.py --socket "$CODEX_SOCKET" --site "$APP_SITE" \
  --account "$APP_ACCOUNT" --owner "$CORE_OWNER" --allowed-thread "$THREAD_ID" \
  --public-key "$PUBLIC_KEY" "$CORE_URL" serve --state "$RELAY_STATE"

python3 flow/thread_relay.py --socket "$CODEX_SOCKET" --site "$APP_SITE" \
  --account "$APP_ACCOUNT" --owner "$CORE_OWNER" --allowed-thread "$THREAD_ID" \
  --public-key "$PUBLIC_KEY" "$CORE_URL" start --thread "$THREAD_ID" \
  --job "$OWNER_JOB" --issue "$START_INVOCATION" --private-key "$PRIVATE_KEY" < request.txt
```

The follow-up enters the enrolled thread as a Codex turn input. The relay confirms the exact recorded text in that thread and returns its app item ID to Core. Replaying a confirmed notice returns the recorded ID. A reserved notice without a confirmed app item requires review. The notice contains the authenticated Core continuation URL. Submit an answer as a JSON string with the owner's Core credential.

The same receiver uses `codex queue --resume` for Provisioner wakes. Enroll the operation with `flow/enroll.py --provisioner-wake` alongside the relay token digest. Start the relay with `serve --state STATE --provisioner-thread THREAD --provisioner-project PROJECT`. A wake-only relay takes `--site`, `--account` and the Core URL and can use the local Codex queue without `--socket`. Provide `--socket` to target an enrolled shared app-server explicitly. The wake has its own scoped job and dispatcher. Enable it with `ASCIN_CODEX_WAKE_RELEASE=1` and `ASCIN_CODEX_PROJECT_ID=PROJECT` on the hub. After a new lane is opened in the desktop and its first assignment settles, Provisioning queues a one-time reset for that lane. The case retains its lane and Provisioning retries the same thread ID if the desktop still holds its writer. At case cancellation, disposable acceptance or final batch settlement, Provisioning queues one connector invocation for the remaining settled lanes. A role that settles later can queue its remaining lane. The receipt records the queued message ID and flags an unconfirmed resume. The provider’s writer check remains part of lane reuse.

For an installed rehearsal, set `ASCIN_TEST_ORIGIN_THREAD`, `ASCIN_TEST_APP_ACCOUNT`, and `ASCIN_TEST_APP_SOCKET` to an opted-in disposable Codex thread, its signed-in ChatGPT account, and its daemon socket. Run the Linux Flow rehearsal below on the app host. It emits the app item reference, Core continuation readback, and resumed Flow status. Open that thread in the app and capture the visible follow-up with those receipts.

The Linux rehearsal provisions a disposable repository, approval identities, deployment target and scripted provider. It covers independent regression authoring, two rejected patches, owner-authorized continuation, Flow restart, publication, deployment and readback.

```sh
cargo test --locked --offline enrolled_linux_host_flow_rehearses_a_feature
```

### Provisioning runtime settings

Core reads `runtime-settings.json` from the private state directory for a direct launch, or from the Launcher host root (`ASCIN_HOST_ROOT`) for a managed service. Keeping the installed file at the host root carries the operator settings across dataset selection. If the file is absent, Core creates it with these defaults.

```json
{
  "worker_count": 6,
  "assignment_seconds": 600,
  "issue_seconds": 86400,
  "issue_tokens": 8000000,
  "office_tokens_per_utc_day": 120000000,
  "source_test_file_bytes": 16777216,
  "shared_test_tool_opportunities": false,
  "mediator_decision_logging": false,
  "storage": {
    "cleanup_enabled": true,
    "free_space_reserve_bytes": 2147483648,
    "admission_bytes": 536870912,
    "reclaim_max_bytes": 1073741824,
    "reclaim_max_files": 128,
    "diagnostic_seconds": 0,
    "diagnostic_bytes": 0,
    "rollback_seconds": 86400,
    "rollback_count": 1
  }
}
```

The five provisioning entries are required integers. Set `worker_count` from 1 through 64, `assignment_seconds` from 1 through `issue_seconds`, and `issue_tokens` from 1 through `office_tokens_per_utc_day`. Existing five-entry files remain valid; omitted storage entries use the defaults above. Startup fails before dispatch if the file is unreadable, malformed or invalid. Edit the file as the service operator and restart Core to apply changes. Call `GET /runtime-settings` with the Core operator bearer credential to see the effective settings and restart boundary.

`shared_test_tool_opportunities` is an optional boolean, false when omitted. When true, active Reviewer and Deployer assignments (including their batch review/test deployment and production deployment variants) receive the optional provider-broker action `case.shared-test-tool-opportunity.v1`. For reused threads created before this action was available, the broker also accepts the attached `case.record.update.v1` action with the previously invalid section `diagnostic/shared-test-tool-opportunity`, `expected_revision: 0` and the same note object in `content`; it does not write a case record. Submit only a short generic difficulty, reusable helper, proposed benefit, observer impression of Coder return, and a check/deployment receipt already produced or inspected in the assignment. Each text field is limited to 256 UTF-8 bytes on one line. Never include raw outputs, transcripts, credentials or case-specific implementations. An avoided return is an observer impression, not evidence. The action is not a case receipt and never changes the case decision or requests development work. Omission or rejection requires no follow-up.

Accepted notes commit to the private project outbox `.ascin/shared-test-tool-opportunities.sqlite`. A separate service thread delivers complete versioned JSON lines to `.ascin/logs/shared-test-tool-opportunities.jsonl` in the canonical workspace, outside disposable state and scratch. Identical notes in the same assignment deduplicate, including across provider retries; notes in separate cases are distinct. Pending notes retry every five seconds in groups of up to 32 and emit a generic pending-delivery diagnostic on failure. A successful submission acknowledges durable storage, not completed delivery. Restart and disable do not discard existing notes or pending delivery. The outbox and log are operator-owned history; do not remove them with dataset or scratch cleanup.

Set `mediator_decision_logging` to `true` and restart Core to record new Mediator activity. An absent switch is false; disabling it stops new observations but does not delete existing history. No worker prompt or additional report is required. Core writes the operator-private `logs/mediator-decisions.jsonl` and derives `logs/mediator-decisions.md` from it. For managed services these are under the Launcher host root, outside the selected dataset; a direct launch with `.ascin/state` uses `.ascin/logs`, and other direct state directories use their own `logs` subdirectory. The log distinguishes a report or requested route from its applied, rejected or owner-pending disposition. Receipt IDs link to retained records; activity before enablement is not backfilled. A pending export is retried independently of dispatch and logged on the service's stderr if unavailable.

`source_test_file_bytes` is the operator-owned per-file hard ceiling for `case.check.v1` fixtures: 1 through 16777216 bytes (16 MiB), defaulting to 16 MiB for older files. It must not exceed `storage.admission_bytes`. The ceiling leaves headroom in the unchanged 32 MiB scratch tmpfs; several files may still exhaust that aggregate bound. The worker snapshots this setting at service startup and each successful check binds the applied value in its `resources` execution evidence. Diagnostic output is independently drained and truncated to 8192 bytes; memory (512 MiB), CPU (20 seconds), wall time (30 seconds), source isolation and scratch bounds remain enforced. File or scratch exhaustion is an execution-environment prerequisite failure, never a product failing-baseline receipt. The operator can correct settings, restart Core, and rerun the exact saved regression and patch; a test cannot raise its own hard ceiling.

Costly admission reserves the configured work estimate and free-space reserve, including other running work. A shortage first attempts bounded orphan reclamation, then returns an actionable storage hold. Internally queued work held for storage retries every 30 seconds and after restart. Immutable digest-addressed files can share verified read-only bytes on the same filesystem and within the same trust domain; compiler outputs, writable state and untrusted sources are copied. `storage-cleanup.json` keeps only the latest admission-time cleanup counts. Lifecycle maintenance releases exact owned resources and advances large build directories in bounded chunks; a single file larger than `reclaim_max_bytes` remains held until the operator raises that limit.

Diagnostics remain only while both their age and aggregate byte caps permit them; zero defaults discard settled diagnostics after their lifecycle barrier. Cleanup protects live consumers, the installed and pending release, and at most one rollback release within `rollback_seconds`. Legacy host journals use their modification time when no confirmation timestamp exists. `storage-consumers.json` can declare additional version-1 holds as `{"version":1,"consumers":[{"consumer":"batch:example","reason":"combined test input","release_event":"batch delivered","paths":[],"artifact_sha256s":[]}]}`. A hold must name its consumer, reason and release event; paths must be absolute and canonical.

A worker handles one provisioning attempt at a time. Independent cases can overlap up to `worker_count` while Core runs at most one active attempt per logical issue and preserves its durable claims. Headless mode for eligible new Flow assignments uses the existing `ASCIN_CODEX_HEADLESS_WORKERS=1` setting. Disposable reservations and logical-issue admission keep their own limits.

### Owner responsibility for an unavailable batch test

An authenticated member owner can inspect `GET /production-batches/{batch}/test-scope/{issue}/{criterion}` when the frozen batch is held for that criterion's missing utility capability. The response binds the exact owner, source, member, batch revision and diagnostic into `proposal_sha256`. Submit `PUT /production-batches/{batch}/test-scope/{decision-id}` with `issue`, `criterion`, that digest, `accept_responsibility: true`, a nonempty `reason`, and optional `remember` (default false). The operator and worker credentials cannot approve on the owner's behalf. Repeating the same decision ID and inputs returns the original decision.

The original frozen members stay unchanged. Core supplies an effective assertion list and `owner_assumed` entries, each marked `owner-assumed-unproven` with its authenticated receipt. It preserves the composed source, reconciles the retired utility hold and returns the same batch to independent test planning. Remaining assertions, review, source and target guards still apply. Changed candidate bindings cannot silently reuse a case-only exception. This initial route applies before staging, while the batch is quiescent at utility/test planning; an unresolved tool effect must settle first.

With explicit `remember: true`, Core retains a versioned project policy in the existing durable case-record store and materializes its owner-scoped SourceSet resource at `project-sources/{source-set}/{owner-digest}/owner-test-exceptions.json` under the managed host root (or standalone state root). The database decision is authoritative; file edits grant nothing. Fresh individual/batch Mediators find current policy through `case.record.read.v1` section `reviewed/owner-test-exceptions`, and a utility Mediator can read `reviewed/owner-test-scope` for the parent's exact current proposal. Omit `revision` on these current-policy views. Core applies matching authenticated remembered policy to later batches without another owner question, with a new candidate-bound application receipt. Case-only approval never adds a policy-file entry. Startup regenerates materialized files from retained records. The originating owner can revoke future reuse with `PUT /owner-test-policies/{original-issue}/{policy-decision-id}/revoke`, giving a unique `request` and nonempty `reason`; historical applications remain inspectable.

### Assignment allowances

The configured assignment allowance limits a provider attempt. Core tracks assignment wall time and observed provider tokens by logical issue and counts observed provider tokens on this hub per UTC day. Token reporting arrives asynchronously. Concurrent providers may report after crossing the threshold. The hub sees the usage that adapters report. Fleet-wide or strict pre-spend quotas require a provider-side or shared enforcement point.

An allowance pause keeps the assignment ID, provider thread and tool receipts. The issue owner, or the operator where authorized, can continue with `PUT /assignments/{id}/continue/{request-id}`. Retrying the same request ID under the same identity replays the approval. When the logical issue has exhausted a limit, Core grants another assignment time window for time exhaustion or adds the configured issue token allowance for token exhaustion. Existing extension amounts continue to apply to the same logical issue. The office limit reopens on the next UTC day. Flow waits on the same assignment and records no failed review for the pause.



The [monitor connector](examples/monitor_connector.py) runs HTTPS requests and keeps its credentials at the receiver. The [worker](examples/python_worker.py) executes a pinned Python revision. The [bridge](examples/bridge.py) transports approved messages and artifacts between hubs. Each can be deployed separately.

An external portal can implement a complete object edit with four API calls under the user's bearer token.

| Request | Purpose |
|---|---|
| `GET /kinds` | Discover the visible schemas, required fields and current defaults. |
| `GET /objects?kind=Monitor` | List up to 100 visible registrations. Pass the last ID as `after` for the next page. |
| `GET /objects/{id}` | Read the registered fields and current revision. |
| `PUT /objects/{id}` | Supply `kind`, `fields` and `expected_revision`. Use zero to create. A successful edit returns the new revision. A stale edit returns HTTP 409. |

For an externally operated service, enroll its HTTPS binding and use `PUT /connectors/{receiver}/operations/{tool-id}` to register a description and input/output schemas under an operator credential. A participant needs a matching grant to invoke the new action. The receiver implements the action. The example connector supports adding a read endpoint through its local credential entry's `reads` map. An authorized client can inspect the selected location, site identity and recent connectivity at `GET /resolve/receivers/{receiver}`.

A manager can review a request through `GET /grant-requests/{id}` and submit a decision through `PUT /grant-requests/{id}/decision`. Coordination records the manager's identity and checks their authority over the requested scope in the same transaction as the decision.

## Local project layout

Keep source, examples and documentation in this checkout. Use the Git-ignored `.ascin/state/` for the coordinator database, job logs and digest-addressed executables, and `.ascin/scratch/` for disposable experiments and verification runs. Cargo's ordinary checkout builds go under `target/`. Keep any toolchain installed specifically for this checkout under `.ascin/toolchain/`. On this Linux checkout, source `.ascin/toolchain/env` from the project root to use the local Rust and C compilers.

## Check and build in one maintenance job

New maintenance jobs bind `ascin.build-sources.v2` to the enrolled ascin Git repository and its local `refs/heads/main`. Opening the job resolves that branch to an exact commit for the `coordination-source` role and retains it under `refs/ascin/pins/<commit>`. The job and both tool receipts expose the `source_commits` map. Retrying a job open preserves the original commit across branch changes and coordinator restarts. The job type and tool IDs remain the same.

The worker fetches the retained commit into a fresh detached checkout for each check or build. It uses a Cargo target directory scoped to the commit and records the resulting executable digest. Uncommitted edits and ignored project state stay outside that checkout. The build trusts Git, the enrolled local repository, Cargo and the installed toolchain. The pin covers tracked source; toolchain versions, external build inputs and submodule checkouts are outside this first proof. Back up the repository and its retained refs along with the SQLite job records. Existing v1 jobs keep their live source bindings and have an empty commit map.

The [registry bootstrap](src/maintenance.sql) and [tool definitions](tools.json) seed SQLite. The external example client discovers the definitions and runs both tools under one job. Each receipt includes that job and its pinned bindings. Managed processes can use the same HTTP interface.

From this checkout, with a committed local main branch, Git, Rust, Cargo, Python 3 and a native C toolchain installed, run the following in a shell. Reuse the project-local state directory between runs. This local prototype trusts the source checkout, its Cargo build scripts and the host user running the coordinator.

```sh
export ASCIN_TOKEN="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
export ASCIN_PORT=8765
umask 077
state_dir="$PWD/.ascin/state"
mkdir -p "$state_dir" .ascin/scratch
cargo build --locked
./target/debug/ascin "$PWD" "$state_dir" &
hub_pid=$!
# Once the coordinator prints its listening address:
python3 examples/build.py http://127.0.0.1:8765
```

Requests use the bearer token. `GET /registry` returns the source sets, job types, and receiver bindings. `GET /tools` lists the recipes. Open or recover a job with `PUT /jobs/{job-id}` and `{"receiver":"ascin.coordination","job_type":"ascin.maintenance.v1"}`. Inspect its pins with `GET /jobs/{job-id}`. Submit each call with `PUT /invocations/{call-id}` and `{"job":"<job-id>","tool":"coordination.build.v1"}`, then poll `GET /invocations/{call-id}`. A retry with the same job and tool returns the original receipt. Reusing the call ID with another job or tool returns a conflict. A caller cannot override the checkout or source set through either request.

On first startup with a stage-one database, coordination migrates it transactionally. Already completed calls retain their original receipts with a null job. Previously queued calls acquire a dedicated migration job so they can finish against the original checkout. New calls require an explicit maintenance job.

Find the executable at `$state_dir/artifacts/<artifact_sha256>` and the tool output at `$state_dir/logs/call-<id>.log`. Stop the demonstration hub with `kill "$hub_pid"`. Starting a coordinator again with the same source and state directories retains the definitions and call history, resumes queued calls, and marks unfinished running calls interrupted for inspection. Cargo children can outlive a killed hub; inspect an interrupted build before submitting a fresh ID. The registration seed is compiled into the hub in this first slice. Keep changes to tool definitions under new version IDs.

The registered check tool exercises the Git pin regression as part of `cargo test --locked`. To run it independently, run `python3 tests/git_pin.py` from the root after `cargo build --locked` to exercise Git pinning through HTTP on a disposable repository in `.ascin/scratch/`.

## Propose and test a source change

Discover the installed contracts with `GET /tools`. Open an author job on `ascin.coordination` with `ascin.maintenance.v2`. Its `ascin.build-sources.v3` binding adds permission to propose a change. Existing v1 jobs keep their build and check permissions. The bootstrap example uses its operator token. Enrolled clients authenticate with individual participant tokens and can hand off specific receipts.

Submit the following through the usual `PUT /invocations/{id}` route, then poll the receipt. Supply `job`, `tool` and the corresponding `input` object:

| Tool | Input | Successful result |
|---|---|---|
| `source.read.v1` | `{}` or `{"path":"src/worker.rs"}` | The pinned commit and tracked paths or exact UTF-8 file content. |
| `source.apply.v1` | `{"base":"<job commit>","patch":"<unified diff>"}` | The base, candidate commit and actual diff. The invocation ID is the candidate reference. |

A tester opens a separate job using `{"receiver":"ascin.coordination","job_type":"ascin.maintenance.v1","candidate":"<successful Apply change invocation ID>"}`. Coordination checks the receiver and source repository and pins that job to the retained candidate. Use the registered check and build operations and inspect the candidate commit on their receipts. The author continues to see its original pin. Approval and promotion remain separate actions.

The bootstrap source tools use the registered `json-stdio.v1` protocol and the installed coordinator's `source-tool` entry points. Patch application operates on a fresh detached checkout's Git index. The retained commit is a child of the author’s pin. The local repository keeps it under `refs/ascin/pins/`. The prototype accepts UTF-8 source and patches up to 512 KiB. A rejected patch leaves a failed receipt for the caller to inspect.

## Provision a Maintainer

Inspect `agent_roles` and `agent_profiles` in `GET /registry`. SQLite holds the Maintainer’s purpose, handoff, permitted tools, required JobType and SourceSet, and default inference profile. The bootstrap profile `sol-6.1-medium.v1` selects `gpt-6.1-sol` with `medium` reasoning effort.

Open a job with `ascin.maintenance.v3` on `ascin.coordination`. Send an assignment to `PUT /invocations/{assignment-id}` with a unique ID and the following body.

```json
{
  "job": "<opened job ID>",
  "tool": "agent.provision.v1",
  "input": {
    "role": "maintainer.v1",
    "instructions": "Read README.md and propose the requested documentation change."
  }
}
```

Inspect `GET /assignments/{assignment-id}` for the pinned settings, provider session ID, reported model and effort, child invocation IDs and candidate receipt. Repeating the same request returns the existing invocation. Give the candidate receipt to a separate test job. Provisioning records the worker claim, session, turn and child receipts. Inspect those records before manually recovering an interrupted assignment.

Agent Provisioning uses the host’s authenticated Codex app-server and Python 3. Set `ASCIN_CODEX_BIN` on the host to select a compatible executable. Provider credentials stay with the runtime. The adapter uses its assignment pipe to request registered source tools. The hub supplies the job and admits each request through its ordinary tool and source checks. A separate worker runs source calls while the inference session waits.

On the Ascin host, set `ASCIN_CODEX_PROJECT_ID` to the existing provider project and `ASCIN_CODEX_PROJECT_ROOT` to its absolute desktop project directory. Provisioning uses that directory for the chat and the job’s own scratch for registered tools. On a desktop Linux host, `ASCIN_CODEX_OPEN_PROJECT_THREADS=1` opens each new named thread through the registered `codex://` handler. The desktop tracks sidebar grouping separately. Each role starts its new sequence at 1, for example `Coder_1` and `Coder_2`. Existing assignments keep their names.

Set `ASCIN_CODEX_REUSE_PROJECT_THREADS=1` when the owner authorizes eligible cases in the project to share conversation history. Provisioning reuses a settled role thread from the current naming sequence after a passing disposable acceptance receipt. Matching binds the same case owner, worker, role settings, project and source pins. A new assignment has its own authority, scratch and receipts.

Set `ASCIN_CODEX_HEADLESS_WORKERS=1` to pilot durable headless sessions for new Flow assignments. Provisioning skips desktop project placement, naming and opening. It reuses a settled session within the same case and role when the authorized tools, source pins and role settings match. Continue an allowance pause on the saved assignment so its session and consumption carry forward. Flow status shows the case outcome and receipts. The assignment record includes the provider session and last confirmed turn. A headless session still has a stored transcript. Use an independently authenticated service account with its own provider store if the pilot must exclude worker transcripts from personal Codex history.

Provisioning retries a busy writer every 15 seconds within a persisted 45-second window. When a reused thread stays busy before an assignment has attached a session, started a turn or issued any calls, Provisioning opens a fresh thread for the same assignment. The occupied thread retains its writer. It can request one idle-lane reset through the enrolled desktop relay. After a restart or transport disconnect, Provisioning reconciles the original turn and child receipts before considering a replacement. One replacement can continue the same assignment after a confirmed mechanical stop and settled, replay-safe effects. A provider policy stop or unknown outcome goes to a report-only Mediator disposition on routes with halt mediation. A policy disposition or allowance request cannot replay the stopped work.

For a direct wake check, set `ASCIN_CODEX_PROVISIONER_THREAD` to the enrolled thread ID and run `flow/provisioner_wake.py --account ACCOUNT` on the same local user account. Supply an enrolled `--socket` to target that app-server explicitly. Pass a JSON request on stdin with `request_id` and `threads` containing the exact settled lane IDs. The receipt confirms queue acceptance. Check lane release separately.

To collect a dependency after a disconnect, submit the invocation with a top-level `wait` containing `session_sha256` (SHA-256 of a private session key), `lease_ms`, and optionally `fallback` with a tool and input. For a managed assignment, submit `child_wait` alongside `input` with the child tool ID, wait policy under `policy`, and optional `yield_slot`. The wait ID is the child invocation ID. The authenticated holder can send `{"key":"<session key>"}` to `PUT /jobs/{job}/waits/{id}/resume` to renew a live wait or collect its result. Yield releases the wait to its fallback. On the wait’s `/cancel` endpoint, add `withCall` with the direct dependency ID to request cancellation of both. The response reports each decision. A closed or expired wait with no fallback leaves the receipt available for manual collection. Coordination records which path won. Provider session restoration belongs to the inference adapter. [Session acceptance](tests/session_waits.py)

The registered check runs the provisioning regression with an offline provider. To exercise the signed-in runtime against a disposable one-file repository on Linux, run `python3 -B tests/provisioning.py target/debug/ascin --live` after building the hub.

## Publish and validate a Linux release candidate

Open a job with receiver `ascin.coordination` and JobType `ascin.release.v1`. For an off-branch candidate, pass its successful source proposal receipt when opening the job. Then submit `release.publish.v1` with `check` and `build` set to successful receipt IDs for that repository and commit, `target` set to `linux-x86_64`, and `schema_version` set to the schema the candidate opens on fresh state. Optional `compatible_from_schemas`, `host_protocol`, `migrations`, and `previous_release` describe expectations for later rehearsal and takeover.

The publication invocation ID is the release ID. `GET /releases/{id}` returns the immutable manifest, its SHA-256, and validation receipts. The digest covers the compact UTF-8 JSON manifest with object keys sorted. On a separate release job, submit `release.validate.v1` with `{"release_id":"<publication-id>"}`. The tool checks the staged bytes against the digest, boots a temporary instance, and saves its source-read receipt and observed schema. Existing local operator authentication applies to both jobs. A smoke check establishes that the executable works on fresh state. Rehearsal of an existing dataset and activation approval have their own briefs.

## Rehearse a Linux SQLite migration

Publish and validate the target and previous releases. Include the previous release ID in the target manifest. To exercise a historical snapshot, place a consistent SQLite backup at `.ascin/state/rehearsal-inputs/<snapshot-id>.sqlite` and provide the matching retained Git refs and archived artifacts. To rehearse the current database schema, omit the snapshot ID and coordination takes a WAL-aware backup of its database.

Open an `ascin.release.v2` job and invoke `migration.rehearse.v1` with `{"release_id":"<target>","snapshot":"<snapshot-id>"}`. The tool boots no workers during migration. It compares historical rows, checks each retained Git ref in its registered repository (including chain inputs), verifies artifact digests, and lets only a synthetic source read run during the recovery probe. Results appear with the release at `GET /releases/{id}`.

For an upgrade with a compatible rollback claim, the previous executable must complete a probe admitted by the target. Otherwise the previous executable must open the restored pre-write state and the target must recover the admitted probe after a simulated restart. The rehearsal uses disposable copies and records the current user ID. Production service identity and host cutover are part of the launcher work.

## Stage a Linux host takeover

The launcher runs under Python 3.11+ outside the coordinator and uses systemd's user manager and OpenSSL 3. Place `src/host_launcher.py` and `src/host_journal.py` in `launcher/` under a private host directory. Install the bootstrap files listed below for the supplied `host/ascin-hub@.service` template, then use the instance from `systemd-escape --path --template=ascin-hub@.service "$host_dir"`. The host directory keeps its journal independent of any coordination database.

| Host entry | Contents |
|---|---|
| `host.json` | Enrolled `host_id` and stable `hub_id`, absolute `repository`, service `unit` and loopback `port`. |
| `approval.pub` and `service.token` | The enrolled Ed25519 public key and the private HTTP credential. The authority signs requests offline. |
| `releases/<manifest-sha256>.json` | The export from `GET /releases/{id}` with matching smoke validation and any required rehearsal receipt. |
| `artifacts/<sha256>` | The staged executable with execute permission. |
| `datasets/<dataset-id>/` | A prepared `coordination.sqlite` and `dataset.json` recording `hub_id` and `dataset_id`. |

A version-1 request specifies `action` (`activate` or `takeover`), `transaction_id`, `host_id`, `hub_id`, `expected_generation`, `release_id`, `manifest_sha256`, `release_evidence_sha256`, and `dataset_id`. Digest the compact UTF-8 JSON export with object keys sorted to obtain `release_evidence_sha256`. Initial enrollment uses `activate` with generation 0. Later activations match the previous release and rehearsal. For a separate staged dataset, include the SHA-256 of its consistent, closed SQLite file as `dataset_sha256`.

Sign the exact request file with the enrolled authority's Ed25519 key using `openssl pkeyutl -sign -rawin -inkey KEY -in REQUEST -out SIGNATURE`. Invoke `python3 "$host_dir/launcher/host_launcher.py" "$host_dir" submit REQUEST SIGNATURE`. A process interruption leaves the same transaction available to `host/ascin-recover "$host_dir"`. A cross-host takeover keeps the selected release and surviving dataset. Its approval must name the former host as `fenced_host` and record the independently performed fencing in `fence_evidence`. The launcher checks local locks before committing ownership.

The direct host interface assumes an operator has quiesced the affected hub and staged a verified dataset. A coordination-driven rollout performs these steps through a registered action.

## Activate from a release job

Install `rollout_host.py`, `migration_snapshot.py`, and `release_check.py` alongside the host launcher modules. Bootstrap the initial host selection first, and use the systemd unit to run a coordinator with activation support. The serving dataset must have the release records and referenced artifacts available to its normal tools. Stage the approved release export and executable in the host directory.

Use the signed host request format above, adding `drain_seconds` (1–300) and selecting either the existing compatible dataset or a new dataset ID. Coordination prepares a separate dataset after the drain, so a managed request omits `dataset_sha256`. An independently signed `rollback` request may select the immediately previous compatible release on the same dataset. Retain that release's staged evidence and executable.

Put the signed request at `approvals/<invocation-id>.json` and detached signature at `approvals/<invocation-id>.sig` in the private host directory. Open an `ascin.release.v3` job and submit `release.activate.v1` with `{"release_id":"<release-id>"}`. The invocation ID must match the signed transaction ID. The host journal acknowledges the exact request before coordination pauses new admissions and ordinary claims. Claimed calls can persist outcomes during the drain. A deadline or ambiguous interrupted call aborts before the launcher stops the hub.

The host executes the switch in an independent systemd unit. It verifies the selected service and runs an isolated source-read probe before the replacement opens admissions. Retrieve the terminal result with `GET /invocations/{id}` on the same endpoint. It records the signer key digest, selected generation, migration details, probe receipt and elapsed interruption. If the host process is interrupted, run `host/ascin-recover "$host_dir"` to continue the journal. An incompatible migration recovers forward after selection.

## Roll out a tool revision without restarting coordination

Open an `ascin.tool-release.v1` job. Submit `tool.publish.v1` with `tool` set to `probe.echo.v1` and `candidate` set to a successful source proposal receipt. The probe's registered entry point is `examples/revision_probe.py`. The publication invocation ID identifies the immutable implementation. `GET /tool-revisions/{id}` shows its pinned commit and validation receipts.

From a separate tool release job, submit `tool.validate.v1` with the published `revision` and the implementation number as `expected_revision`. The validator runs a source checkout at the exact candidate. The Linux host needs Python 3, Git, OpenSSL 3 and the standard `timeout` utility.

Enroll an independent Ed25519 public key through `ASCIN_TOOL_APPROVAL_KEY`. The signed compact UTF-8 JSON object uses sorted keys and contains `action` set to `tool.activate.v1`, the activation `invocation` ID, `receiver`, `tool`, `revision`, exact Git `commit`, and `expected_generation`. Submit `tool.activate.v1` with `revision`, `expected_generation` and the detached `signature` encoded as hex. Generation zero is the initial selection. `GET /tool-bindings/{receiver}` reports the selected revision and generation. An authorized rollback can select a previously validated revision at the current generation.

Open an `ascin.probe.v1` job to call `probe.echo.v1` with `text` and optionally `hold_ms`. Coordination pins the implementation when it accepts the invocation. The receipt exposes that revision and commit separately from the job's source pin. Two slots execute pinned probe calls independently of the normal build worker.

## Roll out a producer and consumer together

Publish the producer and consumer as individual implementation revisions with `tool.publish.v1`. An `ascin.tool-set-release.v1` job can then invoke `toolset.publish.v1` with those IDs as `producer` and `consumer`. The resulting immutable manifest records their exact commits and the dependency edge. A separate job runs `toolset.validate.v1` with `tool_set` and `expected_format` to exercise both members together. Resolve the manifest and validation receipts with `GET /tool-sets/{id}`.

Sign the compact sorted-key JSON object containing `action` (`toolset.activate.v1`), `invocation`, `receiver`, `tool_set`, `manifest_sha256`, and `expected_generation` with the enrolled tool approval key. Submit `toolset.activate.v1` with `tool_set`, `expected_generation` and the detached hex `signature`. This records the intended selection for the job's receiver. `toolset.confirm.v1` takes the exact `tool_set` and `generation`, tests both members and confirms that selection for the receiver. `GET /tool-set-bindings/{receiver}` shows both generations. The prototype provides two receiver IDs, `ascin.coordination` and `ascin.tool-peer`. Coordination runs the check for a local receiver. To delegate it to an independently running receiver, enroll a private token's SHA-256 using the operator API at `PUT /receivers/{receiver}/credential`. Coordination queues the same confirmation tool for that receiver. The scoped token can read that binding, claim its own work and return its outcome. The receiver probes the manifest's pinned commits from its enrolled Git mirror.

The [example receiver](examples/receiver.py) also implements `receiver.interval.v1`. It stores the setting and pending outcome in a single local transaction. On reconnect it delivers the recorded outcome against the same invocation and attempt. The prototype listener stays on loopback.

Call `probe.produce.v1` from an `ascin.pipeline.v1` job. The producer pins the receiver's confirmed set when admitted. Coordination records the consumer as a dependent invocation of that same set. The producer can release its worker slot while the consumer is queued. The final receipt includes the producer packet, consumer output and dependent invocation ID. Older manifests remain available for pinned work and rollback. The signed `release.retire-tool.v1` action retires an unused publication after active bindings, outstanding pins and the rollback window clear. The default rollback window is 24 hours. Cancelled and expired calls release their retirement holds. Retired manifests and invocation receipts remain readable.

## Roll out a named tool set

A Maintainer calls `toolset.publish.v2` with a name and an ordered list of published revisions from the job repository. Each member can map an earlier member's output to one of its declared input fields. For example, `{"revision":"normalize-r2","inputs":{"value":{"tool":"measure.v1","pointer":"/reading"}}}` connects the earlier reading to the normalizer. The publication receipt identifies this immutable group.

After a receipt handoff, an independent Tester calls `toolset.validate.v2` with the publication ID under `tool_set`. Validation runs the pinned implementations with their connected inputs and the owner-enrolled expected outputs. A Deployer submits `toolset.activate.v2` with the same signed fields as v1, using the v2 action name. The local receiver selects the whole group in one transaction. Calls and chains retain the group they started with. Inspect its approved use through `GET /resolve/uses/{publication}`. For an enrolled remote receiver, submit the same signed action in its tool-set release job. The activation receipt includes a confirmation invocation. Coordination keeps the previous group selected until the receiver verifies all connected members from its own Git mirror, saves its local selection and reports the result. Inspect intended and confirmed generations at `GET /tool-set-bindings/{receiver}/{name}`. Receivers can use their scoped `/bindings/{name}` endpoint. The example receiver can execute an installed member offline with `--run-member SET TOOL` and a JSON request on stdin. [Three-tool rollout acceptance](tests/compositions.py)

## Upgrade the Linux host launcher

Keep `host/launcher_bootstrap.py` and `host/launcher_trial.py` together with `src/host_journal.py` and `src/launcher_bundle.py` under the host directory's `bootstrap/`. Keep the recovery entry point outside the replaceable launcher package. The service template runs the bootstrap, which can use the initial `launcher/` package or select a version under `launchers/<sha256>/`.

Use an `ascin.launcher-release.v1` job to run `coordination.check.v1` and `launcher.build.v1` against the same source pin. Put the resulting digest-addressed ZIP in `launcher-artifacts/<sha256>`. The package manifest names its host protocol, readable journal versions, supported coordinator schemas and component digests.

Sign the exact JSON request with the enrolled host approval key. Include `action` set to `launcher.activate.v1`, `transaction_id`, `launcher_sha256`, `expected_generation`, `host_id` and `hub_id`. Invoke `python3 "$host_dir/bootstrap/launcher_bootstrap.py" "$host_dir" upgrade REQUEST SIGNATURE`. The initial package uses expected generation zero. An upgrade trials the candidate with a disposable service under the Linux systemd user account. Only a passing stop, start and interrupted-transaction recovery changes the default launcher.

A takeover already in progress keeps its pinned launcher. After it finishes, run the bootstrap's `resume` operation to trial a waiting update. `ascin-recover` records an abandoned trial and selects the last confirmed launcher for recovery. A coordinated hub approval can also name `required_launcher_sha256` when its launcher must be confirmed first.

## Project tracking

Use the active documents below to track work and open assignments.

| Document | What to use it for |
| --- | --- |
| [To-do list](TODO.md) | Current batch tasks, links to the phase plans and operational follow-ups. |
| [Implementation briefs](IMPLEMENTATION-BRIEFS.md#delivery-order) | Phase 3 priorities, dependencies and the later multi-thread and self-maintenance gates. |
| [Batch rollout briefs](docs/BATCH-ROLLOUT-BRIEFS.md) | The next assignments, from Git-tracked migration paths and Batcher placement through confirmed publication, production verification and recovery. |
| [Deployment plan](DEPLOYMENT-PLAN.md) | Linux self-maintenance, Phase 4 workflow integration with scoped access, and Phase 5 stability improvements. |
| [Architecture](DESIGN.md#core-coordination-and-ascin-flow) | Ownership of Core, Flow, registered tools and Launcher, and the contracts that cross those boundaries. |
| [Archived reviews and earlier briefs](docs/archive/README.md) | The original Q&A, external evaluations, role and boundary reviews, and historical release acceptance matrix. |

## Planned maintenance and batch delivery

To discard a member rather than defer it, the operator may use the existing batch revision API with `next_owner: "Discard"` and a reason. This requires a case-owned intake job and atomically cancels that job with removal of its draft placement. `Batcher`, `Coder` and `Mediator` retain their existing deferral meaning. Exact discard retries replay the recorded revision. Canceling a case also closes replacement placements in open drafts; active frozen batches and unreconciled preparation holds keep their original evidence until reconciliation. Canceling a delivery alone does not cancel its accepted members.

The planned individual route builds the reviewed patch on its pinned source and deploys that build to disposable. Batcher will place each accepted job version, or its validated parts, into an ordinary job of type `ascin_maintenance_batch`. An authorized **Batch Deploy Request** will name an existing batch and revision. Implementer assembles the candidate from canonical GitHub `main`, repairs merge conflicts within scope, and combines approved member checks with any build setup and fixtures needed for batch acceptance. Migrator prepares Git-tracked paths from supported installed states, including off-main releases. Verifier consumes the matching rehearsed path. After independent acceptance of the combined artifact on disposable, the registered Git action confirms the exact tested commit on GitHub. Production installs that same package, observes the running release and records results for each member. Installer handles uncertain or failed installation. [Batch design](DESIGN.md#maintenance-and-batch-delivery)

An operator can approve by job number with `python3 -B flow/batch_approval.py BATCH_JOB`. Point `ASCIN_BATCH_APPROVAL_CONFIG` at protected configuration with `production_core`, `production_hub`, `repository`, and `canonical_remote`. The command uses the existing operator credential. It records the frozen member order, exact revision, canonical head and confirmed production release and generation. Repeating it returns the recorded attempt.


## Automatic disposable releases

Migration capability is standing runtime authority. Keep the individual receiver policy and both batch policies outside case data, retain their reusable deployment grants during job retirement, and include the actual policy files in private configuration recovery. Enable reviewed migrations once for the enrolled targets instead of enrolling every new migration ID. Exact reviewed catalogs, Migrator planning, rehearsal and target-specific deployment approval still apply. The [retirement regression](tests/flow_job_retirement.py) checks that both lifecycle cleanup and runtime compaction preserve this authority.

For a dedicated disposable maintenance receiver, use `flow/enroll.py --native-receiver RECEIVER --automatic-disposable` with `--definition flow/patch-maintenance.json`. Run Flow with the same definition, `--automatic-disposable` and the enrolled `flow-disposable-approver` token in `ASCIN_DISPOSABLE_APPROVER_TOKEN`. New cases use the passing review and retained build to obtain an exact, single-use grant for disposable delivery. Cases pinned to `flow/native-maintenance.json` use their existing publication and delivery grants.

Run the native receiver with `--disposable-policy POLICY.json`, its control token and the enrolled `ASCIN_NATIVE_BUILDER_TOKEN`, `ASCIN_NATIVE_TESTER_TOKEN` and `ASCIN_NATIVE_DEPLOYER_TOKEN`. The protected policy names `host_id`, `hub_id`, the disposable `approval_key`, the controller's release `staging_root` (the Core service's `ASCIN_HOST_ROOT`) and `cases`. For cases pinned before installed-check recipes, each case entry is keyed by issue ID and contains `schema_version` and `requests` for the installed probe. A `default` entry can supply a common recipe. Probe fields support `{run}`, `{commit}`, `{release}` and `{artifact}`. The control hub must already have a validated release record and executable for the disposable baseline so the existing migration rehearsal can verify compatibility. For a reviewed recipe, the controller observes the fresh dataset schema from the exact retained executable before publishing. The managed patch route observes the exact build and starting release before deployment. For a schema change, Migrator supplies the ordered path and preservation intent. The receiver rehearses the package on a copy of the confirmed disposable data and Test Deploy retains the rehearsal receipt. The protected disposable policy authorizes individual script IDs through `allowed_migrations` or reviewed forward scripts through `allow_reviewed_migrations`. Use `allow_reviewed_migrations: true` in the disposable batch policy to enable reconciliation from both observed histories, and `allow_authored_migration: true` to permit Migrator to append bounded SQL. Keep the release and launcher enrolled for each starting target. Use a dedicated receiver for the single-case pilot. P3-07D covers a receiver shared by the individual and batch flows.

New cases on `flow/patch-maintenance.json` carry a Tester recipe artifact and the Reviewer’s approval of its digest, exact patch and required regression check. A recipe is `{"schema":"ascin.installed-check-recipe.v1","steps":[...]}` with one to seven steps. Each step has `id`, `operation`, `field` and `equals`. `equals` is a scalar or a serving-identity reference such as `{"bound":"commit"}`. The dedicated disposable receiver enrolls `hub.field.v1` for `draining`, `generation`, `release` and `schema_version`, and `fixture.job-open.v1` for the `receiver`, `job_type` or `commit` of one isolated, receiver-named fixture job. A protected `installed_reads` map can enroll reusable operation names with a fixed local GET `path` and allowed `fields`. The protected `installed_reads` entry for `fixture.managed-hints.v1` takes a `credential_file` for a target-local participant enrolled in role `managed-hints-fixture.v1`, and a fixed `source_path` with at least two lines. The recipe can request `ordered_readback`, `identical_retry` and `unhinted_open`. The production batch policy supports that same operation only when a member explicitly lists it and the target enrolls `managed_hints_fixture`. Recipes carry no paths, request bodies or credentials. The receiver validates the complete recipe before activation and again before observations, then retains a result that the Acceptor occurrence for that case can read through its settled verification receipt.

Enable the reusable manifest history fixture on a disposable receiver with
`"fixture.manifest-history.v1": {"prepare": true}` in its protected `installed_reads` map.
Tester can request the boolean fields `history_matches_publications` and `empty_history`.
The receiver opens fixture jobs on the serving source pin. It uses the normal check, build and
publication tools to create two related release receipts, then compares their IDs, digests,
source revisions and previous-release link with the installed job readback. The empty-history check opens a separate job
without publishing. The fixture uses stable IDs for the installed source so retries reuse the
same jobs and receipts. It never requests release activation.

On a dedicated disposable route, enable the fixed handoff rehearsal at route setup with Flow's
`--handoff-rehearsal` and the native receiver's `--handoff-rehearsal-owner PARTICIPANT`.
The participant must already have the normal intake and status grants. Keep both processes running
with their usual credentials. Supply the owner token in `ASCIN_REHEARSAL_OWNER_TOKEN` to run
`python3 flow/handoff_rehearsal.py CORE INTAKE_JOB RUN_ID`
with a 16-digit lowercase hexadecimal run ID. The driver submits only the fixed English brief,
then reads the same case's status. Tester exports the marker and disposable fixture job recipe
printed in its assignment, and Reviewer approves its digest and independent check. The exact-grant
tamper challenge changes one reviewed recipe value before target access and requires a settled
decline. Delivery then installs the original build. The receiver drops the first acknowledged
install and fixture-creation replies before recording each outcome, then reconciles the original
attempts through the normal claim loop. The driver verifies the retained receipts and stops at the
disposable Acceptor report.


An optional disposable policy `fresh_pool` names a private `root`, an `approval_key` distinct from production, and a bounded list of free loopback `ports`. The receiver uses the enrolled disposable host as its bootstrap template and allocates fresh host and dataset identities from the reviewed case. The standard `ascin-hub@.service` template must be installed for the service account. It stages the same retained executable and signs a generation-zero selection against the closed database.

For a VM-backed pool, set `fresh_pool.vm` to an object with a second private, existing `root` for guest disks, a standalone cloud-init-enabled qcow2 `image`, and its `image_sha256`. The receiver uses QEMU, qemu-img, cloud-localds and OpenSSH. The guest image needs Python 3.12, git, openssl, bubblewrap with user namespaces available to the test user, systemd and sshd. Prepare release toolchains and offline dependencies in the image when using it for release checks. The optional fields `accel` (kvm or tcg), `cpus`, `memory_mib`, `boot_timeout` in seconds and `disk_size` configure the guest. KVM is the default. Each reserved guest receives a unique SSH identity, its approved source and artifacts, an isolated disk overlay, and a disposable-only trust root. The receiver retains reservation and acceptance receipts outside the guest and confirms QEMU has stopped and guest storage is removed before reusing capacity. Reserve separate disk state for distinct pools.

For paired Flow updates, enroll `flow_runtime` in the disposable and production batch receiver policies. Each runtime has its own `root`, Flow service `unit` and expected Core `hub`. The service runs Python from `root/current` and sets `ASCIN_FLOW_RUNTIME_STATUS` to `root/health.json`. Enroll the current package before the first switch. On disposable, set `verification_program` and `verification_config` for the reusable `flow/runtime_probe.py` driver, with a separately enrolled fixture credential, intake job, plain-English brief and expected stage/outcome pairs. The batch receiver stages only the reviewed component. Installed behavior receipts gate publication. The runtime installer uses the same journaled selection for a standalone Flow update.

For a rootless Podman pool, use `fresh_pool.container` with a private lease `root`, a local immutable `podman_image`, and the absolute `podman` executable path. Use the image and worker account described in the [rootless Podman runbook](docs/ROOTLESS-PODMAN-RELEASE.md). The receiver provisions a new container and private volumes for each reservation. It installs the signed Core and reviewed Flow package using the same activation and observation code as the VM path. Container-local service control tracks process groups through restart and stop. Receipts bind the selected state to the container ID and image digest. Capacity returns when the container and its volumes are gone.

### Choose the runtime for a release check

Set `ASCIN_RELEASE_VM_CONFIG` on the coordinating Core worker to enroll an isolated release-test profile. Cargo compiles the pinned source and its test binaries once in the native offline build sandbox. The worker enumerates those binaries and executes every required test in the runtime assigned by the reviewed [release runtime policy](tests/release-runtimes.json). It records the source commit, binary digests, runtime assignments, counts and enrolled image identities in the release receipt. A missing test, an uncategorized integration test or an unavailable required runtime stops publication with a diagnostic.

Use `native` for compatible tests, `docker` for service checks that use a restricted container, and `container-userns` for tests that require a rootless Podman container with nested Bubblewrap. Use `container-userns-or-shared-disposable` to try Podman first and queue a shared host reservation on a typed preflight failure. Use `shared-disposable` when the approved check explicitly calls for that lane. Use `container-userns-or-vm` only when that policy explicitly authorizes the VM fallback. The receipt records the actual runtime and the preflight reason for any fallback. An unsuccessful test or a failed custody check fails the release. The container runtimes require an enrolled immutable local image. Qualify the rootless runtime as the service account with the actual worker and its access restrictions. Use `vm` when the test needs its own kernel, boot sequence or guest services. The installed case lifecycle and its Test Acceptor receipt are separate from the release suite.

## Run the Linux acceptance tests

For a data-contract change, audit its test consumers before the full rehearsal: regression fixtures, scripted providers, setup/enrollment code and the worker scripts copied into guests. Update them with the producer and reader, verify the actual registered-tool protocol, and retain legacy-call coverage. Refresh staged worker copies used by private rehearsal profiles; existing guests retain their pinned script bytes. See [project change guidance](AGENTS.md). A passing source regression does not establish installed acceptance.

Enroll the shared check lane in the release runtime profile using `"shared_disposable": {"host": "/absolute/private/disposable", "host_id": "<enrolled host ID>", "hub_id": "<enrolled launcher hub ID>"}`. The check waits on the launcher's existing maintenance lock, verifies the enrolled baseline before and after execution, and records the release, generation, launcher digest and wait time. The harness runs in the offline native sandbox. The selected host's datasets, keys and service sockets stay outside the sandbox. Qualify the requested harnesses under that sandbox as part of enrollment. A missing capability holds the release check. Use the signed disposable install and Verify for checks that need the installed services themselves.

Run the repository suite with `cargo test --locked --offline` after preparing the local Rust toolchain. The additional rollout tests use disposable datasets under `.ascin/scratch`.

| Test | How to run |
|---|---|
| Provider thread recovery across a hub restart | `python3 -B tests/capability.py target/debug/ascin --live-reconnect` with a signed-in Codex executable. The fixture holds a worker call, restarts the disposable hub, and checks the provider thread ID, child count and final receipt. |
| Two managed self-maintenance cycles with an offline provider, real Cargo builds, signed activations and systemd takeover | `python3 -B tests/self_maintenance.py target/debug/ascin` with the enrolled offline Rust toolchain, bubblewrap and the systemd user manager |
| Concurrent remote rollout and live self-maintenance acceptance | `python3 -B tests/self_maintenance.py target/debug/ascin --live --with-remote-rollout` after sourcing `.ascin/toolchain/env` and running `cargo build --locked --offline`. Requires a signed-in Codex executable on the host. Each test uses a separate disposable installation. |
| External browser registration and grant decisions, plus direct administration with the browser portal offline | `python3 -B tests/portal.py target/debug/ascin` with Chromium and a matching WebDriver. Set `CHROMEDRIVER` and `CHROMIUM_BIN` for nonstandard installations. |
| Native coordinator cutover, compatible rollback and forward migration recovery | `python3 -B tests/native_rollout.py` with Cargo on PATH and a running systemd user manager |
| Native launcher trial under the service account | `python3 -B tests/launcher_upgrade.py target/debug/ascin --systemd` |
| Docker takeover, receiver receipt replay and launcher startup recovery | `python3 -B tests/docker_takeover.py target/debug/ascin IMAGE` with an existing Linux image containing Python 3.11+, Git, OpenSSL 3 and a compatible C runtime. The test uses two network-isolated containers and a shared test directory. |
| Live managed Consumer of the newly approved tool | `python3 -B tests/tool_revisions.py target/debug/ascin --live-consumer` with the enrolled inference runtime signed in |

The existing live fixture describes a CRLF failure and supplies the expected regression file and structure. It reads the Maintainer's proposed fix and regression from the pinned candidate. The independent Tester exercises the regression against the previous and candidate executables. The fixture queues an edit across takeover and verifies which executable handles each edit. On success it writes a receipt summary under `.ascin/scratch`. Omit `--live` for the scripted-provider run.

Participant builds use an offline Cargo worker with a private Linux namespace. Its check receipt names the isolated suite. The separate host suite exercises nested tool isolation on the enrolled Linux host. Running the full Cargo suite there includes both sets of tests.

The Docker test kills the original container before the replacement takes ownership. It then restarts the replacement during a pending launcher trial. A separate Linux cold-boot trial is needed to verify recovery across a host reboot.

### Delegated registration and shared sources

Opening a job returns its `job_source_set` alongside its pinned primary and shared inputs. A case role can receive `scratch.write.v1` (name and text content), `scratch.read.v1` (name) and `scratch.clear.v1` (empty input). Each operation uses its admitted job. Clearing scratch removes the current names. Invocation history, including write inputs, follows ordinary receipt retention. Query `GET /resolve/invocations?job_source_set=job:example` for authorized result references and artifact digests. The existing receipt sharing and artifact read operations apply to these references.

Register a model and reasoning effort with `registry.register.v1` using kind `agent-profile`. Submit each entry in the [maintenance profiles](examples/maintenance-profiles.json) as the input to its own invocation on an authorized job. A scoped role references the profile ID. Identical registration replays safely. A changed model or effort requires a fresh profile ID. Admission snapshots both values for the assignment, and session startup checks the provider’s reported selection. Scoper and deployment exceptions share the `luna-6-high.v1` profile.

A maintenance job can call `registry.register.v1` with `kind`, `id` and `definition`. The worker, connector, connector-operation, chain and source-set kinds use the same registration checks as the operator endpoints. A connector definition contains its revision and binding. A connector-operation definition contains its receiver and contract. Each registration grant names the exact input, including the worker credential digest or source definition where applicable. A manager can delegate that exact input. For unfamiliar tools, a manager can instead be enrolled with a `registration_kind` of `tool-check` or `consumer-role`, scoped to a recipient role and receiver. The manager then grants each concrete input separately. A Tester can register the required input and expected result, and a Maintainer can register a consumer role for a tool approved at its receiver. Managed assignments and direct participants use the same calls. Independent testing and signed activation still precede consumer use.

Register a SourceSet with named Git, database or API members. A Git member specifies its repository, branch and operations. A database or API member specifies its `kind`, `receiver`, registered `tool` and fixed `input`. The receiver owns the SQL, endpoint credentials and execution. The example monitor connector accepts named HTTPS paths under `reads` and local read-only SQLite queries under `queries` in its credential configuration. For a standalone database, `health_query` reads the site identity from the database itself.

To attach a set to future jobs, register a `source-binding` with the set ID and a definition containing `receiver` and `job_type`. Each new job reports its shared sets and pins their Git commits. Call `source.query.v1` with `{}` to discover those roles. Supply `source_set` and `role` to read one. Git also accepts a repository-relative `path`. Connector reads produce an ordinary invocation receipt. Resolve identifies the receiver operation and binding revision.

After its handoff rehearsal, the Flow agent chain is assigned to extend job open with optional starting lines on the selected primary or shared Git set. Today's reader takes a path and returns a bounded file. The planned managed assignment and its acceptance cases are in the [source contract](DESIGN.md#start-here-excerpts-on-a-job-source-binding).

To replace a binding, call `registry.register.v1` with the original binding ID and its current generation. The catalog's `shared_bindings` lists the selected set and generation for each receiver and JobType.

```json
{"kind":"source-binding-change","id":"shared.v1","definition":{"receiver":"site","job_type":"ascin.monitor.v1","expected_generation":1,"selected":"shared.v2"}}
```

Set `selected` to `null` to withdraw the binding. Replacing, withdrawing or restoring it advances the generation. A stale generation fails. Existing jobs retain their selected sets and Git pins.

To follow changes, create a `source.query.v1` schedule with `follow_binding: true` and the original binding ID in `input.source_set`. Each admitted cycle pins the selected set and the Git commit or connector binding for that call. Its result packet and cause record include the binding generation, current set and previous admitted set in `source_binding`. Withdrawal pauses admissions until the binding is restored. Schedules use the job snapshot by default.

### Queue deadlines and held sessions

Register a `queue-policy` with a tool ID and a positive `default_start_ms`. The duration begins at admission. An invocation can shorten it with an absolute `start_by_ms`. Its timing record exposes both the caller's request and the effective deadline. Retries use the original request.

An assignment can set `restore_session: true` inside its `child_wait` options. The provisioning adapter opens a persistent provider thread. If the provider disconnects during the held call, or the hub restarts within the lease, the adapter resumes the recorded thread and collects the recorded child. Expiry and cancellation use the existing wait policy. The caller can choose `yield_slot` for a separate fallback flow.

### Pulling and releasing artifacts

The source job can publish an export with `PUT /bridges/{link}/exports/{name}`, supplying a reference, expiry and custody terms. The destination job requests that export with `PUT /bridges/{link}/requests/{id}` and a body containing `export` and `expires`. The bridge relay matches the source-side export, transfers the digest-checked bytes and acknowledges the durable destination receipt. Each side uses its own bridge credential.

`DELETE /jobs/{job}/retentions/{reference}` releases the destination reference. Imported bytes have a separate digest-addressed file in the artifact directory. Cleanup removes it after the last active reference and forwarding commitment ends. Both hubs keep their transfer receipts. Files already present in the shared artifact store, including imports from before schema 25, keep their existing ownership.

### Canceled-job backup and retirement

Flow provides `flow.job-retire.v1` with a canceled target `job`, invoked in a separate owned control job. Core validates the caller's target ownership and cancellation. Flow queues the request before waking maintenance. The host entry point is `flow/job_retirement.py HOST --source REPOSITORY --apply`, with each writer nominated through `--writer`. The timer installer enrolls that same Flow utility.

Every owning utility exports and verifies its exact removed data into private compressed backups outside SQLite before removal. The default location is `.ascin/job-backups`. Accepted work stays in the database until canceled. Connected utility/API bindings, permissions, independent validations, selected composition membership, reusable baselines, owner policies and minimal replay/reconciliation records stay operational. Automatic low-space cleanup preserves archives and delegates job-data removal to its owner. The current [retirement policy](docs/RUNTIME-DATA-RETIREMENT-PLAN.txt) supersedes earlier diagnostic-discard and dataset-expiry timing.
