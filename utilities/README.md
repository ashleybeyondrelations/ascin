# Ascin utilities

Put each reusable utility in `utilities/<tool-id>/`. Use a stable, versioned ID such as `utility.match-observation.v1`. Keep the registry contract stable so recipes can move to a native implementation later.

Each directory contains a standalone `entry.py` and a `definition.json`. The entry reads the Core Python worker's JSON envelope from standard input, uses its `input` object, and writes one JSON result. Keep credentials and host paths with the enrolled receiver. A computational utility evaluates supplied observations in the isolated Python worker. A registered disposable test tool can also supply a program that creates test state and collects observations through the assigned isolated guest API.

The definition contains two objects. `definition` supplies the arguments to `tool.define.v1`, including closed input and output schemas with scalar fields. `check` supplies the independent Tester's input and expected output. Reviewer checks the entry and those values against the original regression. See [the observation comparison utility](utility.match-observation.v1/definition.json).

For batch acceptance, a computational utility step must consume an earlier installed observation. Flow records the source receipts, the utility invocation, and the approved implementation revision alongside the assertion. Use the same tool ID in the recipe after enrollment.

Batch Test Acceptor programs can use the same registry. Implementer lists their utility IDs in the combined recipe's `program_utilities`. The receiver pins the selected revisions during readiness and exposes the approved names and fields in the acceptance handoff. A program can also call an enrolled observation action listed in the reviewed recipe's `program_actions`. The receiver checks that action's code, configuration and settled receipts.

In the program protocol, send a `utility` operation with a stable `id`, the approved `tool` and an `arguments` object. An argument can name an earlier operation output using `{"from":"operation-id","field":"field-name"}`. Computational utility calls require an argument referencing a settled disposable observation. A registered disposable test tool can be the first operation and produce its own observations. The runner invokes the pinned utility revision and keeps its receipt alongside the observations it used. Programs may run in Batch Test Acceptor even when Tester saved only the approved criteria and source regression earlier.

Tester may record a `utility_requests` entry with an approved batch assertion. The entry names `utility`, `issue`, `assertion` and `purpose`. Implementer consumes the request in planning, and Batch Test Acceptor can use the same shape for missing setup, data collection or computation discovered during acceptance. Flow starts a source-only case, validates the exact reviewed commit independently, activates the signed revision, and exposes the consumer role. Failed enrollment remains visible with its child status. Returning from acceptance retains the frozen source and earlier receipts while requiring fresh review and verification against the new plan.

A batch request may add `dependencies: [{"issue":"member-one","assertions":["first","second"]},{"issue":"member-two","assertions":["third"]}]`. Include the origin `issue` and `assertion`; every selected member and assertion must belong to the same frozen revision and candidate. Omit this field for the existing single-member contract. An individual Tester may select only assertions of its own approved plan; the combined planner or Batch Test Acceptor can select multiple frozen members. Purpose prose does not grant access or approve new requirements.

The child case's manifest indexes Core-owned `reviewed/utility-dependency-*` sections. A v2 index links each selected member's approved plan, selected assertion IDs, approval/source bindings and exact evidence from its frozen catalog, plus any exact partial recipe artifact. Read the index and linked sections with `case.record.read.v1`, then fetch artifact references with `artifact.read.v1`. Follow immutable page references for larger plans. These records survive return/restart; they expose selected frozen evidence rather than other case histories. Plan requirements retain their approved meaning. Use any approved interaction checks already linked by the recipe; otherwise develop interaction checks through normal planning and independent review against the selected requirements.

A quiescent waiting legacy child can receive one new validated binding through operator-only `PUT /production-batches/{batch}/utility-dependencies/{utility}`. Supply `request` (stable update ID), exact `child`, frozen `revision` and `source`, `expected_sha256` (SHA-256 of the current dependency serialized as canonical compact JSON with sorted object keys), and `dependencies`. Core rejects active roles/unsettled effects, stale bindings, changed replay, invalid selections and a second binding change. A child already using structured selections needs a fresh utility child to change its binding. It retains the preceding dependency and adds immutable v2 sections. Continue the child through its normal owner/Flow route so its fresh assignment catalog sees the new binding; earlier admitted catalogs stay unchanged. The update supplies context only. Normal independent utility review, check, signing and activation still precede resumption of the same parent. A pasted artifact reference never creates custody.

A program declares the operations it uses in `program_requirements`. For a request using an ID created during the test, declare the enrolled route instead of an exact path. If the enrollment has no route name, refer to its configured path pattern exactly. The broker still applies the selected identity's route and credential at execution.

Configure the Flow service once with `ASCIN_UTILITY_MANAGER_TOKEN`, a separate enrolled `tester.v1` credential in `ASCIN_UTILITY_TESTER_TOKEN`, and the private signing key path in `ASCIN_UTILITY_APPROVAL_KEY`. The [Flow enrollment command](../flow/enroll.py) can enroll the Tester with `--utility-tester`. Enroll the public key through the existing Core tool-approval mechanism. The manager needs the existing operator permissions for publishing, granting the exact check registration, selecting the signed revision, and exposing the consumer role. Use this configuration for the disposable acceptance utility workflow. Agents receive the utility contract and receipts through normal case handoffs.

## Disposable test tools

When the test needs new setup or observations, add `program.py` to the tool's directory and a `disposable` object to `definition.json`. Its `entry` is `utilities/<tool-id>/program.py`. Its `requirements` lists the reviewed operations. The existing `entry.py`, scalar schemas and independent check still supply the normal registered tool contract. The source regression and independent review must cover the disposable program and its requested operations as well. The signed activated commit pins both entries and the manifest.

Use these generic operations in `disposable.requirements`.

- `{"operation":"request","identity":"operator","method":"PUT","route":"/jobs/{id}"}` permits the tool to create test jobs on its own guest. GET, PUT and DELETE routes can name any Core API endpoint needed by the reviewed test. `{id}` matches one resource identifier. Other path segments are literal. Declare each method and route used.
- `{"operation":"identity","name":"reader","receiver":"flow","role":"monitor.v1"}` allows creation of a temporary participant. Sending that operation with a stable `id` returns its participant ID. The broker retains its credential privately. Requests can use `identity: "reader"` after that identity is created. Grants and registrations use the same reviewed API request mechanism.
- `{"operation":"restart"}` permits the existing guest Flow restart operation.

The program reads one JSON line containing `binding` and `assertions`. `binding.arguments` contains the scalar tool arguments, and `binding` identifies the exact member, batch, build, recipe and signed tool implementation. Send one operation per JSON line, with a unique stable `id`, and read one reply. A request supplies `operation`, `identity`, `method`, `path` and an optional PUT `body`. Replies contain `status` and `body`, including permission denials for negative tests. Finish with `{"fields":{...}}` containing all fields in the registered scalar output contract. The runner requires actual operation receipts before accepting these outputs.

Flow automatically registers and activates the independently reviewed tool, resumes the same batch planner, and pins the program digest and requirements during readiness. The acceptance program calls it using the existing `utility` operation and can assert its returned fields. The receiver checks the active revision, code digest, guest hub and exact installed selection. It transports reviewed operations into that guest without disclosing credentials. This contract requires an isolated disposable slot. The runner journals writes and retains uncertain operations for reconciliation before retrying.

The normal batch program entry point records each successful criterion and its operation receipts in a durable Core results inbox. Its acceptance receipt includes the inbox job and the exact member, verification, build and recipe bindings. Guest identities and data stay with the disposable until its normal reset destroys them. The temporary transport authority ends when the call ends. Existing computational utilities and programs continue to use their original contracts.

The regression `tests/disposable_tools.py` builds a tool during a managed dependency request, performs independent validation and signed activation, resumes planning, and runs its newly declared API operations through the guest dispatcher. It creates its own inbox observations, checks another identity's denial, reuses settled receipts on retry, and exercises the normal batch runner's automatic result-inbox write.

## Repairing an enrolled utility during a batch

Planner or Batch Test Acceptor can request a repair with the usual `utility`, `issue`, `assertion` and `purpose` fields plus `repairs`, the existing enrolled utility ID. Choose a fresh versioned `utility` ID, for example `utility.compare.v2` repairing `utility.compare.v1`. Flow opens the normal source-only child and retains the old implementation as evidence. Edit only the original tool’s enrolled source directory (normally `utilities/<repairs>/`, also retained through successive repairs); its manifest names the new ID but keeps its existing entry paths and scalar input/output contract. Independent regression and review must cover the repair.

The child’s normal role jobs pin the original utility’s independently reviewed, signed source candidate. This works before product rollout even when main has never contained that utility directory. Review compares the repair against that exact enrolled source commit; main remains unchanged.

Flow publishes, independently checks, signs and activates the new ID through normal enrollment. The original ID and revisions remain available to other jobs. On return, the batch resumes normal planning with the new ID and reruns the normal review, verification and Batch Test Acceptor paths; earlier product source and evidence remain retained. A repair cannot silently reuse an existing target ID, widen the original contract or change another utility directory.

When requesting a utility, keep its purpose within 1024 UTF-8 bytes. Put detailed specifications in the case record and cite its receipt. A rejected request reports its size so the planner can correct it on the same assignment.

A tool that declares a log read gets `capabilities.log_read` in its startup message. Use `output_bytes` for the maximum page size, `filters` for the supported selectors, and `operations_per_program` to plan the number of calls before the first read.

A disposable test tool may also declare `{"operation":"log","name":"shared-test-tool-opportunities"}` or `{"operation":"log","name":"mediator-decisions"}`. Send `{"id":"read-log","operation":"log","name":"mediator-decisions","offset":0,"limit":4096}` to read the registered guest project's JSONL diagnostic. The guest automatically registers the opportunity log under its own canonical checkout and the Mediator log under its Launcher host root. Host paths and credentials never enter the program envelope. There is no arbitrary file or Markdown summary access.

For another project diagnostic, declare its logical root and basename in the reviewed tool manifest, for example `{"operation":"log","root":"project","name":"order-check-observations"}`. Send the exact same `root` and `name` with the normal log request. `project` is the assigned guest checkout's `.ascin` directory and selects `.ascin/logs/order-check-observations.jsonl`; `launcher` is the assigned guest Launcher host root and selects `logs/order-check-observations.jsonl`. Names must match `[a-z][a-z0-9-]{0,79}`; the receiver adds `.jsonl`. These two existing guest roots are the only choices. The reviewed declaration enrolls that logical file automatically for this call, so new JSONL diagnostics need no Core or Flow edit, profile mapping, or global file registration. The writer must emit case-bound JSON records as described below. Existing rootless declarations for the two named aliases remain compatible. A root/name combination absent from the exact reviewed requirements is rejected.

The guest selects only complete JSONL records whose `issue` (or opportunity `case`) matches the bound member and whose explicit batch, when present, matches the bound batch. Each call scans at most 64 KiB, accepts records at most 32 KiB, and returns at most 4096 UTF-8 source bytes. Large matching records are delivered losslessly over several pages. Start with `offset: 0`; for each following call use a unique operation `id`, the returned `next_offset` as `offset`, and the returned `next_cursor` as `cursor`. Concatenate `text` from every page until `eof` is true. `record_continues` means this page ends within a selected record. Every page contains valid UTF-8; allow at least four output bytes for any character. An incomplete last line remains at its starting cursor until its newline is appended. An oversized record rejects the observation as inconclusive.

Optional `filters` intersect the existing member and batch restrictions: `{"event":"reported","role":"mediator.v1","assignment":"assigned-id"}` selects exact top-level metadata values. Any subset of these three keys is supported; there are no regexes, substring searches, arbitrary JSON paths or wider case scopes. Keep the same filters throughout continuation. Use filters before collecting a large log and reserve operation budget: the entire program has 96 operations, including other calls. Each receipt advertises `limits`, available filter keys and cursor version for discovery. A scan can return no selected text with `eof: false`; continue with its cursor. If waiting for an incomplete append, use a new operation ID so the durable runner does not replay the earlier settled page.

Version 2 cursors detect file replacement, shrinkage, changed initial bytes and edits to an in-progress record. Rotation or cursor mismatch rejects continuation; explicitly restart at offset zero as a new observation. Logs are append-only during a read; a negative assertion must not treat an incomplete observation or `invalid_lines` as absence. The original request with only `offset` and `limit` remains supported at record boundaries. For pagination, use `next_cursor`: offset alone cannot carry an in-progress record position, and an offset inside a record is rejected. Existing non-log utilities retain their contracts.

Reads reject symlinks, hardlinked files, special files and path traversal. Missing logs remain missing rather than falling back to another project's data. Normal operation receipts retain the exact guest/member/batch/build/recipe binding and flow into the existing criterion results inbox; replay returns the settled read receipt. These diagnostics remain observations and do not establish human or installed acceptance by themselves.

Both diagnostic features default off. A reviewed disposable tool can explicitly declare `{"operation":"diagnostics","name":"shared_test_tool_opportunities"}` or `{"operation":"diagnostics","name":"mediator_decision_logging"}`, then send the same operation with a stable `id`. This enables only the named switch in the assigned disposable guest's private runtime settings, restarts that guest's Core, and verifies its effective settings. It preserves unrelated settings and retains the exact original settings file and existence in `diagnostic-settings-before.json`. Repeating a settled enable does not restart an already enabled service. The normal tool operation journal retains the result. There is no production configuration endpoint or setting-name passthrough.

The opt-in lasts for the assigned disposable slot/batch and ends when its normal reset destroys the private files; separate cases receive separate slots. Within a batch both diagnostic switches are shared by that batch's guest, while log reads remain restricted to the requested member. Container guests write to their private repository volume, not the controller checkout: the normal container launcher mounts the named `repo` volume at the guest repository path. Batch-wide log records bound to the batch generation case are excluded from member reads. Log reads do not enable either switch.

## Registered project and rehearsal tools

The host execution and rehearsal implementations live in `ascin_rehearsal/`.
Their native registrations are in the root `tools.json` catalog. Core dispatches
these operations to the utility implementation, and the rehearsal controller runs
in a separate process outside the test container.

`case.rehearse.v1` accepts a `program` artifact reference, a successful retained
`build` invocation (or an accessible release publication), and optional `arguments`. Use `artifact.put.v1` for a new Python
scenario. The script receives the isolated source directory, the exact retained
executable path, and its JSON arguments as three command-line arguments. It can
create its own Core instances, Git repositories, workers and test state using the
existing project helpers. An exit status of zero records `passed: true`. The result
binds the actual source commit, executable digest, program digest, Podman image and
bounded diagnostic output. Test acceptance still evaluates the approved assertions
and retains its operation evidence through the existing results inbox.

The source snapshot and executable enter a fresh rootless Podman container through
the existing release runner. Host credentials, host services and host files stay
outside that environment. Runtime/image enrollment comes from the existing release
profile. Compilation continues through the existing native compiler action. The
ordinary invocation API tracks the long-running rehearsal and returns its receipt;
callers collect that same invocation while it is running. A client poll timeout
keeps the original run available for collection.

`case.runtime.read.v1` reads the current case's compact Flow observation, its latest
16 role states and tool-call counts, and its batch stage and utility hold. An
assignment can omit `case`; the authenticated job binds the lookup. A direct caller
supplies an accessible case ID. This replaces the private watcher's database reads.

Flow enrollment grants these actions explicitly to its reasoning participants.
New assignments discover those grants through their existing tool catalog. Enrolled
role definitions and already pinned assignments keep their existing contracts.

A case-specific Batch Test Acceptor program can declare
`{"operation":"rehearsal"}` in its approved `program_requirements` and call the
runner directly. Readiness discovers the registered action automatically. This
script stays an ordinary case artifact and needs no registry entry of its own.
The disposable environment is removed after execution. Keep the script available
for acceptance/retries until the case or batch reaches its normal retirement point;
the existing lifecycle utility then clears its job data. Small results retain their
exact program and executable digests.

A reviewed disposable tool may also declare `{"operation":"rehearsal"}` in its
`disposable.requirements`. Its program sends `id`, `operation: "rehearsal"`, Python
source in `program`, and an `arguments` object. The batch controller submits that
source with `artifact.put.v1` and invokes the same `case.rehearse.v1` action against
the retained combined build. It keeps the same receiver attempt open while the run
is pending, then binds the resulting invocation to the member's normal acceptance
receipt. The selected executable digest and combined source must match. The normal
32 KiB protocol message bound applies to inline scenario source.

The existing Flow imports and command paths are compatibility entries to these
owned utility modules. Signed Flow packages carry `ascin_rehearsal/` alongside their
entry points, and change detection includes that same package. Version 2 components carry the nested package. The installer updates its standalone
bootstrap reader before switching components; earlier flat signed components remain
verifiable. Deploy the new Core actions before activating the updated Flow enrollment. Release and launcher smoke checks retain their existing
registrations and executable contracts through source compatibility links.
