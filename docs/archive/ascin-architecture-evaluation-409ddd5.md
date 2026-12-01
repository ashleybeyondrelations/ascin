# ascin architecture evaluation

Reviewed revision: [ashleybeyondrelations/ascin at `409ddd53d08b015a775ae35afd3274a12b988226`](https://github.com/ashleybeyondrelations/ascin/tree/409ddd53d08b015a775ae35afd3274a12b988226). This evaluation applies to that revision, not to subsequent changes.

The project demonstrates a working harness for tools, registered API and data-source connections, and agent work under managed authority. The main gaps are usage provisioning and the boundary between coordination and capability code. The registered-tool maintenance loop ran successfully; the coordinator's own full upgrade loop was not verified end to end.

## What ran

- **Build and tests:** The locked build succeeded. Three of three unit tests and ten of eleven integration tests passed in the review sandbox.
- **Launcher failure:** `launcher_upgrade_recovers_last_confirmed_package` failed. The [launcher](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/host/launcher_bootstrap.py#L187) executes `/usr/bin/python3` with a bare `python3` as its first argument. With another Python earlier on this host's `PATH`, the interpreter loaded the wrong standard library and failed to import `_sqlite3`. Using `/usr/bin/python3` as the first argument fixed the reproduction.
- **Live probes:** Reviewers ran connector, capability, composition, session-wait and provisioning tests and additional HTTP probes against running hubs. Key findings were cross-checked against source; not every probe was independently repeated.
- **Scope limits:** The full coordinator self-change scenario required a systemd user session, the portal test required a browser, and the model-provider tests used a fake provider. None of those results establishes a successful live deployment.

## Goal verdicts

| Goal | Verdict | Evidence |
|---|---|---|
| Harness for development and toolchains | Partly met | A new Python tool was defined, checked, signed, activated and invoked over HTTP without Rust or SQL edits. The [managed definition path](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/capabilities.rs#L40-L76) accepts Python entries only. A `make` wrapper ran successfully as an external receiver operation: non-Python tools can participate today, but not through the same managed packaging path. |
| Registered API and data-source connections | Met with limits | Two TLS endpoints with separate credentials were added without restarting the hub. An in-flight call finished against its originally selected binding after the selection changed. A lost acknowledgment replayed without applying the command twice. Read-only SQLite was also exercised. |
| Agent spaces under managed authority | Met for tested participant boundaries; weak at the administrative root | Cross-participant reads, cancellations and invocations returned 403, as did the self-grant attempts tested. Revocation and expiry blocked new calls. They do not necessarily stop work already admitted. |
| Self-maintenance and self-reference | Registered-tool loop demonstrated; coordinator loop unverified | Authoring, independent testing, an owner-supplied check, signed activation and discovery by a fresh consumer ran. The coordinator's own change path is implemented as registered operations but was not run end to end here. Not all receipts identify the coordinator release that executed the call. |
| Small core for security and usage provisioning | Not yet met | Tool-specific dispatch remains in Rust, while important cross-cutting rules such as usage limits and run deadlines are absent or uneven. |

## Ranked edge cases and simplest changes

| Priority | Gap and evidence | Recommended change |
|---|---|---|
| 1 | **Candidate isolation.** In an operator-owned validation job, candidate code wrote to host `/tmp` and listed `/home`, then passed validation. | Apply the existing sandbox policy to candidate code regardless of job owner. Keep that invariant in the [execution layer](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/worker.rs#L72-L96). |
| 2 | **Usage budgets.** One participant opened 300 jobs, submitted 300 invocations and sent 100 large packets without hitting a limit. | Define limits per participant or role and enforce them at job open, [invocation admission](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/store.rs#L226-L244) and message send. |
| 3 | **Worker starvation.** An operator build with a sleeping child blocked an unrelated read in another job. There is [one ordinary worker](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/main.rs#L665-L680). | Enforce a run deadline from a registry row. Separate long builds from short operations so a legitimate build cannot monopolize dispatch. |
| 4 | **Receiver queue blockage.** A permanently rejected proof was retried indefinitely and blocked later work for that receiver. | Record a durable terminal receipt on permanent rejection. Distinguish failure from an unknown external outcome; do not replay a side effect merely because its proof was rejected. |
| 5 | **Administrative authority.** One shared operator token represents all operators; [the authorization check](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/main.rs#L68-L106) compares it as a string. | Delegate routine administration to named, scoped participants. Retain the operator token for emergency recovery. |
| 6 | **Authority after admission.** Revocation does not reach queued calls. A receipt handoff can confer read access without a share grant. Grant lifetime is uncapped. | Recheck the relevant grant before claim, cancel affected queued calls on revocation, require share authority for handoff, and allow a grant manager's scope to cap grant lifetime. |
| 7 | **Migration continuity.** Removing rows from authority and registry tables in a database copy did not fail the [continuity check](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/migration_snapshot.py#L15). Omissions include `job_actions`, `receiver_bindings`, `agent_roles`, `job_types` and `tools`. | Add the omitted tables and fail verification when a table is unclassified. Keep the verifier outside the Rust core. |
| 8 | **Stale proposals.** Activation can replace a newer change with a signed candidate based on an older source revision. A signature authenticates approval but does not establish ancestry. | Register a lineage check against the serving revision and require it at promotion. Treat deliberate rollback as an explicit decision. |
| 9 | **Independent checks.** A tool has one immutable test vector. The coordinator check runs the candidate's own tests, so the candidate can alter what judges it. | Key owner checks by tool and check ID; make checks append-only. Run a check suite pinned to an owner-controlled source revision against the candidate. |
| 10 | **Registration ceiling.** New managed runtimes, arbitrary job types and multi-tool roles cannot all be defined as registry data. | Register approved runtime profiles with a program, argument template, sandbox and deadline. Add job-type and role definitions rather than adding a Rust branch per toolchain. |
| 11 | **Incomplete self-reference.** Not every `@ascin` invocation records the release or binary digest. The [owner-check route](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/main.rs#L516) is write-only. | Pin native execution identity at admission, include it in the receipt, and expose the check through an authorized read path. |

Other operating limits: the hub listens on loopback; relevant payload limits range from 512 KiB to 16 MiB; and deployment of a networked vendor adapter is not managed by the hub. An external receiver is a working integration option, not a managed deployment mechanism.

## Core boundary

The review counted 10,484 Rust lines in 36 modules. A module-level classification attributed roughly 13% to security and usage provisioning, 29% to dispatch and registry, and 58% to capabilities. Treat these as estimates: counting connectors, receivers, events and bridges as coordination puts the capability share closer to 45%. The stronger evidence is [dispatch by specific tool ID](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/revisions.rs#L382-L398), not any particular line-count target.

Keep identity, authorization, usage limits, pins and receipt integrity in the core. Move release preparation, migration rehearsal, staging and rollout orchestration (about 1,100 lines in the review's estimate) toward a registered self-maintenance toolset, preserving an independent approval and recovery boundary. Remove demo-specific dispatch and avoid seeding future capabilities in `tools.json` when they can instead be registered.
