Keep **Core Coordination** as the authoritative owner of security, permissions, provenance, resource and API registrations, and durable execution records. Extract reusable execution utilities behind those controls. Make **Ascin Flow State**, called **Ascin Flow**, an optional workflow layer that chooses sequencing, waits, rework and closure. Core Coordination must remain independently deployable and able to run manually maintained tools and chains.

Project: **Code review**. Review date: **November 30, 2026**. Canonical repository: [ashleybeyondrelations/ascin](https://github.com/ashleybeyondrelations/ascin). Verified `main` revision: [`409ddd53d08b015a775ae35afd3274a12b988226`](https://github.com/ashleybeyondrelations/ascin/commit/409ddd53d08b015a775ae35afd3274a12b988226).

# Review scope

This is a completed static boundary review of `src/chains.rs`, `src/compositions.rs`, `src/registry_tool.rs`, `src/worker.rs` and `src/host_launcher.py` at the revision above. It also preserves earlier reliability findings with their evidence status. It does not establish full repository or runtime acceptance. No automated, Rust, live-provider or reboot tests were run during this saving and verification pass.

The earlier review recorded syntax checks of 38 Python files and checks of 26 migrations. Those are historical results, not tests repeated in this pass.

# Ownership boundary

| Responsibility | Authoritative owner | How the other components participate |
| --- | --- | --- |
| Identity, permissions, approved limits and grants | Core Coordination | Flow and tools act through authorized interfaces. |
| File locations, source revisions, API and connector registrations, resource bindings and provenance | Core Coordination | Tools resolve the resources they may use; Flow refers to registered identities. External receivers can retain their own endpoint credentials. |
| Registration, validation, dispatch and durable completion of manual tools and chains | Core Coordination | Executors perform steps. Flow remains optional. |
| Workflow definitions, next-role choice, waits, failure routing, rework and closure | Ascin Flow | Core validates and records the requested transitions and handoffs. |
| Attempt identities, consumed allowance, pauses, continuation records and candidate lineage | Core Coordination | Flow decides what to request within the approved policy. |
| Process execution, protocol handling and task-specific transformations | Reusable tools and execution runtime | Core supplies the authorized scope and records outcomes. |
| Liveness, cancellation and execution supervision | Execution runtime under Core controls | Stopping must remain enforceable while an agent is silent or waiting. |
| Host upgrades, service switching and recovery | Independent host launcher within its authorization boundary | Core records approved maintenance intent; Flow may organize an approved maintenance workflow. |

Flow should not maintain a second authoritative permission, provenance or consumption ledger. Separating workflow policy from execution must preserve the manual interfaces already provided by Core.

# Source boundary map

| Source | Keep in Core or its trusted runtime | Candidate for reuse or Flow integration |
| --- | --- | --- |
| [chains.rs](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/chains.rs) | Registration, access checks, pinned bindings, admission, durable run state and manual chain execution. | Flow selects which chain or role action to request and when to begin an authorized rework occurrence. |
| [compositions.rs](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/compositions.rs) | Tool-set publication, independent-validation admission, manifests, signed activation, generation checks and receiver confirmation. | Reuse member execution and linked-input construction through a common executor. Flow may request lifecycle operations. |
| [registry_tool.rs](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/registry_tool.rs) | Admitted caller checks, registration, conditional source-binding changes and transactional completion. | Keep it as an interface used by authorized workflows; avoid duplicating the registry. |
| [worker.rs](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/worker.rs) | Authoritative work claiming and atomic outcome recording. Preserve the authority behind built-in lifecycle operations. | Extract process and protocol helpers, pinned worktree execution and adapters for special operations. |
| [host_launcher.py](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/host_launcher.py) | A separate host runtime for signed requests, preflight, service switching, readiness and recovery. | Expose narrowly scoped host maintenance operations; do not make ordinary workflow execution depend on the launcher. |

The main correction to the preliminary mapping is that `compositions.rs` is principally trusted tool-set lifecycle management. Moving that module wholesale into Flow would move authority across the wrong boundary.

# Findings confirmed in this source pass

## Chain branching does not implement the agreed rework workflow

`chains::register_in` permits only forward step edges. In `chains::tick`, a result can select a branch, but any call state other than `succeeded` still marks the chain failed. A branch on a successful call's result is therefore different from recovery after execution failure. This is an integration constraint; fail-stop behavior may be intentional. [Registration rules](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/chains.rs#L96-L128) and [outcome handling](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/chains.rs#L284-L326).

Flow should receive a typed outcome and request a distinct, authorized next action. Do not silently reinterpret failed calls as successful ones or introduce hidden backward loops. Core should atomically validate and record the requested occurrence, attempt consumption, candidate identity and resulting dispatch.

## A rework occurrence needs an explicit candidate context

`chains::start` pins the step bindings when a run is admitted. `job_pin` can reuse an existing job's saved source commit. Consequently, simply rerunning a chain, even with a new run identifier, does not guarantee that it will see newly changed candidate bytes. [Pin selection and run admission](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/chains.rs#L167-L266).

Keep the old occurrence's pins immutable. Admit the next occurrence with an explicitly authorized candidate revision and a recorded relationship to the prior attempt. Preserve issue-level attempt consumption across that transition.

## Worker execution is the clearest extraction seam

`execute`, `json_tool` and `execute_worktree` combine reusable execution and protocol behavior. The worker loop also routes built-in lifecycle operations and producer/consumer special cases. Extract an executor and adapters while retaining Core's claiming, admission and completion boundaries. Preserve source pins, entry-point checks, execution restrictions, output-schema validation and receipt identity. [Execution helpers](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/worker.rs#L29-L124), [worker dispatch and completion](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/worker.rs#L127-L230) and [pinned execution](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/worker.rs#L237-L299).

General source read/edit and inventory transformations remain candidates for a separate function-level inspection; these utilities were not established as implementations inside `worker.rs` by this pass.

## Composition activation and registration remain authority

`compositions::publish`, `read`, `activate` and `confirm` implement trusted publication, access, validation evidence, signed activation, generation checks and receiver proof. The member-execution loop inside `validate` can share an executor, while independent-test admission and validation recording stay Core-controlled. [Composition lifecycle](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/compositions.rs#L47-L217), [activation](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/compositions.rs#L254-L372) and [receiver confirmation](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/compositions.rs#L434-L471).

`registry_tool::run` requires an admitted caller. It conditionally updates source bindings against the expected generation and commits the mutation with its completion record. Preserve those transaction boundaries. [Registry implementation](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/registry_tool.rs#L41-L147).

## Build archive publication needs a durability decision

`worker::archive` copies and hashes a staged file and renames it into the artifact directory, but contains no explicit file or directory synchronization before returning its digest. This supports a durability concern under abrupt power loss; it is not evidence of a reproduced loss. Define the promised durability, then use the required synchronization and failure handling before reporting durable publication. [Archive implementation](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/worker.rs#L12-L26).

This concern must not be generalized to the host launcher's selection commit: `Launcher.commit` explicitly synchronizes files and directories. Keep host recovery independent of Flow. [Launcher commit and recovery](https://github.com/ashleybeyondrelations/ascin/blob/409ddd53d08b015a775ae35afd3274a12b988226/src/host_launcher.py#L321-L340).

# Agreed workflow rules to preserve

The role pattern discussed includes scoper, tester, coder and reviewer, followed by the applicable deployment and final approval stages. Flow chooses the next role or wait; Core validates results, records the state change and coordinates the handoff.

The agreed rework allowance is **two completed rework attempts per issue**, followed by a pause and return to the user if further rework is needed. The user may authorize two more. Waiting for a missing environment and replacing a JAR do not consume or reset attempts. Attempts are distinct recorded occurrences tied to candidate and review evidence; reconnects and replay preserve the consumed count.

Keep the policy decision in Flow and the approved allowance, consumption and continuation authority in Core. A role transition, new candidate or restart must not silently refresh the allowance.

# Earlier reliability findings retained for follow-up

| Finding | Earlier evidence status | Required follow-up |
| --- | --- | --- |
| Migration preservation checks missed agent configuration changes | The prior review reported reproduced acceptance of changes to model, permissions and tool definitions without detection. Not rerun in this pass. | Extend preservation coverage to agent profiles, roles, permissions and tool definitions; reproduce each mutation against the same baseline and verify rejection. |
| Upgrade draining may time out on an active agent waiting for a remote result | Previously traced concern requiring integrated reproduction. Remote work alone was not established to block the upgrade. | Exercise an active waiting agent during drain; define durable pause, handoff, cancellation or recovery without losing the pending result. |
| Delegated manager scope and required-check scope may differ | Earlier design question: recipient-role and receiver-scoped delegation versus globally keyed required tool checks. | Confirm the intended authority scope and test that one receiver or role cannot affect another's required evidence. |

These items are separate from the architectural extraction. Preserve their evidence status rather than treating all of them as reproduced defects.

# Recommended implementation order

1. **Specify Core transition contracts.** Define authorized role transitions, occurrence identity, candidate revision, typed outcomes, cancellation, approved allowance and atomic progress recording. Reuse existing transactions and receipts.

2. **Extract the worker execution helpers.** Keep behavior and authorization intact while separating process execution and protocol adapters from authoritative claiming and completion.

3. **Reuse composition execution without moving its authority.** Share the executor where practical; keep publication, independent validation, activation and receiver confirmation in Core.

4. **Add Flow as an optional client.** Implement role sequencing, shared-build waits, rework, escalation and closure by calling Core's interfaces.

5. **Address the reliability findings before deployment acceptance.** Fix demonstrated preservation failures and resolve the drain and durability concerns with targeted evidence.

6. **Prove standalone and integrated operation.** Verify manual tools and chains with Flow absent, then exercise the complete role workflow with Flow enabled.

The next implementation work should focus on worker extraction and explicit transitions. Avoid a wholesale movement of `chains.rs` or `compositions.rs`.

# Acceptance criteria

- Core starts and runs manually maintained tools and chains with Flow absent.

- Unauthorized Flow requests, stale transitions and changed registration generations are rejected.

- Replayed transition requests cannot dispatch or consume an attempt twice.

- A failed execution has a documented outcome and authorized recovery path.

- Rework records the intended new candidate while preserving prior source pins and lineage.

- The issue pauses after its allowance is consumed; waits, restarts and a replacement JAR do not reset it.

- Cancellation and approved limits remain enforceable while an agent is silent or waiting.

- Tool-set activation still requires the intended validation, approval and receiver evidence.

- Host upgrade and recovery remain operable independently of Flow.

- Migration preservation, blocked-result draining and artifact durability have explicit passing evidence.

The static boundary review is complete for the five listed files. Full repository coverage, broader dependency verification, automated regression execution, live-provider behavior and reboot/upgrade acceptance remain separate verification work.