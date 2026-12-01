# Phase 3 review notes

These are implementation recommendations for the plan review. The source documents distinguish agreed decisions from earlier proposals and historical test reports. The phase sequence remains in the [deployment plan](../../../DEPLOYMENT-PLAN.md).

## Proposed first slice

1. **Prove standalone coordination.** Start Core and Launcher with Flow absent. Have a direct client register and call a read-only session-usage connector and then invoke it through a manual chain. Record the actual runtime values and their source. Mark unavailable counts explicitly. Repeat the same operation from a Flow client under equivalent authority.
2. **Define one durable transition contract.** Carry the issue, job, stage, occurrence ID, expected position, input revision, completion criteria and delegated scope into an assignment. Return the typed outcome, output revision and evidence. Commit the transition and dispatch together. Exercise duplicate submission, cancellation, stale position and a new candidate approved for rework. Preserve earlier source pins.
3. **Extract execution at the worker boundary.** Reuse the same execution helper for an authorized manual call and an agent step. Candidate isolation must apply for every job owner. Keep approval, release selection, receiver confirmation and receipt recording in Core. Verify that a remote worker disconnect or restart retains the invocation and deadline.
4. **Run the maintenance workflow through Flow.** Use the agreed role handoffs on a pinned per-job flow definition. Route code defects to the Coder and deployment defects to the Deployer. Exercise two issues sharing an artifact and closing independently. Deduplicate rework by occurrence. After two unsuccessful reworks, pause only the affected issue. An explicit user continuation grants two more and preserves history. A wait consumes no attempt. Keep production approval separate.
5. **Close the release evidence.** Exercise a live Maintainer authoring the fix and regression, independent checks pinned outside the candidate, and a second managed change on the activated release. Check migration preservation of roles, models, permissions and tool definitions. Exercise drain with a waiting agent, launcher startup under an alternate Python path, and recovery of a published artifact after interruption. Require verified off-drive copies before local cleanup. Record which checks used fixtures, live agents or an installed service.

Core enforces the six-concurrent-job limit and the approved resource allowances. Flow decides how a workflow responds to a pause or eligible continuation. Phase 3 needs enough enforcement to run this slice. The broader provenance and access work stays in Phase 4, and general specialist routing across Agent Workflows use cases stays in Phase 5.

## Questions for the plan owner

| Decision | Question and proposed starting point |
| --- | --- |
| First demonstration | Is the first acceptance target the read-only session-usage connector through both clients, followed by the Apply self-maintenance change? I suggest that order so we can verify the dependency boundary before a takeover. |
| Check ownership | Which checks apply to every consumer of a tool, and which may a receiver add? I suggest an owner-pinned baseline with receiver-specific additions. A delegated manager could add requirements only within its receiver scope. |
| Rework inputs and flow revisions | Who can accept a replacement candidate into an existing issue? I suggest recording a fresh authorized occurrence with its base and new revision, while pinning the job's flow definition through completion. Require an explicit migration to change that definition mid-job. |
| Execution allowances | What token allowance and wall-clock deadline should the first live assignment receive, and who may grant an extension? Keep the approved pause-and-continue policy and give each operation its own deadline. |
| Artifact retention | Which off-drive destination, artifact classes and retention period apply to the pilot? I suggest retaining the candidate manifest, executable, test evidence and recovery package, and verifying their digests at the destination before releasing local copies. |
| Installed acceptance | Which disposable Linux target, provider profile and approval authority should count for the live run? I suggest recording them on the job before dispatch so the receipt identifies exactly what was exercised. |

[Consolidated Q&A](Ascin_Questions_and_Answers_2026-11-30.txt) · [Role and handoff decisions](ascin-flow-roles-and-handoffs.md) · [Coordination and Flow boundary review](ascin-core-coordination-and-flow-boundary.md)
