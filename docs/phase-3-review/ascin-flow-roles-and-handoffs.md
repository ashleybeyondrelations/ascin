**Agreed design checkpoint — November 30, 2026.** Ascin Flow State, shortened to **Ascin Flow**, is a separate optional tool that owns development workflow decisions. Ascin coordination remains independently deployable and supports manually maintained callable tools and chains. Ascin Flow composes those same tools into reusable flow patterns that can themselves be invoked as tool chains.

These are the requirements agreed in conversation. The source review will determine which mechanisms already exist, which should be extracted, and which need to be added.

# Ownership boundary

| Component | Responsibility |
| --- | --- |
| Ascin Flow State | Workflow definitions, next-role decisions, per-issue route position and detours, shared-build waiting policy, failure routing, acceptance and closure policy, and the two-rework-attempt rule. |
| Ascin coordination | Authoritative coordination records, identities and permissions, source and artifact references, invocation admission and dispatch, result validation, attempt history, duplicate handling, and the shared mechanisms for limits, waiting, and user continuation. |
| Registered role tools and execution services | Perform assigned work and return outputs, outcomes, and evidence through the common handoff contract. |
| User | Clarification and authorization decisions where required, production readiness decisions, and whether to continue after the rework allowance is exhausted. |

Ascin Flow uses coordination services through a defined interface. It should reuse existing callable tools and generic coordination mechanisms. A manually maintained chain must remain usable when Ascin Flow is absent. The review must identify existing workflow policy that can move into Ascin Flow without duplicating dispatch, security, persistence, or execution machinery.

# Roles and handoffs

| Role | Responsibility | Output and next handoff |
| --- | --- | --- |
| Scoper | Receive the user request or issue number, collect approved SourceSet context, and establish the job and expected behavior. Determine whether the request needs an information answer, clarification, or a code change. | Evidence-based answer to the user, clarification at the current role, or a defined change handed to the tester. Missing authority is routed to the mediator. |
| Tester | Define a test or test plan that demonstrates the reported failure and states the expected result before implementation. | Failure-demonstrating plan, inputs, expected behavior, and evidence for the coder. |
| Coder | Implement the scoped change using the approved context and tester’s plan. | Proposed changes and the relevant source version for the reviewer. |
| Reviewer | Review the proposed change and run fuller functional and regression testing. This role replaces the previously discussed second tester. | Failures and evidence return for coding rework. A passing change produces the code diff and review evidence for applicable approval and implementation. |
| Mediator | Handle authority gaps, scope questions, and uncertain routing; decide whether a clarification resumes the waiting role or requires fresh scoping. | A recorded decision, a request for the needed authorization or clarification, or a justified route back into the flow. |
| Implementer | Integrate the reviewed and approved coder changes into the source that the deployer will build. | Integrated source revision and issue association. For Workflo, the issue then waits for a shared build. |
| Deployer | Build the selected source revision and deploy the resulting artifact to the specified target. | Exact build and deployed artifact identity, location, included issues, and deployment evidence for the acceptor. Production readiness remains a manual decision. |
| Acceptor | Test the actual deployed version against the issue’s acceptance criteria and applicable regression tests, including regressions protecting other issues. | Passed, failed, or blocked, with evidence linked to the issue, build, and acceptance attempt. Ascin Flow decides the next workflow action. |

The normal change route is **scoper → tester → coder → reviewer → implementer → deployer → acceptor**. The mediator is available as a detour. Clarification can be required at any stage. Review and deployment approval follow the applicable authority; the mediator does not create authority that has not been granted.

# Clarification and judgment

Clarification is a flag on the current job position rather than a replacement lifecycle stage. Preserve the waiting role and return the answer to that role. When the answer changes scope or makes the next step uncertain, the mediator decides whether to resume or return to scoping.

If the code already matches the intended behavior, the scoper can treat the request as an information question. If expectations and behavior are not aligned, resolve the scope definition.

The optional **use best judgment** flag allows the mediator to handle scope questions within authorized limits. Concerns about potentially harmful changes that cannot be adequately tested return to the user for now. This exception remains configurable for later review.

# Shared builds and independent acceptance

For the large Workflo Java application, the reported build takes about 15–30 minutes. Several integrated issues can wait in **awaiting build**, followed by one shared build and deployment. The acceptor then runs a separate acceptance cycle for each included issue against that same deployed artifact.

Record the fixed source revision, build identity, artifact identity and location, and all issues actually included in that version. Work arriving after that source revision belongs to a later build. Repeated tests of the unchanged artifact can reuse it; a source correction that changes the artifact requires a new build.

**Current closure policy:** passed issues can close independently. Failed issues return to rework. A missing prerequisite for testing produces a blocked outcome and keeps acceptance pending. Holding every passing issue open until the entire build is accepted was discussed and is **not the starting policy**.

The production-readiness decision is **manual** and separate from individual issue closure. Whole-batch acceptance and an automated production gate remain later options rather than requirements of the first version.

A regression result must identify the test and the issue or requirement it protects. A failure involving another issue is retained and routed with that association. Compare against previous results before attributing the failure to the latest change. Results from an older build remain historical evidence for that build; required checks on a replacement version produce new results.

# Outcomes and rework routing

| Outcome or problem | Workflow treatment |
| --- | --- |
| Acceptance passed | Ascin Flow permits independent closure of that issue. |
| Code defect | Route the issue and failure evidence to the coder for rework, then through the required review and integration steps. |
| Packaging or deployment problem | Route to the deployer with the relevant evidence. |
| Test environment or required service unavailable | Keep acceptance blocked until testing can resume. |
| Scope or authority uncertainty | Route through the mediator and the clarification or authorization mechanism. |

Rework retains the original issue identity. The handoff includes the failed build and attempt, what was expected, what occurred, what changed, and the supporting evidence. Workflo source corrections return through integration and can wait for the next shared build.

# Rework allowance and user continuation

The starting allowance is **two rework attempts**. If the issue remains unresolved after those attempts, pause that issue and return control to the user with the attempt history and the remaining failure.

Choosing **continue** authorizes **two more rework attempts** on the same issue. Record the user’s decision. Preserve the cumulative attempt history; renew only the authorized allowance. Waiting for a shared build or an unavailable environment does not consume a rework attempt. A replacement artifact, coordinator restart, or change of agent does not reset the counter.

Count each attempt ID once even when a result is reported more than once. Only the affected issue pauses; unrelated issues can continue. Ascin Flow defines the policy, while coordination supplies the durable limit and continuation mechanism. Whether the current implementation already provides that complete mechanism is a code-review question.

# Common assignment contract

| Field | Meaning |
| --- | --- |
| Issue ID | Stable identity of the logical issue throughout normal progress, detours, rework, and continuation. Preserve the appropriate coordination job reference as well. |
| Stage | The role or step currently assigned. |
| Attempt ID | Unique identity of this assignment or acceptance attempt. |
| Input source or artifact identity | The exact source revision, build, or deployed artifact used by this assignment. |
| Completion criteria | The scoped criteria that determine completion of the assigned work. |
| Role-specific details | The information this role requires, such as the coding task, deployment target, or acceptance and regression tests. |

# Common return contract

Every return echoes the issue, stage, and attempt identifiers and identifies the input version. It adds the outcome, supporting evidence, references to the outputs produced, and role-specific details.

Record **input and output versions separately**. The coder returns proposed changes; the implementer returns the integrated source revision; the deployer returns the deployed artifact and its location; the acceptor returns acceptance and regression results for the exact version tested.

Use a generic versioned artifact reference so the same contract supports scripts and packages in the tool chain and JARs in the Java ERP. Failure evidence must support the distinction between a code defect, deployment problem, and blocked test.

# Records and result handling

Maintain the logical issue, build association, and each acceptance or execution attempt with their relationships intact. A retry creates a new attempt record. Preserve prior outcomes and evidence.

Only a result that matches the current assignment may advance or close the issue. A late result from a superseded build or attempt is retained in history without changing the current state. Duplicate reports do not create a second transition or consume another attempt.

Prefer reusable versioned route definitions. Each issue references the selected definition and preserves its own route position, flags, decisions, and detours. Retain enough route information to reconstruct the path actually followed without copying an already preserved immutable definition unnecessarily.

# Questionnaire answers captured so far

The previously described questionnaire contains 32 numbered questions, but its original text and file are not available in this conversation. The answer record below preserves the decisions recovered from the discussion by topic; it does not invent the original numbering or claim that the original file has been edited. The original questionnaire can be reconciled when it is attached.

| Question or topic from the discussion | Recorded answer |
| --- | --- |
| What is the workflow tool called? | Full name: Ascin Flow State. Short name: Ascin Flow. |
| Is workflow decision-making part of coordination? | It belongs in the separate optional Ascin Flow tool. Coordination provides shared services. |
| Can coordination run without Flow? | Yes. Manually maintained callable tools and chains must remain usable independently. |
| Can Flow itself be reused? | Yes. Flow patterns combine existing tools and can themselves be called as reusable tool chains. |
| Which roles make up the normal change route? | Scoper, tester, coder, reviewer, implementer, deployer, acceptor; mediator available for detours. |
| Who prepares the failure-demonstrating test? | Tester, before the coder implements the change. |
| Who performs fuller predeployment review and testing? | Reviewer, including functional and regression tests. |
| How are clarification requests represented? | A flag at the current job position; resume the waiting role unless mediation requires rescoping. |
| Can the mediator exercise judgment? | Under an optional best-judgment flag and within authorized limits. Untestable potential-harm concerns return to the user for now. |
| What does the implementer do? | Integrates reviewed and approved changes into the source the deployer will build. |
| Is final verification performed on the deployed version? | Yes, by the acceptor, with acceptance and applicable regression tests. |
| Does Workflo build once for each issue? | Several committed issues may wait for one shared build, followed by per-issue acceptance cycles. |
| Do all issues have to close together? | No. Start with independent closure; whole-batch closure remains optional for later. |
| Who decides production readiness initially? | The user or authorized operator manually, using the build evidence. |
| What are the acceptor outcomes? | Passed, failed, or blocked, with evidence. |
| Where do failures go? | Code defects to coder, packaging/deployment faults to deployer, unavailable test environment stays blocked. |
| How many rework attempts before user review? | Two. |
| What does continue authorize? | Two additional rework attempts on the same issue, preserving cumulative history. |
| Does waiting consume the allowance? | No, including shared-build waits and unavailable test environments. |
| Does a new build or restart reset the allowance? | No. |
| How are duplicate and stale returns handled? | An attempt counts once; superseded results remain historical and do not advance current state. |
| What identifies a handoff? | Issue, stage, attempt, exact input source/artifact, completion criteria, and role-specific details. |
| What does a return add? | Outcome, evidence, outputs, and role-specific details; keep input/output versions separate. |
| How are route definitions preserved? | Reuse versioned definitions and retain the issue’s actual position, flags, decisions, and detours. |
| What should the review deliver? | Source-based notes identifying logic to extract into Flow, coordination services to reuse, duplication risks, and changes needed to clarify the boundary. |

# Earlier questionnaire topics awaiting the original file

An earlier proposed first useful integration was a web connector, such as temperature retrieval, compared against a database for accuracy. The accompanying saved-sample/live-request/failure-handling test approach was an assistant proposal, so it should not be recorded as an additional firm user decision without the original answer.

The exact earlier answers for broader operating limits, token or spending controls, runtime recovery, offline behavior, delegated authority, and the work-products SourceSet proposal were not recovered sufficiently to fill the original questionnaire reliably. Preserve those original entries when reconciling the file; do not label them unanswered merely because they are unavailable here.

# Implementation review scope

Review the pinned source at [ashleybeyondrelations/ascin, commit 409ddd5](https://github.com/ashleybeyondrelations/ascin/tree/409ddd53d08b015a775ae35afd3274a12b988226). Identify the existing callable tools, chain execution, coordination records, security checks, and limit or wait mechanisms before proposing extraction.

For each proposed change, record the existing function or schema location, current behavior, destination or reuse interface, and the reason. Keep generic tool-chain use available without Flow. Reuse existing implementations rather than creating a parallel dispatch system, invocation ledger, source-pin system, or permission mechanism.

A representative verification scenario has two issues in one build: one passes and closes independently; the other fails and reworks. After two unsuccessful rework attempts, only that issue pauses. User continuation authorizes two more attempts. Duplicate and old results retain their history without changing the active issue. The code review must distinguish existing support for this scenario from additions required by the agreed design.