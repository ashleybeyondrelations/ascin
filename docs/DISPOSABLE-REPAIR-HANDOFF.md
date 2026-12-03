# Failed combined source suite handoff

When combined Prepare stops at a failed source suite, Batch Test Deployer now
receives the exact failed suite receipts and diagnostic summaries under
`batch_evidence.disposable_suite_failures`. Those receipts are explicitly
available through `receipt.inspect.v1`.

After inspecting the failed Prepare operation and source suite, the specialist
can report blocked or failed with this structured detail:

```json
{
  "action": "repair",
  "operation": "failed-prepare-receipt",
  "suite": "failed-coordination-check-receipt",
  "role": "Coder",
  "members": ["affected-frozen-case"],
  "diagnostics": "Exact observed failure and the correction needed"
}
```

The named specialist can be Tester, Coder, Migrator or Deployer. Core requires
a failed `coordination.check.v1` receipt from a job pinned to the exact composed
source and composition receipt. Members must belong to the frozen attempt.
The report must retain successful inspections of both named failed receipts.

Core opens one deterministic linked repair case and preserves its context and
finding in the rejected attempt's proof. Replay reuses that intake. The new case
runs the ordinary Scoper, Tester, Coder and independent Reviewer chain, pinned
to the frozen combined source. Each role can inspect the precise failed
operation, source suite, specialist report, composition and original members'
request/publication/acceptance/verification receipts. A forged repair context
cannot acquire that source or evidence access.

The original attempt remains rejected. A corrected source needs fresh
individual acceptance, Batcher placement and an explicit approval of its new
frozen batch revision. The repair case does not replace old members or reuse
approval. Placement of the reviewed successor remains Batcher's responsibility
under the existing draft rules.

This route covers a failed combined source suite before installation. An
unknown or pending target write, other preparation failures, and incompatible
recovery continue to require their existing reconciliation or a precise
specialist prerequisite. A mechanical retry of the same plan remains separately
bounded. Oversized repair briefs are held rather than truncated.

Regression: Rust test
`failed_combined_suite_opens_one_pinned_reviewed_successor_on_replay` exercises
failed receipt → structured finding → admitted managed child, replay, frozen
source selection, context spoofing rejection, evidence access and mismatched
operation/member/suite rejection on an isolated database.
