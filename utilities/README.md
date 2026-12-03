# Ascin utilities

Put each reusable utility in `utilities/<tool-id>/`. Use a stable, versioned ID such as `utility.match-observation.v1`. Keep the registry contract stable so recipes can move to a native implementation later.

Each directory contains a standalone `entry.py` and a `definition.json`. The entry reads the Core Python worker's JSON envelope from standard input, uses its `input` object, and writes one JSON result. Keep credentials and host paths with the enrolled receiver. A utility evaluates supplied observations in the isolated Python worker. The disposable runner collects live observations and performs authorized effects.

The definition contains two objects. `definition` supplies the arguments to `tool.define.v1`, including closed input and output schemas with scalar fields. `check` supplies the independent Tester's input and expected output. Reviewer checks the entry and those values against the original regression. See [the observation comparison utility](utility.match-observation.v1/definition.json).

For batch acceptance, a utility step must consume an earlier installed observation. Flow records the source receipts, the utility invocation, and the approved implementation revision alongside the assertion. Use the same tool ID in the recipe after enrollment.

When Implementer identifies a missing utility for an approved assertion, its blocked report names the utility, member issue, assertion and purpose. Flow opens a source-only case for that tool and preserves any partial recipe. After Reviewer approves, the enrollment service publishes the exact checked commit, runs the registered check from a separate Tester job, activates the signed revision, and registers the consumer role. Flow then resumes planning on the frozen batch.

Configure the Flow service once with `ASCIN_UTILITY_MANAGER_TOKEN`, a separate enrolled `tester.v1` credential in `ASCIN_UTILITY_TESTER_TOKEN`, and the private signing key path in `ASCIN_UTILITY_APPROVAL_KEY`. The [Flow enrollment command](../flow/enroll.py) can enroll the Tester with `--utility-tester`. Enroll the public key through the existing Core tool-approval mechanism. The manager needs the existing operator permissions for publishing, granting the exact check registration, selecting the signed revision, and exposing the consumer role. Use this configuration for the disposable acceptance utility workflow. Agents receive the utility contract and receipts through normal case handoffs.
