# Automatic utility approval failures

A frozen batch retains one linked utility child for each approved request.
Independent `tool.check.v1` validation remains a separate Tester operation. A
terminal validation failure blocks that child in Flow, including the exact
validation invocation and reason in its status. Core's existing child-status
polling rejects the waiting frozen attempt and preserves that status receipt
and result under `proof.utility_failure`. Replaying its queue creates no new
child, bypasses no check and cannot publish the failed utility. A corrected
implementation needs a reviewed successor and a newly approved batch attempt.

A temporarily missing signer is a service prerequisite. Flow records a waiting
status with the exact intended activation invocation and an instruction to
restore the configured signer if the failure persists. It retries the same
reviewed revision, independent validation receipt and activation ID. It does
not request new owner authority or change the registered signing trust.

Enrollment can start while the configured signer file is temporarily absent,
so restarting Flow does not require resubmitting the utility child. The
configured directory must exist, and a signer path which names a directory is
rejected. Core still verifies the activation signature against its enrolled
public key. A missing key does not create an activation receipt or approve a
revision.

`tests/utility_failure.py` reuses the isolated success fixture, runs actual
Core validation and Flow/Core child-status scheduling, and proves both the
permanent validation failure and temporary signer/reconstructed-Flow cases.
Upstream role/report milestones remain fixture data. The release hook includes
these regressions; this does not establish installed-host acceptance.
