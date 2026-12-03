# Flow enrollment on release activation

The digest-addressed runtime includes the maintenance profile and role catalogs.
Packaging a runtime containing `enroll.py` without both catalogs fails before
installation. Enrollment runs from that exact package, including externally
built releases; it does not import the invoking installer's source checkout.

On each target configured for Flow runtime installation, provision a private
`<runtime-root>/enrollment.json` (mode 0600), for example:

```json
{
  "core": "http://127.0.0.1:9000",
  "token_file": "/private/host/service.token",
  "credentials": "/private/flow/credentials",
  "definition": "patch-maintenance.json",
  "profile": {
    "native_receiver": "disposable-native",
    "production_receiver": "production-native",
    "automatic_disposable": true,
    "batch_delivery": true
  }
}
```

The receivers and their bindings must already exist. Use the host's protected
bootstrap credential; keep credentials outside source and job envelopes. The
profile selects already authorized services and starts none. A nested fixture
that needs Compile and native delivery must explicitly enroll this profile and
configure its Flow service with `flow-compile`, `flow-native-delivery`, and
`flow-disposable-approver` credentials, then run its separately configured native
receiver. Providing a profile does not authorize service creation.

`runtime_install.py activate` replays this enrollment before the runtime switch
and before confirming an already completed activation. An enrollment failure
holds activation. Participant secrets and content-addressed registration
receipts are reused. The resulting activation record includes the enrolled
route digest and receiver names. An incompatible activation ID is rejected
before enrollment.

A host release switch which keeps its Flow component can reattach with a fresh
activation request and the newly selected generation. The same supported
installer can also be invoked explicitly from the packaged runtime:

```sh
ASCIN_TOKEN="$(cat /private/host/service.token)" /usr/bin/python3 -B \
  /private/flow/current/enroll.py http://127.0.0.1:9000 \
  /private/flow/credentials --definition /private/flow/current/patch-maintenance.json \
  --profile /private/flow/activation-profile.json
```

The local activation profile is the `profile` object above. Existing hosts need
this explicit deployment configuration; there is no implicit authority upgrade
for an unconfigured running Flow service. Bootstrap reconciliation and signed
baseline custody remain separate operations.

Validation: `python3 tests/enrollment_reconcile.py` uses an isolated Core,
packages an exact fixture Git commit, executes the packaged installer without
an adjacent examples directory, activates and replays the runtime, verifies
migration grants and compiler/Migrator credentials, and confirms secret reuse.

## Signed disposable baseline custody

Individual migration inspection and combined batch baseline collection reconcile
an absent coordinating release automatically. The native receiver verifies the
configured target's confirmed signed host transaction, selected journal, serving
identity and generation, staged release and manifest hashes, matching smoke
receipt, and executable digest. It copies the executable into the coordinating
Core's selected dataset and retains the original release record and provenance
as an operator-owned `signed-release-baseline` typed object at revision one.
The normal `/releases/<id>` lookup then exposes that publication and its original
validation to migration tools. No historical tool calls are synthesized.

Replay reuses an exact existing release or immutable custody object. Conflicting
records, changed signatures or binaries, uncertain selections, or a changed
coordinating dataset hold the operation. The receiver must retain its existing
protected bootstrap authority for this maintenance reconciliation. No source
credential is copied into the object.

Validation: `python3 tests/baseline_custody.py` verifies real signed fixture
files and a fresh isolated Core's typed-object and release lookup endpoints,
including replay and canonical evidence hashes. The target's serving `/hub`
response is simulated; this test does not establish installed-host acceptance.
