# Isolated nested Flow fixtures

`flow/nested_fixture.py` reconciles and launches the ordinary individual Flow
with scoped compiler, disposable delivery and delegated disposable approval
credentials. It does not launch Core or the native delivery receiver. Provision
those existing services separately inside a private isolated root. No production
receiver or batch route is accepted by this launcher.

Put a mode-0600 profile in a mode-0700 directory containing all three independent
host directories, source repositories, credentials, the individual route and Flow
state. Paths resolve beneath that directory, including host repository metadata;
symlinks escaping it are rejected. The delivery receiver must already be configured
for the nominated disposable and baseline host paths. Its registered identity,
selected revision, confirmation and current health are checked before launching.
Each participant authenticates through its scoped registry before readiness succeeds.
The compiler must expose its preflight-build tool, delivery needs current unexpired
read/release/migration grants, and the approver needs both current delegated scopes.
`GET /grant-managers` exposes only the caller's own authorities (operators retain
their normal administrative read); it never issues or reactivates an authority.

The receiver's own host-target configuration still belongs to its reviewed service
configuration; a connector health response does not attest that process's arguments.

```json
{
  "core": "http://127.0.0.1:9001",
  "hub": "fixture-core",
  "host": "core-host",
  "credentials": "credentials",
  "state": "flow/state.sqlite",
  "definition": "patch-maintenance.json",
  "native_receiver": "fixture-native",
  "targets": {"disposable": "delivery-host", "baseline": "baseline-host"}
}
```

Run `python3 flow/nested_fixture.py /private/isolated/nested.json
--bootstrap-token-file core-host/service.token` once with explicit host bootstrap
authority, or call `NestedFixture.reconcile(admin)` during provisioning. It uses
`enroll.reconcile_profile` and preserves participant credentials on replay. The
launched Flow receives only its five scoped tokens; bootstrap and native host
control credentials are absent from the child environment. Later launches omit
the bootstrap argument. `--once` performs one ordinary Flow service iteration.

The optional disposable callback installer setting `nested_flow` references this
profile. Installation reconciles the enrollment, and `start-flow` fixture actions
hold when its compiler credential or selected native receiver is unavailable or
the target generation/release differs. Observing an existing stage needs only
its scoped status identity and status grant; it does not bootstrap, start, or
inspect an unrelated nested compiler/delivery profile. Observing an owner notice
uses only the selected notice reader and validates the exact hub, release,
generation, case, reference and destination. It does not open the fixture owner's
credential, start-state directory or another notice reader. Start the Flow service through the launcher
or an equivalent reviewed service configuration; fixture programs do not bootstrap
or create services.

Validation: source `.ascin/toolchain/env` and run
`python3 tests/nested_fixture_launch.py target/debug/ascin`. This uses temporary
isolated Core state, real preflight compilation, scripted reasoning roles and the
lifecycle test's HTTP delivery adapter, which installs and executes the retained
binary. It exercises unavailable native delivery, missing compiler credentials,
reconciliation, scoped Flow launch and its restart. This is not launcher-managed
native-host acceptance or a production rollout.

Batch readiness now freezes the effective fixture configuration and nested profile,
route and host metadata as SHA-256 values. It does not read credential or signing-key
contents into evidence. It checks scoped nested readiness for declared start-flow
operations before review and again before execution; fixture operations reject a
changed configuration. Older plans without fixture dependencies retain their original
policy digest. An old fixture plan without a frozen effective configuration must
repeat readiness rather than silently adopting changed fixture meaning.

Tester can qualify a `flow-stage` requirement with its target `stage` and an
`owner-notice` requirement with its notice `kind`. A program that waits for
installed acceptance needs the enrolled compiler and delivery target. A program
that reads a scope notice needs the scoped reader for that inbox. Readiness can
check those permissions while the inbox is empty. Batch Test Acceptor evaluates
the actual packet after the program runs.

Additional checks: `python3 tests/fixture_policy_readiness.py` and
`cargo test --offline delegated_authority_reads_are_actor_scoped_and_read_only`.
The Rust read-scope test is included in the ordinary Cargo release test suite.

Declared positive scoped inbox GETs also receive readiness checks when a program
has no fixture actions. Installer-owned route metadata identifies the intended
reader and inbox. The check uses the actual declared identity credential, confirms
its configured Core participant, and reads history after SQLite's maximum packet
position. This proves job access with an empty response; it neither requires a
notice nor returns historical packets. Negative identities and generic routes
without that positive prerequisite keep their existing behavior. This check runs
at combined readiness and before program execution. `tests/inbox_readiness.py`
exercises these cases against temporary Core state and is in the Cargo acceptance
hook.

Typed owner-notice requirements preflight just their declared kind. Legacy
unqualified requirements use declared positive inbox hints or preflight at least
one available enrolled notice reader, then verify the concrete kind immediately
before use. An empty inbox is valid readiness evidence. Read-only plans pin their
fixture configuration without opening an unused nested profile. Existing plans
with a fuller reviewed fingerprint continue only when that exact original digest
can still be verified; configuration changes never silently replace the pin.
