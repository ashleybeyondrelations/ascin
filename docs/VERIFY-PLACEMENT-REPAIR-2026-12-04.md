# Verify proof retention at batch placement

The first schema-47 cases exposed a missing evidence edge: placement froze artifacts selected from individual Verify, while the case manifest was primarily derived from agent calls. Native Verify's proof artifact was present and independently read by Acceptor, but absent from that manifest. Placement therefore rolled back with `accepted member artifact absent from retained manifest`.

The repair retains that proof as a machine-owned case record before freezing placement. It checks the accepted case and definition, deployment-to-build and verification-to-deployment links, reviewed source and executable identity, the exact succeeded artifact receipt, and Acceptor's cited artifact read. Existing manifests, record revisions and final acceptance requirements remain authoritative. A new job, namespace or arbitrary reference cannot confer access.

Three individually accepted changes are integrated alongside the repair:

| Case | Accepted source | Change |
| --- | --- | --- |
| B01 | `de29464abed4da2b51a188400b225eb80076b039` | Reconcile receipt reuse through Core's exact-input admission. |
| H01 | `14ea336a670946a69e08831ef65a5e17fbe37f0e` | Add authenticated, assignment-scoped context lookup without removing the old path. |
| H02 | `016e9041f1d507297cff4511cac7bd461049ba64` | Add a pinned Tester guidance revision while preserving immutable role authority. |

Original patches, digests, accepted member records and retained Git refs preserve custody. The isolated replay uses the real accepted cases and Batcher decisions through Core HTTP and Flow's actual placement function. Old in-flight work and subscriptions are disabled only in that private copy. All three place and repeat identically, with the native proof included in the immutable frozen record. Concurrent stale choices use the existing new-draft fallback.

At this implementation checkpoint all 70 Rust unit tests pass. New regressions cover proof retention without an agent origin, stable frozen content, cross-case refusal, substituted case/definition/source/binary/proof, failed verification, uncited or absent inspection, and an invalid deployment link. Release qualification and installed activation evidence are recorded separately under `.ascin/retained/implementation/verify-placement-20261204/` and the release rollout directory. This note does not claim the original combined member criteria have passed; they remain distinct from source qualification and operator rollout.

No database schema change is required. Existing case records and assignments remain usable, and the current inline handoff path is preserved. After activation, Flow can retry the saved placement requests against the repaired evidence index; no accepted case needs to be recreated merely for this index repair.
