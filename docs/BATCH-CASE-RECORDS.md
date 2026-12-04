# Frozen batch case records

Placement records the exact accepted member manifest revision and the selected artifact
entries already named by eligibility and its succeeded individual verification. Later
member drafts do not alter that immutable placement. Removal and a newly approved
placement create new custody; the batch admission uses its approved membership revision.

After production-batch dispatch validates the role, saved revision, route, prior receipt
and evidence, Core binds the occurrence to the first production-generation receipt as
its stable logical case. Different prior operation IDs therefore do not fork case records.
The normal case tools read `reviewed/frozen-member-N` and the bounded
`reviewed/frozen-member-N-artifact-M` records. Artifact reads use these exact references;
no arbitrary member case selector or whole-history grant is added. Retained content is
independent of worker scratch and the existing cleanup lifecycle remains responsible for
worker retirement.

The manifest is an index, not approval. Existing reviewed member obligations, combined
build identity, scoped results inbox and per-assertion acceptance checks remain authoritative.
Missing or failing required observations still hold acceptance. This change does not mark
pending combined checks passed or publish a draft as reviewed evidence.

Next action: run the integrated two-member release rehearsal with a fresh Batch Test
Acceptor after member scratch reclamation, and inspect the build/member/assertion receipts.

Validation: all 64 Rust unit tests pass on the accepted baseline plus the case-manifest
patch. Coverage includes immutable placement revisions, two-member retained references
after database reopen, stable batch identity across prior receipts, cross-case refusal,
and existing missing/failing combined-program gates. Installed execution remains the
integrated release rehearsal next action above.

## Real transport and program execution regression

`tests/batch_case_transport.py /path/to/ascin` exercises an isolated real Core.
The fixture seeds an offline Batch Test Acceptor role, frozen case records, stable
occurrence mappings and a later member draft revision. It starts from that explicit
already-frozen boundary; it does not simulate review or assert production eligibility.

Actual registered operations put both runnable programs and fixtures into Core, write
and clear member scratch, and run two managed provider assignments across a Core
restart. Each assignment reads the frozen record and obtains the next artifact reference
from that tool result, then retrieves the exact program and fixture bytes. Participant
owned worker jobs make the unselected-artifact refusal meaningful. A later member draft
and a changed prior operation ID do not change the retrieved frozen programs.

Both retrieved programs execute as Python subprocesses using the production
`acceptance_program.exchange` protocol and durable per-operation ledger. They check
observed fixture values and produce criterion evidence. Separate executions reject a
missing criterion and an observed fixture mismatch. Only the successful observations
are posted through the real Core result inbox, with member, program, criterion and
fixture combined-build bindings; the existing `FixtureBroker` retrieves each issue's scoped
results without returning the other member's packet.

This regression does not qualify bwrap isolation, an installed combined build, the
production placement/review lifecycle, or a final Batch Test Acceptance receipt. Those
remain responsibilities of the integrated release rehearsal. No deployment is made.

Validation: the regression passed against the integrated Core including custody
`0b01cf4` and repair/enrollment `0e5160f`; no runtime change was required.
