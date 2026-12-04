# Durable composition repair

A succeeded composition receipt has exactly one result: `kind: complete` with a
candidate `commit`, or `kind: conflict` with `checkpoint`, incoming `delta`,
`paths`, a `files` manifest and `budgets`. A conflict requires an Implementer
resolution artifact before composition can resume. It is not a completed build.
Legacy receipts without `kind` and legacy `{checkpoint,files}` resolutions remain
accepted; contradictory candidate/checkpoint results do not.

The checkpoint commit retains the exact marked tree and a versioned manifest in
its commit message. Each affected path names its marked `blob`, immutable `base`,
`current` and `incoming` blobs, marked byte size and conflict `sections` with
exclusive-end byte offsets. Side blobs have explicit Git custody refs so garbage
collection and replacement workers preserve them. Checkpoint identities and repair
application are deterministic across lost replies and fresh private indexes.

Read a section through the registered `source.read.v1` on the checkpoint-pinned
assignment: `{path,blob,offset,length}`. `side` optionally selects `base`, `current`
or `incoming`; provide that side's exact blob. Reads validate checkpoint, path and
blob together, return at most 32 KiB of UTF-8 text, and include byte offsets, total
size and EOF. Advance by the returned `end`, which can be shorter than requested
at a UTF-8 character boundary. Unsectioned source reads retain their 512 KiB limit.

Export compact resolution JSON through `artifact.put.v1`:

```json
{"checkpoint":"exact Git checkpoint","blobs":{"path":"exact marked blob"},
 "edits":{"path":[{"start":0,"end":120,"text":"resolved text\n"}]}}
```

`blobs` and `edits` must cover exactly the conflicted paths. Edits use ascending,
nonoverlapping byte ranges in the immutable marked blob; replacements may change
length. The receiver verifies artifact custody/digest and checkpoint; composition
checks blob bindings, paths, UTF-8 boundaries, NULs and unresolved marker lines.
Publish one artifact, not full retained files in assignment text.

Limits are 8 MiB per retained/source/resolved file, 16 MiB aggregate retention
(counting base/current/incoming/marked bytes), 16 MiB aggregate resolved text,
eight paths, 1,024 conflict sections per path, four repairs and 512 KiB per repair
artifact. Reads and artifact upload have separate budgets from retained files.
A limit diagnostic names the affected path, resource, observed size and limit.
Failed composition, a denied required read, missing resolution or interrupted
repair enters the existing Mediator support route with the exact receipt/report.
A mediated retry has a separate durable operation identity. Resolved composition
archives its support evidence and leaves later migration decisions available.
Independent combined review and every frozen member acceptance obligation remain.

P3-08.8.4f implementation checks: `tests/composition_repair.py` proves two ordinary
1.1 MiB conflicts, bounded reads, compact artifact receiver consumption, Git GC,
replay, invalid bindings/paths/markers and a real aggregate limit. Existing native
batch tests retain full-resolution consumption above 128 KiB. The focused Core
migration test proves exact old source-read schema upgrade without altering saved
calls. Schema 46 follows case-record schema 45 at integration.

The real transport check is `tests/flow.py --repair-transport` with the selected
coordinator executable as its first argument. It admits the initial source case
through normal tools, then runs actual Flow dispatch, Core occurrences, registered
stage-aware Implementer and Mediator briefs, checkpoint-pinned source tools,
artifact custody, native recomposition and the separate Reviewer role. Deterministic
provider/receiver stand-ins deliberately fail the first composition read and deny
an unrelated receipt read during repair; both retained failures reach Mediator.
No accepted repair/review result is inserted directly into the database.

The 2026-12-04 source rehearsal passed with one recorded repair, two mediated
recoveries, 65,536 retrieved bytes in two bounded reads, a resolved file exceeding
128 KiB with all 12,000 retained context lines, and a passing independent Reviewer
report. It stops at Prepare before combined build or release. A shallow invocation
checkout regression also proves that section reads use the enrolled repository's
immutable custody rather than expecting side blobs and pin refs in the scratch
checkout. Enrollment checks cover every role in every retained batch definition.

Next action: carry the reviewed candidate with the same two members and all sixteen
assertions into independent combined acceptance. These source/transport checks do
not claim installed or human acceptance.
