# Ascin changes

When changing data that another component consumes—handoffs, case views, receipts,
stored records or tool responses—trace the affected producers and readers before
editing. Include regression tests, scripted worker responses, rehearsal setup and
the scripts packaged into disposable guests in that audit.

Update the implementation and its affected test/setup consumers together. Run a
focused check of the new contract before the full rehearsal. Scripted workers must
retrieve context through the same registered tools and permissions as real workers;
admission-only context is for coordinator verification, not a shortcut for agents.
Preserve compatibility with pinned legacy assignments until their callers drain.

Keep source regression results, release rehearsal and installed acceptance distinct.
Repair obsolete fixture assumptions without weakening product assertions or
replacing missing live evidence with fabricated receipts.
