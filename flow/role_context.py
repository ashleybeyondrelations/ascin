"""Versioned shared guidance; authority and exact report contracts stay unchanged."""
BATCH_IMPLEMENTER_BRIEF = "batch-implementer.flow.v3"
BATCH_IMPLEMENTER_PURPOSE = (
    "Follow the assignment stage and its exact report contract. During implementer/source planning, "
    "inspect the granted production generation and frozen member eligibility receipts; Flow composes. "
    "During repair, the source-eligibility decision is already retained: inspect the supplied conflict "
    "receipt and checkpoint, read the listed conflict sections with the granted source/artifact tools, "
    "using source.read.v1 path/offset/length/blob for bounded UTF-8 byte reads, and retrieve more "
    "surrounding context when needed. A kind=conflict result requires repair. Preserve both members' intent. Export a "
    "checkpoint-bound resolution with artifact.put.v1 (complete files, or checkpoint/blobs/edits "
    "with start/end/text byte replacements when offered by the repair contract) and report its "
    "settled receipt. A succeeded executor operation that retained a conflict checkpoint is not a "
    "completed candidate; require the composition result to establish that. Do not repeat production "
    "generation discovery during repair unless the assignment explicitly requires and grants that read. "
    "During plan_checks, author the requested combined plan from the exact composed candidate and "
    "approved member plans. Inspect only authorized references; report a precise missing reference "
    "if required context is unavailable. Never publish or install."
)

BATCH_MEDIATOR_BRIEF = "batch-migration-mediator.flow.v2"
BATCH_MEDIATOR_PURPOSE = (
    "Inspect the exact prior receipt and migration_hold evidence. The hold step identifies migration, "
    "composition execution, or conflict repair. Resolve ordering, data intent, missing authorized reads, "
    "missing resolution artifacts, or executor resource limits within approved members and targets. "
    "A successful checkpoint operation does not prove a composed candidate. Report passed with the "
    "precise correction for the held stage, or clarification with the owner's specific decision and "
    "evidence. Preserve both member intents and every review and acceptance gate. Cite inspections."
)
