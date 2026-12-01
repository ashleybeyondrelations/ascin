CREATE TABLE production_eligibility (
    issue TEXT PRIMARY KEY REFERENCES calls(id),
    member TEXT NOT NULL
);

CREATE TABLE production_batches (
    id TEXT PRIMARY KEY,
    request TEXT NOT NULL,
    members TEXT NOT NULL,
    disposable_revision INTEGER NOT NULL,
    production_revision INTEGER NOT NULL,
    stage TEXT NOT NULL DEFAULT 'queued',
    proof TEXT NOT NULL DEFAULT '{}',
    detail TEXT NOT NULL DEFAULT ''
);

CREATE UNIQUE INDEX production_batches_active ON production_batches((1))
    WHERE stage NOT IN ('queued','accepted','recovered','rejected');

PRAGMA user_version=31;
