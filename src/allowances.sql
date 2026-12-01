CREATE TABLE assignment_usage(
    assignment TEXT PRIMARY KEY REFERENCES assignments(invocation),
    tokens INTEGER NOT NULL DEFAULT 0,
    seconds INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE office_usage(
    day TEXT PRIMARY KEY,
    tokens INTEGER NOT NULL
);
CREATE TABLE allowance_extensions(
    assignment TEXT NOT NULL REFERENCES assignments(invocation),
    request TEXT NOT NULL,
    owner TEXT NOT NULL,
    reason TEXT NOT NULL,
    tokens INTEGER NOT NULL,
    seconds INTEGER NOT NULL,
    PRIMARY KEY(assignment,request)
);
PRAGMA user_version=30;
