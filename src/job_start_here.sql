CREATE TABLE job_start_here (
    job TEXT PRIMARY KEY REFERENCES jobs(id),
    hints TEXT NOT NULL CHECK (json_valid(hints) AND json_type(hints)='array'
        AND json_array_length(hints) BETWEEN 1 AND 32)
);
PRAGMA user_version=37;
