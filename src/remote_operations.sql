CREATE TABLE receiver_operations(
    receiver TEXT NOT NULL REFERENCES connector_receivers(receiver),
    tool TEXT NOT NULL REFERENCES tools(id),
    PRIMARY KEY(receiver,tool)
);
ALTER TABLE connector_bindings ADD COLUMN checked_until INTEGER;
PRAGMA user_version=21;
