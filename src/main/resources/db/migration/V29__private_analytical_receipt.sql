-- Private witness only. Never advances the history worker's command or projection offsets.
CREATE TABLE history_analytical_receipt (
    consumer text NOT NULL, series uuid NOT NULL, view_name text NOT NULL,
    digest text NOT NULL REFERENCES history_projection(digest),
    predecessor text, content_hash text NOT NULL, as_of timestamptz NOT NULL,
    decision_at timestamptz NOT NULL, received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (consumer, series, view_name, digest),
    FOREIGN KEY (consumer, series, view_name, predecessor)
        REFERENCES history_analytical_receipt(consumer, series, view_name, digest)
);
CREATE UNIQUE INDEX history_receipt_step ON history_analytical_receipt
    (consumer, series, view_name, coalesce(predecessor, 'ROOT'));
