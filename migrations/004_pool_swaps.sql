CREATE TABLE pool_swaps (
    tx_hash    text NOT NULL,
    pool       text NOT NULL,
    initiator  text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tx_hash, pool, initiator)
);

---- create above / drop below ----

DROP TABLE IF EXISTS pool_swaps;
