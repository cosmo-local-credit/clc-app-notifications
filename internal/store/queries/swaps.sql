-- name: insert-pool-swap
-- $1 tx_hash
-- $2 pool
-- $3 initiator
INSERT INTO pool_swaps (tx_hash, pool, initiator)
VALUES ($1, $2, $3)
ON CONFLICT DO NOTHING;

-- name: swap-initiators
-- $1 tx_hash
-- $2 pool
SELECT initiator
FROM pool_swaps
WHERE tx_hash = $1 AND pool = $2;

-- name: delete-old-swaps
-- $1 cutoff
DELETE FROM pool_swaps
WHERE created_at < $1;
