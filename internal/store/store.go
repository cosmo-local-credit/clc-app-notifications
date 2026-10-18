package store

type (
	// Store runs the notification SQL. The caller owns the transaction.
	Store struct {
		q *Queries
	}
)

// New returns a store for the loaded queries.
func New(q *Queries) *Store {
	return &Store{q: q}
}
