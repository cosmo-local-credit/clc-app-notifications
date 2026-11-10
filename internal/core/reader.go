// Package core reads approved users and voucher metadata from clc-core.
package core

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type (
	// User is an approved clc-core account.
	User struct {
		ID      string
		Address string
		Status  string
	}

	// Token is catalogue metadata. Known is false when the row is absent.
	Token struct {
		Address  string
		Symbol   string
		Decimals int
		Name     string
		Known    bool
	}

	// Pool is one clc-core pool. Known is false when the address is not a pool.
	Pool struct {
		Address string
		Owner   string
		Known   bool
	}

	// Directory resolves users, pools, and voucher metadata.
	Directory interface {
		ApprovedByAddress(ctx context.Context, address string) (User, error)
		ApprovedByID(ctx context.Context, userID string) (User, error)
		Token(ctx context.Context, chainID int, address string) (Token, error)
		Pool(ctx context.Context, chainID int, address string) (Pool, error)
	}

	// Reader queries clc-core. A short cache bounds repeat status checks.
	Reader struct {
		pool    *pgxpool.Pool
		chainID int
		ttl     time.Duration
		now     func() time.Time

		mu     sync.Mutex
		byID   map[string]cachedUser
		byAddr map[string]cachedUser
		pools  map[string]cachedPool
	}

	cachedUser struct {
		user    User
		err     error
		expires time.Time
	}

	cachedPool struct {
		pool    Pool
		err     error
		expires time.Time
	}
)

const (
	approved = "APPROVED"
	cacheCap = 10000
)

var (
	// ErrUnavailable is a temporary lookup failure. Callers retry sends and deny reads.
	ErrUnavailable = errors.New("core lookup unavailable")
	// ErrNotFound is a missing user.
	ErrNotFound = errors.New("user not found")
	// ErrNotApproved is a user who is not APPROVED.
	ErrNotApproved = errors.New("user is not approved")
)

// IsPermanent reports a lookup result that will not change on retry.
func IsPermanent(err error) bool {
	return errors.Is(err, ErrNotFound) || errors.Is(err, ErrNotApproved)
}

// NewReader builds a core reader. chainID 0 matches any chain.
func NewReader(pool *pgxpool.Pool, chainID int, ttl time.Duration) *Reader {
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	return &Reader{
		pool:    pool,
		chainID: chainID,
		ttl:     ttl,
		now:     time.Now,
		byID:    map[string]cachedUser{},
		byAddr:  map[string]cachedUser{},
		pools:   map[string]cachedPool{},
	}
}

// ApprovedByAddress returns the approved owner of a wallet address.
func (r *Reader) ApprovedByAddress(ctx context.Context, address string) (User, error) {
	key := strings.ToLower(strings.TrimSpace(address))
	if user, ok := r.cached(r.byAddr, key); ok {
		return user.user, user.err
	}
	user, err := r.lookup(ctx, `
		SELECT id::text, blockchain_address, status::text
		FROM users
		WHERE lower(blockchain_address) = lower($1)
	`, address)
	r.store(key, user, err, true)
	return user, err
}

// ApprovedByID returns the approved user for a decimal user id.
func (r *Reader) ApprovedByID(ctx context.Context, userID string) (User, error) {
	if user, ok := r.cached(r.byID, userID); ok {
		return user.user, user.err
	}
	user, err := r.lookup(ctx, `
		SELECT id::text, blockchain_address, status::text
		FROM users
		WHERE id::text = $1
	`, userID)
	r.store(userID, user, err, false)
	return user, err
}

// Username returns a user's display name for notification copy. A missing user
// or a user with no username is "" and a nil error.
func (r *Reader) Username(ctx context.Context, userID string) (string, error) {
	var name string
	err := r.pool.QueryRow(ctx, `
		SELECT COALESCE(username, '')
		FROM users
		WHERE id::text = $1
	`, userID).Scan(&name)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	return name, nil
}

// Pool returns the pool at address on chainID. A missing pool has Known false.
func (r *Reader) Pool(ctx context.Context, chainID int, address string) (Pool, error) {
	if chainID == 0 {
		chainID = r.chainID
	}
	key := strconv.Itoa(chainID) + ":" + strings.ToLower(strings.TrimSpace(address))
	if item, ok := r.cachedPool(key); ok {
		return item.pool, item.err
	}
	pool, err := r.lookupPool(ctx, chainID, address)
	r.storePool(key, pool, err)
	return pool, err
}

func (r *Reader) lookupPool(ctx context.Context, chainID int, address string) (Pool, error) {
	row := r.pool.QueryRow(ctx, `
		SELECT lower(address), lower(COALESCE(owner_address, ''))
		FROM pools
		WHERE lower(address) = lower($1)
		  AND ($2 = 0 OR chain_id = $2)
		ORDER BY id
		LIMIT 1
	`, address, chainID)
	var pool Pool
	if err := row.Scan(&pool.Address, &pool.Owner); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Pool{}, nil
		}
		return Pool{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	pool.Known = true
	return pool, nil
}

// Token returns catalogue metadata. A missing row is a zero Token and a nil error.
func (r *Reader) Token(ctx context.Context, chainID int, address string) (Token, error) {
	if chainID == 0 {
		chainID = r.chainID
	}
	row := r.pool.QueryRow(ctx, `
		SELECT address, COALESCE(symbol, ''), COALESCE(decimals, -1),
		       COALESCE(display_name, name, '')
		FROM vouchers
		WHERE lower(address) = lower($1)
		  AND ($2 = 0 OR chain_id = $2)
		ORDER BY active DESC, id
		LIMIT 1
	`, address, chainID)
	var token Token
	if err := row.Scan(&token.Address, &token.Symbol, &token.Decimals, &token.Name); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Token{}, nil
		}
		return Token{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	token.Known = token.Symbol != "" && token.Decimals >= 0
	return token, nil
}

func (r *Reader) lookup(ctx context.Context, sql, arg string) (User, error) {
	var user User
	err := r.pool.QueryRow(ctx, sql, arg).Scan(&user.ID, &user.Address, &user.Status)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return User{}, ErrNotFound
		}
		return User{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	if user.Status != approved {
		return user, ErrNotApproved
	}
	return user, nil
}

func (r *Reader) cached(index map[string]cachedUser, key string) (cachedUser, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	item, ok := index[key]
	if !ok || !r.now().Before(item.expires) {
		return cachedUser{}, false
	}
	return item, true
}

func (r *Reader) store(key string, user User, err error, byAddress bool) {
	if errors.Is(err, ErrUnavailable) {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.byID)+len(r.byAddr)+len(r.pools) > cacheCap {
		clear(r.byID)
		clear(r.byAddr)
		clear(r.pools)
	}
	item := cachedUser{user: user, err: err, expires: r.now().Add(r.ttl)}
	if byAddress {
		r.byAddr[key] = item
		return
	}
	r.byID[key] = item
}

func (r *Reader) cachedPool(key string) (cachedPool, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	item, ok := r.pools[key]
	if !ok || !r.now().Before(item.expires) {
		return cachedPool{}, false
	}
	return item, true
}

func (r *Reader) storePool(key string, pool Pool, err error) {
	if errors.Is(err, ErrUnavailable) {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.byID)+len(r.byAddr)+len(r.pools) > cacheCap {
		clear(r.byID)
		clear(r.byAddr)
		clear(r.pools)
	}
	r.pools[key] = cachedPool{pool: pool, err: err, expires: r.now().Add(r.ttl)}
}
