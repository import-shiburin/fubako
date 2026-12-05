// Package store keeps mailbox metadata in SQLite or PostgreSQL. Message bodies
// live in the object store; the database holds everything else and is the only
// source of truth for UIDs, flags and MODSEQs.
package store

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
	_ "modernc.org/sqlite"
)

type Driver string

const (
	SQLite   Driver = "sqlite"
	Postgres Driver = "postgres"
)

var (
	ErrNotFound     = errors.New("not found")
	ErrExists       = errors.New("already exists")
	ErrVirtual      = errors.New("not possible in a virtual mailbox")
	ErrInboxProtect = errors.New("INBOX cannot be deleted")
	ErrHasChildren  = errors.New("mailbox has children")
	ErrInvalidName  = errors.New("invalid mailbox name")
	// ErrCommitUncertain wraps a failed COMMIT, which may still have been applied.
	ErrCommitUncertain = errors.New("commit outcome unknown")
)

//go:embed migrations
var migrations embed.FS

type Options struct {
	Driver Driver
	// DSN is the database file for sqlite and the connection string for postgres.
	DSN       string
	Separator string
	Virtual   []VirtualRule
}

type Store struct {
	driver Driver
	// sqlite writes go through a single connection; reads use their own pool.
	wdb, rdb *sql.DB
	sep      string
	rules    []VirtualRule

	subsMu sync.Mutex
	subs   map[string]map[chan struct{}]struct{}

	stopListen context.CancelFunc
	listenDone chan struct{}

	dsn string // postgres
	// leader says whether this node runs the shard's background work (Lead)
	leader atomic.Bool

	now func() time.Time
}

func Open(ctx context.Context, o Options) (*Store, error) {
	s := &Store{
		driver: o.Driver,
		sep:    o.Separator,
		rules:  o.Virtual,
		subs:   map[string]map[chan struct{}]struct{}{},
		now:    time.Now,
	}
	var dialect goose.Dialect
	var gooseOpts []goose.ProviderOption
	switch o.Driver {
	case SQLite:
		// synchronous(full): a delivery is acknowledged after the commit, so the
		// commit has to survive a power loss.
		base := "file:" + o.DSN + "?_pragma=busy_timeout(10000)&_pragma=journal_mode(wal)&_pragma=synchronous(full)&_pragma=foreign_keys(on)"
		w, err := sql.Open("sqlite", base+"&_txlock=immediate")
		if err != nil {
			return nil, err
		}
		w.SetMaxOpenConns(1)
		r, err := sql.Open("sqlite", base)
		if err != nil {
			w.Close()
			return nil, err
		}
		r.SetMaxOpenConns(8)
		s.wdb, s.rdb = w, r
		dialect = goose.DialectSQLite3
		// one node by design
		s.leader.Store(true)
	case Postgres:
		db, err := sql.Open("pgx", o.DSN)
		if err != nil {
			return nil, err
		}
		db.SetMaxOpenConns(32)
		s.wdb, s.rdb = db, db
		s.dsn = o.DSN
		dialect = goose.DialectPostgres
		// nodes starting together take turns migrating
		locker, err := lock.NewPostgresSessionLocker()
		if err != nil {
			s.Close()
			return nil, err
		}
		gooseOpts = append(gooseOpts, goose.WithSessionLocker(locker))
	default:
		return nil, fmt.Errorf("store: unknown driver %q", o.Driver)
	}

	sub, err := fs.Sub(migrations, "migrations/"+string(o.Driver))
	if err != nil {
		s.Close()
		return nil, err
	}
	p, err := goose.NewProvider(dialect, s.wdb, sub, gooseOpts...)
	if err != nil {
		s.Close()
		return nil, err
	}
	if _, err := p.Up(ctx); err != nil {
		s.Close()
		return nil, fmt.Errorf("store: migrate: %w", err)
	}

	if o.Driver == Postgres {
		lctx, cancel := context.WithCancel(context.Background())
		s.stopListen, s.listenDone = cancel, make(chan struct{})
		go s.listen(lctx, o.DSN)
	}
	return s, nil
}

func (s *Store) Close() error {
	if s.stopListen != nil {
		s.stopListen()
		<-s.listenDone
	}
	err := s.wdb.Close()
	if s.rdb != s.wdb {
		err = errors.Join(err, s.rdb.Close())
	}
	return err
}

func (s *Store) Driver() Driver { return s.driver }

// leadLock is the PostgreSQL advisory lock whose holder runs a shard's
// background work; nodes only have to agree on the number ("fubako").
const leadLock = 0x66756261_6b6f

// Leader reports whether this node runs the shard's background work: the
// outbox, snapshots, expiry and the sweep. Two nodes running it at once could
// apply an object's older placement after its newer one, or overwrite a
// snapshot with an older one.
func (s *Store) Leader() bool { return s.leader.Load() }

// Lead competes for running a PostgreSQL shard's background work until ctx
// ends, and closes tried after its first attempt. The work goes to whichever
// node holds a session advisory lock; one that loses its session stops at
// its next check.
func (s *Store) Lead(ctx context.Context, tried chan<- struct{}) {
	first := sync.OnceFunc(func() { close(tried) })
	defer first()
	if s.driver != Postgres {
		return
	}
	for ctx.Err() == nil {
		err := s.holdLead(ctx, first)
		s.leader.Store(false)
		first()
		if ctx.Err() != nil {
			return
		}
		slog.Warn("store: background work lock: session lost, retrying", "err", err)
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
	}
}

// holdLead tries for the lock every few seconds and, once it has it, checks
// the session that holds it at the same pace.
func (s *Store) holdLead(ctx context.Context, tried func()) error {
	conn, err := pgx.Connect(ctx, s.dsn)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		if s.leader.Load() {
			if _, err := conn.Exec(ctx, "SELECT 1"); err != nil {
				return err
			}
		} else {
			var held bool
			if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", leadLock).Scan(&held); err != nil {
				return err
			}
			s.leader.Store(held)
		}
		tried()
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

func (s *Store) Separator() string { return s.sep }

// rebind turns ? placeholders into $n for postgres.
func (s *Store) rebind(q string) string {
	if s.driver != Postgres {
		return q
	}
	var b strings.Builder
	n := 0
	for i := 0; i < len(q); i++ {
		if q[i] == '?' {
			n++
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(n))
			continue
		}
		b.WriteByte(q[i])
	}
	return b.String()
}

type querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// db wraps a connection or transaction with placeholder rebinding.
type db struct {
	q querier
	s *Store
}

func (d db) exec(ctx context.Context, q string, args ...any) (sql.Result, error) {
	return d.q.ExecContext(ctx, d.s.rebind(q), args...)
}

func (d db) query(ctx context.Context, q string, args ...any) (*sql.Rows, error) {
	return d.q.QueryContext(ctx, d.s.rebind(q), args...)
}

func (d db) row(ctx context.Context, q string, args ...any) *sql.Row {
	return d.q.QueryRowContext(ctx, d.s.rebind(q), args...)
}

func (s *Store) read() db { return db{q: s.rdb, s: s} }

// change says what a write did to an account, which decides how soon its
// snapshot is rewritten.
type change int

const (
	changeData      change = iota // messages and flags: covered by object metadata
	changeStructure               // folders, subscriptions, sieve scripts
)

// tx is a write transaction on one account.
type tx struct {
	db
	acct    string
	touched bool
}

func (s *Store) write(ctx context.Context, acct string, kind change, fn func(t *tx) error) error {
	sqltx, err := s.wdb.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	t := &tx{db: db{q: sqltx, s: s}, acct: acct}
	if s.driver == Postgres {
		// One writer per account at a time: UIDs and MODSEQs then follow commit
		// order, and transactions touching several mailboxes can't deadlock.
		if _, err := t.exec(ctx, `SELECT id FROM accounts WHERE id = ? FOR UPDATE`, acct); err != nil {
			sqltx.Rollback()
			return err
		}
	}
	if err := fn(t); err != nil {
		sqltx.Rollback()
		return err
	}
	now := s.now().Unix()
	q := `UPDATE accounts SET changed_at = ? WHERE id = ?`
	args := []any{now, acct}
	if kind == changeStructure {
		q = `UPDATE accounts SET changed_at = ?, structure_changed_at = ? WHERE id = ?`
		args = []any{now, now, acct}
	}
	if _, err := t.exec(ctx, q, args...); err != nil {
		sqltx.Rollback()
		return err
	}
	if s.driver == Postgres && t.touched {
		// delivered at commit, to every node listening
		if _, err := t.exec(ctx, `SELECT pg_notify('fubako', ?)`, acct); err != nil {
			sqltx.Rollback()
			return err
		}
	}
	if err := sqltx.Commit(); err != nil {
		return fmt.Errorf("%w: %w", ErrCommitUncertain, err)
	}
	if s.driver == SQLite && t.touched {
		s.publish(acct)
	}
	return nil
}

// Subscribe returns a channel that receives a value after any change to the
// account's mailboxes, from this node or (with postgres) any other.
func (s *Store) Subscribe(acct string) (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	s.subsMu.Lock()
	if s.subs[acct] == nil {
		s.subs[acct] = map[chan struct{}]struct{}{}
	}
	s.subs[acct][ch] = struct{}{}
	s.subsMu.Unlock()
	return ch, func() {
		s.subsMu.Lock()
		delete(s.subs[acct], ch)
		if len(s.subs[acct]) == 0 {
			delete(s.subs, acct)
		}
		s.subsMu.Unlock()
	}
}

func (s *Store) publish(acct string) {
	s.subsMu.Lock()
	defer s.subsMu.Unlock()
	for ch := range s.subs[acct] {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (s *Store) publishAll() {
	s.subsMu.Lock()
	accts := make([]string, 0, len(s.subs))
	for a := range s.subs {
		accts = append(accts, a)
	}
	s.subsMu.Unlock()
	for _, a := range accts {
		s.publish(a)
	}
}

func (s *Store) listen(ctx context.Context, dsn string) {
	defer close(s.listenDone)
	for ctx.Err() == nil {
		err := s.listenOnce(ctx, dsn)
		if ctx.Err() != nil {
			return
		}
		slog.Error("store: postgres LISTEN failed, retrying", "err", err)
		// Sessions re-read their mailboxes, since notifications may have been missed.
		s.publishAll()
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
		}
	}
}

func (s *Store) listenOnce(ctx context.Context, dsn string) error {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	if _, err := conn.Exec(ctx, "LISTEN fubako"); err != nil {
		return err
	}
	s.publishAll()
	for {
		n, err := conn.WaitForNotification(ctx)
		if err != nil {
			return err
		}
		s.publish(n.Payload)
	}
}

func newID() string { return uuid.Must(uuid.NewV7()).String() }

func notFound(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	return err
}
