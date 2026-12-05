package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

type OutboxItem struct {
	ID       string
	Account  string
	Op       string
	BlobKey  string
	Meta     *ObjectMeta
	Attempts int
}

func (o OutboxItem) Delete() bool { return o.Op == opDelete }

func (s *Store) DueOutbox(ctx context.Context, limit int) ([]OutboxItem, error) {
	rows, err := s.read().query(ctx, `SELECT id, account_id, op, blob_key, meta, attempts FROM outbox WHERE due_at <= ? ORDER BY id LIMIT ?`,
		s.now().Unix(), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OutboxItem
	for rows.Next() {
		var o OutboxItem
		var meta string
		if err := rows.Scan(&o.ID, &o.Account, &o.Op, &o.BlobKey, &meta, &o.Attempts); err != nil {
			return nil, err
		}
		if meta != "" {
			o.Meta = &ObjectMeta{}
			if err := json.Unmarshal([]byte(meta), o.Meta); err != nil {
				return nil, err
			}
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

func (s *Store) OutboxDone(ctx context.Context, id string) error {
	_, err := s.wdb.ExecContext(ctx, s.rebind(`DELETE FROM outbox WHERE id = ?`), id)
	return err
}

func (s *Store) OutboxRetry(ctx context.Context, id string, delay time.Duration) error {
	_, err := s.wdb.ExecContext(ctx, s.rebind(`UPDATE outbox SET attempts = attempts + 1, due_at = ? WHERE id = ?`),
		s.now().Add(delay).Unix(), id)
	return err
}

// Accounts lists the accounts with data in this shard.
func (s *Store) Accounts(ctx context.Context) ([]string, error) {
	rows, err := s.read().query(ctx, `SELECT id FROM accounts ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var a string
		if err := rows.Scan(&a); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// Fresh reports whether the database has never held the account's data: no
// messages, and no snapshot was ever taken from it.
func (s *Store) Fresh(ctx context.Context, acct string) (bool, error) {
	var snapshotAt int64
	err := s.read().row(ctx, `SELECT snapshot_at FROM accounts WHERE id = ?`, acct).Scan(&snapshotAt)
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	if err != nil || snapshotAt != 0 {
		return false, err
	}
	var has bool
	err = s.read().row(ctx, `SELECT EXISTS (SELECT 1 FROM messages WHERE account_id = ?)`, acct).Scan(&has)
	return !has, err
}

// SnapshotDue lists accounts whose snapshot is stale: folders or scripts
// changed at least settle ago, or anything changed and the snapshot is older
// than interval.
func (s *Store) SnapshotDue(ctx context.Context, settle, interval time.Duration) ([]string, error) {
	now := s.now()
	rows, err := s.read().query(ctx, `SELECT id FROM accounts
		WHERE (snapshot_at < structure_changed_at AND structure_changed_at <= ?)
		   OR (snapshot_at < changed_at AND snapshot_at <= ?)`, now.Add(-settle).Unix(), now.Add(-interval).Unix())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var a string
		if err := rows.Scan(&a); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// MarkSnapshot records a snapshot taken from the state as of at.
func (s *Store) MarkSnapshot(ctx context.Context, acct string, at time.Time) error {
	_, err := s.wdb.ExecContext(ctx, s.rebind(`UPDATE accounts SET snapshot_at = ? WHERE id = ?`), at.Unix(), acct)
	return err
}

type DumpMessage struct {
	Mailbox      string
	UID          uint32
	BlobKey      string
	Flags        []string
	InternalDate time.Time
}

// Dump reads an account's folders, subscriptions, messages and scripts from
// one consistent view of the database.
func (s *Store) Dump(ctx context.Context, acct string, box func(*Mailbox) error, sub func(string) error, msg func(DumpMessage) error, script func(Script) error) error {
	opts := &sql.TxOptions{ReadOnly: true}
	if s.driver == Postgres {
		opts.Isolation = sql.LevelRepeatableRead
	} else {
		opts = nil
	}
	sqltx, err := s.rdb.BeginTx(ctx, opts)
	if err != nil {
		return err
	}
	defer sqltx.Rollback()
	t := &tx{db: db{q: sqltx, s: s}, acct: acct}
	boxes, err := t.mailboxes(ctx)
	if err != nil {
		return err
	}
	for _, m := range boxes {
		if err := box(m); err != nil {
			return err
		}
	}
	subs, err := t.subscriptions(ctx)
	if err != nil {
		return err
	}
	for _, n := range subs {
		if err := sub(n); err != nil {
			return err
		}
	}
	rows, err := t.query(ctx, `SELECT mailbox_id, uid, blob_key, flags, internal_date FROM messages WHERE account_id = ? ORDER BY mailbox_id, uid`, acct)
	if err != nil {
		return err
	}
	for rows.Next() {
		var m DumpMessage
		var flags string
		var date int64
		if err := rows.Scan(&m.Mailbox, &m.UID, &m.BlobKey, &flags, &date); err != nil {
			rows.Close()
			return err
		}
		m.Flags, m.InternalDate = splitFlags(flags), time.Unix(date, 0)
		if err := msg(m); err != nil {
			rows.Close()
			return err
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	rows, err = t.query(ctx, `SELECT name, content, active FROM sieve_scripts WHERE account_id = ? ORDER BY name`, acct)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var sc Script
		if err := rows.Scan(&sc.Name, &sc.Content, &sc.Active); err != nil {
			return err
		}
		if err := script(sc); err != nil {
			return err
		}
	}
	return rows.Err()
}

// ReferencedBlobs returns the blob keys the account's rows or pending object
// work still refer to.
func (s *Store) ReferencedBlobs(ctx context.Context, acct string) (map[string]bool, error) {
	out := map[string]bool{}
	for _, q := range []string{
		`SELECT blob_key FROM messages WHERE account_id = ?`,
		`SELECT blob_key FROM outbox WHERE account_id = ?`,
	} {
		rows, err := s.read().query(ctx, q, acct)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var k string
			if err := rows.Scan(&k); err != nil {
				rows.Close()
				return nil, err
			}
			out[k] = true
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// PruneExpunged forgets tombstones older than keep. Sessions idle longer than
// that resynchronize by reselecting.
func (s *Store) PruneExpunged(ctx context.Context, keep time.Duration) error {
	_, err := s.wdb.ExecContext(ctx, s.rebind(`DELETE FROM expunged WHERE expunged_at < ?`), s.now().Add(-keep).Unix())
	return err
}
