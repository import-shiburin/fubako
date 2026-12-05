package store

import (
	"context"
	"database/sql"
	"errors"
)

var ErrActive = errors.New("script is active")

type Script struct {
	Name    string
	Content []byte
	Active  bool
}

func (s *Store) Scripts(ctx context.Context, acct string) ([]Script, error) {
	rows, err := s.read().query(ctx, `SELECT name, active FROM sieve_scripts WHERE account_id = ? ORDER BY name`, acct)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Script
	for rows.Next() {
		var sc Script
		if err := rows.Scan(&sc.Name, &sc.Active); err != nil {
			return nil, err
		}
		out = append(out, sc)
	}
	return out, rows.Err()
}

func (s *Store) Script(ctx context.Context, acct, name string) (*Script, error) {
	sc := Script{Name: name}
	err := s.read().row(ctx, `SELECT content, active FROM sieve_scripts WHERE account_id = ? AND name = ?`, acct, name).Scan(&sc.Content, &sc.Active)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return &sc, err
}

// ActiveScript returns the active script, or nil if none is active.
func (s *Store) ActiveScript(ctx context.Context, acct string) (*Script, error) {
	sc := Script{Active: true}
	err := s.read().row(ctx, `SELECT name, content FROM sieve_scripts WHERE account_id = ? AND active = ?`, acct, true).Scan(&sc.Name, &sc.Content)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return &sc, err
}

func (s *Store) PutScript(ctx context.Context, acct, name string, content []byte) error {
	return s.write(ctx, acct, changeStructure, func(t *tx) error {
		_, err := t.exec(ctx, `INSERT INTO sieve_scripts (account_id, name, content, active) VALUES (?, ?, ?, ?)
			ON CONFLICT (account_id, name) DO UPDATE SET content = excluded.content`, acct, name, content, false)
		return err
	})
}

// SetActive activates name, or deactivates every script if name is "".
func (s *Store) SetActive(ctx context.Context, acct, name string) error {
	return s.write(ctx, acct, changeStructure, func(t *tx) error {
		if name != "" {
			var n int
			if err := t.row(ctx, `SELECT COUNT(*) FROM sieve_scripts WHERE account_id = ? AND name = ?`, acct, name).Scan(&n); err != nil {
				return err
			}
			if n == 0 {
				return ErrNotFound
			}
		}
		if _, err := t.exec(ctx, `UPDATE sieve_scripts SET active = ? WHERE account_id = ?`, false, acct); err != nil {
			return err
		}
		if name == "" {
			return nil
		}
		_, err := t.exec(ctx, `UPDATE sieve_scripts SET active = ? WHERE account_id = ? AND name = ?`, true, acct, name)
		return err
	})
}

func (s *Store) DeleteScript(ctx context.Context, acct, name string) error {
	return s.write(ctx, acct, changeStructure, func(t *tx) error {
		var active bool
		err := t.row(ctx, `SELECT active FROM sieve_scripts WHERE account_id = ? AND name = ?`, acct, name).Scan(&active)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if active {
			return ErrActive
		}
		_, err = t.exec(ctx, `DELETE FROM sieve_scripts WHERE account_id = ? AND name = ?`, acct, name)
		return err
	})
}

func (s *Store) RenameScript(ctx context.Context, acct, oldName, newName string) error {
	return s.write(ctx, acct, changeStructure, func(t *tx) error {
		var n int
		if err := t.row(ctx, `SELECT COUNT(*) FROM sieve_scripts WHERE account_id = ? AND name = ?`, acct, newName).Scan(&n); err != nil {
			return err
		}
		if n > 0 {
			return ErrExists
		}
		res, err := t.exec(ctx, `UPDATE sieve_scripts SET name = ? WHERE account_id = ? AND name = ?`, newName, acct, oldName)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrNotFound
		}
		return nil
	})
}
