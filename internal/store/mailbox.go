package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
)

const Inbox = "INBOX"

type Mailbox struct {
	ID            string
	Name          string
	UIDValidity   uint32
	UIDNext       uint32
	HighestModSeq uint64
	SpecialUse    string
	// Virtual holds the rule fingerprint of a virtual mailbox, "" for a real one.
	Virtual string
	// ImportUIDNext is UIDNEXT as import-maildir last left it, 0 if never imported.
	ImportUIDNext uint32
}

// VirtualRule defines a mailbox that shows messages from the account's other
// mailboxes, like a Dovecot virtual mailbox.
type VirtualRule struct {
	Name       string
	SpecialUse string
	// Match is "all" or "flagged".
	Match string
	// Exclude holds mailbox patterns with IMAP LIST wildcards: * matches
	// anything, % anything but the hierarchy separator.
	Exclude []string
}

func (r VirtualRule) fingerprint() string {
	return r.Match + ":" + strings.Join(r.Exclude, "|")
}

func (r VirtualRule) includes(name, sep string) bool {
	for _, p := range r.Exclude {
		if MatchPattern(p, name, sep) {
			return false
		}
	}
	return true
}

// MatchPattern matches a mailbox name against an IMAP LIST pattern (RFC 9051
// §6.3.9): * matches anything, % anything but the hierarchy separator, which
// is one byte.
func MatchPattern(pattern, name, sep string) bool {
	// ok[j]: the pattern so far matches name[:j]
	ok := make([]bool, len(name)+1)
	ok[0] = true
	next := make([]bool, len(name)+1)
	for i := 0; i < len(pattern); i++ {
		reach := false
		for j := 0; j <= len(name); j++ {
			switch pattern[i] {
			case '*':
				reach = reach || ok[j]
				next[j] = reach
			case '%':
				if j > 0 && name[j-1] == sep[0] {
					reach = false
				}
				reach = reach || ok[j]
				next[j] = reach
			default:
				next[j] = j > 0 && ok[j-1] && name[j-1] == pattern[i]
			}
		}
		ok, next = next, ok
	}
	return ok[len(name)]
}

// CanonicalName maps any capitalization of INBOX to INBOX.
func CanonicalName(name, sep string) string {
	if strings.EqualFold(name, Inbox) {
		return Inbox
	}
	if len(name) > len(Inbox) && strings.EqualFold(name[:len(Inbox)], Inbox) && name[len(Inbox):len(Inbox)+len(sep)] == sep {
		return Inbox + name[len(Inbox):]
	}
	return name
}

const mailboxColumns = `id, name, uid_validity, uid_next, highest_modseq, special_use, virtual, import_uid_next`

func scanMailbox(row interface{ Scan(...any) error }) (*Mailbox, error) {
	var m Mailbox
	err := row.Scan(&m.ID, &m.Name, &m.UIDValidity, &m.UIDNext, &m.HighestModSeq, &m.SpecialUse, &m.Virtual, &m.ImportUIDNext)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return &m, err
}

// DefaultMailbox is a mailbox every account gets.
type DefaultMailbox struct {
	Name       string
	SpecialUse string
}

// EnsureAccount creates the account, its default mailboxes and its virtual
// mailboxes, subscribing the ones it creates like Dovecot's auto = subscribe,
// and rebuilds a virtual mailbox whose rule changed.
func (s *Store) EnsureAccount(ctx context.Context, acct string, defaults []DefaultMailbox) error {
	if _, err := s.wdb.ExecContext(ctx, s.rebind(`INSERT INTO accounts (id) VALUES (?) ON CONFLICT DO NOTHING`), acct); err != nil {
		return err
	}
	return s.write(ctx, acct, changeStructure, func(t *tx) error {
		existing, err := t.mailboxes(ctx)
		if err != nil {
			return err
		}
		byName := map[string]*Mailbox{}
		for _, m := range existing {
			byName[m.Name] = m
		}
		want := append([]DefaultMailbox{{Name: Inbox}}, defaults...)
		for _, d := range want {
			m := byName[d.Name]
			if m == nil {
				if _, err := t.createMailbox(ctx, d.Name, d.SpecialUse, ""); err != nil {
					return err
				}
				if err := t.subscribe(ctx, d.Name); err != nil {
					return err
				}
				continue
			}
			if d.SpecialUse != "" && m.SpecialUse != d.SpecialUse {
				if _, err := t.exec(ctx, `UPDATE mailboxes SET special_use = ? WHERE account_id = ? AND id = ?`, d.SpecialUse, acct, m.ID); err != nil {
					return err
				}
			}
		}

		configured := map[string]bool{}
		for _, r := range s.rules {
			configured[r.Name] = true
			m := byName[r.Name]
			if m != nil && m.Virtual == "" {
				return fmt.Errorf("virtual mailbox %s: a real mailbox has that name; rename one of them", r.Name)
			}
			if m != nil && m.Virtual == r.fingerprint() {
				continue
			}
			if m != nil {
				// Membership changes wholesale, so its UIDs start over.
				if err := t.dropMailbox(ctx, m); err != nil {
					return err
				}
			}
			id, err := t.createMailbox(ctx, r.Name, r.SpecialUse, r.fingerprint())
			if err != nil {
				return err
			}
			if err := t.populateVirtual(ctx, r, id); err != nil {
				return err
			}
			if m == nil {
				if err := t.subscribe(ctx, r.Name); err != nil {
					return err
				}
			}
		}
		for _, m := range existing {
			if m.Virtual != "" && !configured[m.Name] {
				if err := t.dropMailbox(ctx, m); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (t *tx) mailboxes(ctx context.Context) ([]*Mailbox, error) {
	rows, err := t.query(ctx, `SELECT `+mailboxColumns+` FROM mailboxes WHERE account_id = ? ORDER BY name`, t.acct)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Mailbox
	for rows.Next() {
		m, err := scanMailbox(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func (s *Store) Mailboxes(ctx context.Context, acct string) ([]*Mailbox, error) {
	t := &tx{db: s.read(), acct: acct}
	return t.mailboxes(ctx)
}

func (s *Store) MailboxByName(ctx context.Context, acct, name string) (*Mailbox, error) {
	return scanMailbox(s.read().row(ctx, `SELECT `+mailboxColumns+` FROM mailboxes WHERE account_id = ? AND name = ?`,
		acct, CanonicalName(name, s.sep)))
}

func (s *Store) MailboxByID(ctx context.Context, acct, id string) (*Mailbox, error) {
	return scanMailbox(s.read().row(ctx, `SELECT `+mailboxColumns+` FROM mailboxes WHERE account_id = ? AND id = ?`, acct, id))
}

func (t *tx) mailboxByName(ctx context.Context, name string) (*Mailbox, error) {
	return scanMailbox(t.row(ctx, `SELECT `+mailboxColumns+` FROM mailboxes WHERE account_id = ? AND name = ?`, t.acct, name))
}

func (t *tx) mailboxByID(ctx context.Context, id string) (*Mailbox, error) {
	return scanMailbox(t.row(ctx, `SELECT `+mailboxColumns+` FROM mailboxes WHERE account_id = ? AND id = ?`, t.acct, id))
}

// nextUIDValidity hands out increasing values even when mailboxes are
// recreated within the same second.
func (t *tx) nextUIDValidity(ctx context.Context) (uint32, error) {
	var last uint32
	if err := t.row(ctx, `SELECT last_uid_validity FROM accounts WHERE id = ?`, t.acct).Scan(&last); err != nil {
		return 0, err
	}
	v := max(uint32(t.s.now().Unix()), last+1)
	if _, err := t.exec(ctx, `UPDATE accounts SET last_uid_validity = ? WHERE id = ?`, v, t.acct); err != nil {
		return 0, err
	}
	return v, nil
}

func (t *tx) createMailbox(ctx context.Context, name, specialUse, virtual string) (string, error) {
	v, err := t.nextUIDValidity(ctx)
	if err != nil {
		return "", err
	}
	id := newID()
	_, err = t.exec(ctx, `INSERT INTO mailboxes (account_id, id, name, uid_validity, special_use, virtual)
		VALUES (?, ?, ?, ?, ?, ?)`, t.acct, id, name, v, specialUse, virtual)
	if err != nil {
		return "", err
	}
	t.touched = true
	return id, nil
}

func (s *Store) validName(name string) error {
	if name == "" || strings.HasPrefix(name, s.sep) || strings.HasSuffix(name, s.sep) ||
		strings.Contains(name, s.sep+s.sep) || strings.ContainsAny(name, "*%\r\n\x00") {
		return fmt.Errorf("%w %q", ErrInvalidName, name)
	}
	return nil
}

// CreateMailbox creates name and any missing parents, and subscribes name if
// subscribe is set.
func (s *Store) CreateMailbox(ctx context.Context, acct, name, specialUse string, subscribe bool) error {
	name = CanonicalName(name, s.sep)
	if err := s.validName(name); err != nil {
		return err
	}
	return s.write(ctx, acct, changeStructure, func(t *tx) error {
		if _, err := t.mailboxByName(ctx, name); err == nil {
			return ErrExists
		} else if !errors.Is(err, ErrNotFound) {
			return err
		}
		parts := strings.Split(name, s.sep)
		for i := 1; i <= len(parts); i++ {
			n := strings.Join(parts[:i], s.sep)
			if _, err := t.mailboxByName(ctx, n); err == nil {
				continue
			} else if !errors.Is(err, ErrNotFound) {
				return err
			}
			use := ""
			if i == len(parts) {
				use = specialUse
			}
			if _, err := t.createMailbox(ctx, n, use, ""); err != nil {
				return err
			}
		}
		if subscribe {
			return t.subscribe(ctx, name)
		}
		return nil
	})
}

// ImportMailbox creates a mailbox with the identity it had elsewhere, or
// returns it if it already exists with that identity. A zero UIDValidity
// keeps the existing one or assigns a new one.
func (s *Store) ImportMailbox(ctx context.Context, acct string, want Mailbox) (*Mailbox, error) {
	want.Name = CanonicalName(want.Name, s.sep)
	if err := s.validName(want.Name); err != nil {
		return nil, err
	}
	var out *Mailbox
	err := s.write(ctx, acct, changeStructure, func(t *tx) error {
		m, err := t.mailboxByName(ctx, want.Name)
		if err == nil && want.UIDValidity == 0 {
			want.UIDValidity = m.UIDValidity
		}
		if err != nil && errors.Is(err, ErrNotFound) && want.UIDValidity == 0 {
			if want.UIDValidity, err = t.nextUIDValidity(ctx); err != nil {
				return err
			}
			err = ErrNotFound
		}
		if err == nil {
			if m.UIDValidity == want.UIDValidity && (want.ID == "" || m.ID == want.ID) {
				out = m
				return nil
			}
			// a default mailbox nothing was ever saved to takes the imported identity
			if m.Virtual != "" || m.UIDNext != 1 {
				return fmt.Errorf("mailbox %s exists with another identity", want.Name)
			}
			if want.ID == "" {
				want.ID = m.ID
			}
			if want.SpecialUse == "" {
				want.SpecialUse = m.SpecialUse
			}
			if _, err := t.exec(ctx, `DELETE FROM expunged WHERE account_id = ? AND mailbox_id = ?`, t.acct, m.ID); err != nil {
				return err
			}
			if _, err := t.exec(ctx, `UPDATE mailboxes SET id = ?, uid_validity = ?, uid_next = ?, special_use = ?
				WHERE account_id = ? AND id = ?`, want.ID, want.UIDValidity, max(want.UIDNext, 1), want.SpecialUse, t.acct, m.ID); err != nil {
				return err
			}
		} else if !errors.Is(err, ErrNotFound) {
			return err
		} else {
			if want.ID == "" {
				want.ID = newID()
			}
			if _, err := t.exec(ctx, `INSERT INTO mailboxes (account_id, id, name, uid_validity, uid_next, special_use)
				VALUES (?, ?, ?, ?, ?, ?)`, t.acct, want.ID, want.Name, want.UIDValidity, max(want.UIDNext, 1), want.SpecialUse); err != nil {
				return err
			}
		}
		if _, err := t.exec(ctx, `UPDATE accounts SET last_uid_validity = ? WHERE id = ? AND last_uid_validity < ?`,
			want.UIDValidity, t.acct, want.UIDValidity); err != nil {
			return err
		}
		t.touched = true
		out, err = t.mailboxByID(ctx, want.ID)
		return err
	})
	return out, err
}

// ImportDone records that an import synced a mailbox: UIDNEXT moves up to the
// source's next UID, and a later import may continue from there.
func (s *Store) ImportDone(ctx context.Context, acct, mailboxID string, uidNext uint32) error {
	return s.write(ctx, acct, changeData, func(t *tx) error {
		m, err := t.mailboxByID(ctx, mailboxID)
		if err != nil {
			return err
		}
		next := max(m.UIDNext, uidNext)
		_, err = t.exec(ctx, `UPDATE mailboxes SET uid_next = ?, import_uid_next = ? WHERE account_id = ? AND id = ?`, next, next, t.acct, m.ID)
		return err
	})
}

func (s *Store) DeleteMailbox(ctx context.Context, acct, name string) error {
	name = CanonicalName(name, s.sep)
	if name == Inbox {
		return ErrInboxProtect
	}
	return s.write(ctx, acct, changeStructure, func(t *tx) error {
		m, err := t.mailboxByName(ctx, name)
		if err != nil {
			return err
		}
		if m.Virtual != "" {
			return ErrVirtual
		}
		var children int
		if err := t.row(ctx, `SELECT COUNT(*) FROM mailboxes WHERE account_id = ? AND name LIKE ? ESCAPE '\'`,
			t.acct, likePrefix(name+s.sep)).Scan(&children); err != nil {
			return err
		}
		if children > 0 {
			return ErrHasChildren
		}
		return t.dropMailbox(ctx, m)
	})
}

// dropMailbox removes a mailbox with its messages and tombstones.
func (t *tx) dropMailbox(ctx context.Context, m *Mailbox) error {
	if m.Virtual == "" {
		uids, err := t.allUIDs(ctx, m.ID)
		if err != nil {
			return err
		}
		if _, err := t.expungeReal(ctx, m, uids); err != nil {
			return err
		}
	} else {
		if _, err := t.exec(ctx, `DELETE FROM virtual_members WHERE account_id = ? AND mailbox_id = ?`, t.acct, m.ID); err != nil {
			return err
		}
	}
	for _, q := range []string{
		`DELETE FROM expunged WHERE account_id = ? AND mailbox_id = ?`,
		`DELETE FROM mailboxes WHERE account_id = ? AND id = ?`,
	} {
		if _, err := t.exec(ctx, q, t.acct, m.ID); err != nil {
			return err
		}
	}
	t.touched = true
	return nil
}

// RenameMailbox renames a mailbox with its children. Renaming INBOX moves its
// messages into a new mailbox and leaves INBOX empty (RFC 9051 §6.3.6).
func (s *Store) RenameMailbox(ctx context.Context, acct, oldName, newName string) error {
	oldName, newName = CanonicalName(oldName, s.sep), CanonicalName(newName, s.sep)
	if err := s.validName(newName); err != nil {
		return err
	}
	return s.write(ctx, acct, changeStructure, func(t *tx) error {
		src, err := t.mailboxByName(ctx, oldName)
		if err != nil {
			return err
		}
		if src.Virtual != "" {
			return ErrVirtual
		}
		if _, err := t.mailboxByName(ctx, newName); err == nil {
			return ErrExists
		} else if !errors.Is(err, ErrNotFound) {
			return err
		}
		if oldName == Inbox {
			id, err := t.createMailbox(ctx, newName, "", "")
			if err != nil {
				return err
			}
			dst, err := t.mailboxByID(ctx, id)
			if err != nil {
				return err
			}
			uids, err := t.allUIDs(ctx, src.ID)
			if err != nil {
				return err
			}
			_, _, err = t.move(ctx, src, uids, dst)
			return err
		}

		all, err := t.mailboxes(ctx)
		if err != nil {
			return err
		}
		// Object metadata keeps the old name; the snapshot written right after
		// this carries the new one, and later saves into the mailbox do too.
		for _, m := range all {
			if m.Name == oldName || strings.HasPrefix(m.Name, oldName+s.sep) {
				n := newName + m.Name[len(oldName):]
				if _, err := t.exec(ctx, `UPDATE mailboxes SET name = ? WHERE account_id = ? AND id = ?`, n, t.acct, m.ID); err != nil {
					return err
				}
				before := m.Name
				m.Name = n
				if err := t.reconsiderVirtual(ctx, m, before); err != nil {
					return err
				}
			}
		}
		t.touched = true
		return nil
	})
}

// SetSubscribed subscribes or unsubscribes a name, which needn't be a mailbox.
func (s *Store) SetSubscribed(ctx context.Context, acct, name string, on bool) error {
	name = CanonicalName(name, s.sep)
	if on {
		if err := s.validName(name); err != nil {
			return err
		}
	}
	return s.write(ctx, acct, changeStructure, func(t *tx) error {
		if on {
			return t.subscribe(ctx, name)
		}
		_, err := t.exec(ctx, `DELETE FROM subscriptions WHERE account_id = ? AND name = ?`, t.acct, name)
		return err
	})
}

// ReplaceSubscriptions makes names the account's only subscriptions.
func (s *Store) ReplaceSubscriptions(ctx context.Context, acct string, names []string) error {
	return s.write(ctx, acct, changeStructure, func(t *tx) error {
		if _, err := t.exec(ctx, `DELETE FROM subscriptions WHERE account_id = ?`, t.acct); err != nil {
			return err
		}
		for _, n := range names {
			if err := t.subscribe(ctx, n); err != nil {
				return err
			}
		}
		return nil
	})
}

func (t *tx) subscribe(ctx context.Context, name string) error {
	_, err := t.exec(ctx, `INSERT INTO subscriptions (account_id, name) VALUES (?, ?) ON CONFLICT DO NOTHING`, t.acct, name)
	return err
}

// Subscriptions returns the account's subscribed names in order.
func (s *Store) Subscriptions(ctx context.Context, acct string) ([]string, error) {
	t := &tx{db: s.read(), acct: acct}
	return t.subscriptions(ctx)
}

func (t *tx) subscriptions(ctx context.Context) ([]string, error) {
	rows, err := t.query(ctx, `SELECT name FROM subscriptions WHERE account_id = ? ORDER BY name`, t.acct)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

// Counts are the STATUS numbers of a mailbox.
type Counts struct {
	Messages uint32
	Unseen   uint32
	Deleted  uint32
	Size     int64
}

func (s *Store) Counts(ctx context.Context, acct string, m *Mailbox) (Counts, error) {
	var c Counts
	var unseen, deleted, size sql.NullInt64
	q := `SELECT COUNT(*), SUM(CASE WHEN ` + s.contains("m.flags") + ` THEN 0 ELSE 1 END),
		SUM(CASE WHEN ` + s.contains("m.flags") + ` THEN 1 ELSE 0 END), SUM(m.size) `
	if m.Virtual == "" {
		q += `FROM messages m WHERE m.account_id = ? AND m.mailbox_id = ?`
	} else {
		q += `FROM virtual_members v JOIN messages m
			  ON m.account_id = v.account_id AND m.mailbox_id = v.src_mailbox_id AND m.uid = v.src_uid
			WHERE v.account_id = ? AND v.mailbox_id = ?`
	}
	if err := s.read().row(ctx, q, FlagSeen, FlagDeleted, acct, m.ID).Scan(&c.Messages, &unseen, &deleted, &size); err != nil {
		return c, err
	}
	c.Unseen, c.Deleted, c.Size = uint32(unseen.Int64), uint32(deleted.Int64), size.Int64
	return c, nil
}

// FirstUnseen returns the lowest UID without \Seen, 0 if there is none.
func (s *Store) FirstUnseen(ctx context.Context, acct string, m *Mailbox) (uint32, error) {
	q := `SELECT MIN(m.uid) FROM messages m WHERE m.account_id = ? AND m.mailbox_id = ? AND NOT ` + s.contains("m.flags")
	if m.Virtual != "" {
		q = `SELECT MIN(v.uid) FROM virtual_members v JOIN messages m
			  ON m.account_id = v.account_id AND m.mailbox_id = v.src_mailbox_id AND m.uid = v.src_uid
			WHERE v.account_id = ? AND v.mailbox_id = ? AND NOT ` + s.contains("m.flags")
	}
	var uid sql.NullInt64
	err := s.read().row(ctx, q, acct, m.ID, FlagSeen).Scan(&uid)
	return uint32(uid.Int64), err
}

// contains is a SQL condition testing whether column holds the flag bound
// to its ?.
func (s *Store) contains(column string) string {
	if s.driver == Postgres {
		return "strpos(" + column + ", ?) > 0"
	}
	return "instr(" + column + ", ?) > 0"
}

func likePrefix(p string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return r.Replace(p) + "%"
}

func sortedUnique(uids []uint32) []uint32 {
	sort.Slice(uids, func(i, j int) bool { return uids[i] < uids[j] })
	out := uids[:0]
	for i, u := range uids {
		if i == 0 || u != uids[i-1] {
			out = append(out, u)
		}
	}
	return out
}
