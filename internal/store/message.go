package store

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
)

type Message struct {
	UID           uint32
	BlobKey       string
	ModSeq        uint64
	Flags         []string
	InternalDate  time.Time
	SavedAt       time.Time
	Size          int64
	Header        []byte
	BodyStructure []byte
	// SrcMailbox and SrcUID identify the real message behind a virtual one.
	SrcMailbox string
	SrcUID     uint32
}

type NewMessage struct {
	// UID is set by imports that keep the source's UIDs; 0 assigns the next one.
	UID           uint32
	BlobKey       string
	Flags         []string
	InternalDate  time.Time
	Size          int64
	Header        []byte
	BodyStructure []byte
	Text          string
	// CopyTextFrom names the blob whose search text a copy reuses.
	CopyTextFrom string
}

// ObjectMeta is what the object store records about where a message lives.
type ObjectMeta struct {
	Mailbox      string    `json:"mailbox"`
	MailboxName  string    `json:"mailbox_name"`
	InternalDate time.Time `json:"internal_date"`
}

const chunk = 500

func inList(n int) string {
	return "(" + strings.TrimSuffix(strings.Repeat("?,", n), ",") + ")"
}

func uidArgs(prefix []any, uids []uint32) []any {
	args := append([]any{}, prefix...)
	for _, u := range uids {
		args = append(args, u)
	}
	return args
}

func chunks(uids []uint32, fn func([]uint32) error) error {
	for len(uids) > 0 {
		n := min(len(uids), chunk)
		if err := fn(uids[:n]); err != nil {
			return err
		}
		uids = uids[n:]
	}
	return nil
}

func (t *tx) allUIDs(ctx context.Context, mailboxID string) ([]uint32, error) {
	return collectUIDs(t.query(ctx, `SELECT uid FROM messages WHERE account_id = ? AND mailbox_id = ? ORDER BY uid`, t.acct, mailboxID))
}

func collectUIDs(rows interface {
	Next() bool
	Scan(...any) error
	Err() error
	Close() error
}, err error) ([]uint32, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []uint32
	for rows.Next() {
		var u uint32
		if err := rows.Scan(&u); err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	return out, rows.Err()
}

// bump advances a mailbox's MODSEQ and returns the new value.
func (t *tx) bump(ctx context.Context, mailboxID string) (uint64, error) {
	var modseq uint64
	err := t.row(ctx, `UPDATE mailboxes SET highest_modseq = highest_modseq + 1 WHERE account_id = ? AND id = ? RETURNING highest_modseq`,
		t.acct, mailboxID).Scan(&modseq)
	return modseq, err
}

// allocate reserves n UIDs and a MODSEQ in one statement; the row lock it
// takes keeps UIDs in commit order.
func (t *tx) allocate(ctx context.Context, mailboxID string, n int) (uint32, uint64, error) {
	var next uint32
	var modseq uint64
	err := t.row(ctx, `UPDATE mailboxes SET uid_next = uid_next + ?, highest_modseq = highest_modseq + 1
		WHERE account_id = ? AND id = ? RETURNING uid_next, highest_modseq`, n, t.acct, mailboxID).Scan(&next, &modseq)
	return next - uint32(n), modseq, err
}

// Insert adds messages whose blobs are already stored and returns their UIDs.
func (s *Store) Insert(ctx context.Context, acct, mailboxID string, msgs []NewMessage) ([]uint32, uint32, error) {
	var uids []uint32
	var validity uint32
	err := s.write(ctx, acct, changeData, func(t *tx) error {
		m, err := t.mailboxByID(ctx, mailboxID)
		if err != nil {
			return err
		}
		if m.Virtual != "" {
			return ErrVirtual
		}
		validity = m.UIDValidity
		uids, err = t.insert(ctx, m, msgs)
		return err
	})
	return uids, validity, err
}

// Placement is a message to insert into a mailbox.
type Placement struct {
	MailboxID string
	Message   NewMessage
}

// Placed is where a Placement landed.
type Placed struct {
	UID, UIDValidity uint32
}

// InsertEach inserts every placement in one transaction: all of them or none.
func (s *Store) InsertEach(ctx context.Context, acct string, ps []Placement) ([]Placed, error) {
	out := make([]Placed, len(ps))
	err := s.write(ctx, acct, changeData, func(t *tx) error {
		for i, p := range ps {
			m, err := t.mailboxByID(ctx, p.MailboxID)
			if err != nil {
				return err
			}
			if m.Virtual != "" {
				return ErrVirtual
			}
			uids, err := t.insert(ctx, m, []NewMessage{p.Message})
			if err != nil {
				return err
			}
			out[i] = Placed{UID: uids[0], UIDValidity: m.UIDValidity}
		}
		return nil
	})
	return out, err
}

func (t *tx) insert(ctx context.Context, m *Mailbox, msgs []NewMessage) ([]uint32, error) {
	if len(msgs) == 0 {
		return nil, nil
	}
	var first uint32
	var modseq uint64
	var err error
	if msgs[0].UID != 0 {
		top := uint32(0)
		for _, nm := range msgs {
			if nm.UID == 0 || nm.UID < m.UIDNext {
				return nil, fmt.Errorf("store: imported UID %d is not above UIDNEXT %d", nm.UID, m.UIDNext)
			}
			top = max(top, nm.UID)
		}
		// an import that stopped halfway may continue from here
		err = t.row(ctx, `UPDATE mailboxes SET uid_next = ?, import_uid_next = ?, highest_modseq = highest_modseq + 1
			WHERE account_id = ? AND id = ? RETURNING highest_modseq`, top+1, top+1, t.acct, m.ID).Scan(&modseq)
		m.UIDNext, m.ImportUIDNext = top+1, top+1
	} else {
		first, modseq, err = t.allocate(ctx, m.ID, len(msgs))
		m.UIDNext = first + uint32(len(msgs))
	}
	if err != nil {
		return nil, err
	}
	now := t.s.now().Unix()
	uids := make([]uint32, len(msgs))
	added := make([]member, len(msgs))
	for i, nm := range msgs {
		uid := nm.UID
		if uid == 0 {
			uid = first + uint32(i)
		}
		uids[i] = uid
		flags := CanonicalFlags(nm.Flags)
		added[i] = member{uid: uid, flags: flags, date: nm.InternalDate.Unix()}
		if _, err := t.exec(ctx, `INSERT INTO messages (account_id, mailbox_id, uid, blob_key, modseq, flags, internal_date, saved_at, size, header, body_structure)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			t.acct, m.ID, uid, nm.BlobKey, modseq, strings.Join(flags, " "), nm.InternalDate.Unix(), now, nm.Size, nm.Header, nm.BodyStructure); err != nil {
			return nil, err
		}
		switch {
		case nm.Text != "":
			_, err = t.exec(ctx, `INSERT INTO message_text (account_id, blob_key, body) VALUES (?, ?, ?)`, t.acct, nm.BlobKey, nm.Text)
		case nm.CopyTextFrom != "":
			_, err = t.exec(ctx, `INSERT INTO message_text (account_id, blob_key, body)
				SELECT account_id, ?, body FROM message_text WHERE account_id = ? AND blob_key = ?`, nm.BlobKey, t.acct, nm.CopyTextFrom)
		}
		if err != nil {
			return nil, err
		}
	}
	t.touched = true
	return uids, t.virtualInsert(ctx, m, added)
}

type FlagChange struct {
	UID    uint32
	Flags  []string
	ModSeq uint64
}

// UpdateFlags changes the flags of uids and returns the messages that changed.
func (s *Store) UpdateFlags(ctx context.Context, acct, mailboxID string, uids []uint32, op StoreOp, flags []string) ([]FlagChange, error) {
	var out []FlagChange
	err := s.write(ctx, acct, changeData, func(t *tx) error {
		m, err := t.mailboxByID(ctx, mailboxID)
		if err != nil {
			return err
		}
		if m.Virtual == "" {
			out, err = t.updateFlags(ctx, m, uids, op, flags)
			return err
		}
		groups, order, err := t.sources(ctx, m, uids)
		if err != nil {
			return err
		}
		for _, src := range order {
			sm, err := t.mailboxByID(ctx, src)
			if err != nil {
				return err
			}
			if _, err := t.updateFlags(ctx, sm, groups[src].srcUIDs, op, flags); err != nil {
				return err
			}
		}
		// report in the virtual mailbox's own UIDs and MODSEQs
		ms, err := t.messages(ctx, m, uids, FetchWhat{})
		if err != nil {
			return err
		}
		for _, msg := range ms {
			out = append(out, FlagChange{UID: msg.UID, Flags: msg.Flags, ModSeq: msg.ModSeq})
		}
		return nil
	})
	return out, err
}

type flagDelta struct {
	uid      uint32
	old, new []string
}

func (t *tx) updateFlags(ctx context.Context, m *Mailbox, uids []uint32, op StoreOp, flags []string) ([]FlagChange, error) {
	var deltas []flagDelta
	err := chunks(sortedUnique(append([]uint32{}, uids...)), func(c []uint32) error {
		rows, err := t.query(ctx, `SELECT uid, flags FROM messages WHERE account_id = ? AND mailbox_id = ? AND uid IN `+inList(len(c)),
			uidArgs([]any{t.acct, m.ID}, c)...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var uid uint32
			var f string
			if err := rows.Scan(&uid, &f); err != nil {
				return err
			}
			cur := splitFlags(f)
			next := applyFlags(cur, op, flags)
			if strings.Join(next, " ") != f {
				deltas = append(deltas, flagDelta{uid: uid, old: cur, new: next})
			}
		}
		return rows.Err()
	})
	if err != nil || len(deltas) == 0 {
		return nil, err
	}
	modseq, err := t.bump(ctx, m.ID)
	if err != nil {
		return nil, err
	}
	out := make([]FlagChange, len(deltas))
	for i, d := range deltas {
		if _, err := t.exec(ctx, `UPDATE messages SET flags = ?, modseq = ? WHERE account_id = ? AND mailbox_id = ? AND uid = ?`,
			strings.Join(d.new, " "), modseq, t.acct, m.ID, d.uid); err != nil {
			return nil, err
		}
		out[i] = FlagChange{UID: d.uid, Flags: d.new, ModSeq: modseq}
	}
	t.touched = true
	return out, t.virtualFlags(ctx, m, deltas)
}

// Expunge removes the messages flagged \Deleted, among uids if uids is not nil,
// and returns the UIDs removed from this mailbox.
func (s *Store) Expunge(ctx context.Context, acct, mailboxID string, uids []uint32) ([]uint32, error) {
	var out []uint32
	err := s.write(ctx, acct, changeData, func(t *tx) error {
		m, err := t.mailboxByID(ctx, mailboxID)
		if err != nil {
			return err
		}
		if uids == nil {
			if m.Virtual == "" {
				uids, err = t.allUIDs(ctx, m.ID)
			} else {
				uids, err = collectUIDs(t.query(ctx, `SELECT uid FROM virtual_members WHERE account_id = ? AND mailbox_id = ?`, t.acct, m.ID))
			}
			if err != nil {
				return err
			}
		}
		ms, err := t.messages(ctx, m, uids, FetchWhat{})
		if err != nil {
			return err
		}
		var deleted []uint32
		for _, msg := range ms {
			if HasFlag(msg.Flags, FlagDeleted) {
				deleted = append(deleted, msg.UID)
			}
		}
		if m.Virtual == "" {
			out, err = t.expungeReal(ctx, m, deleted)
			return err
		}
		groups, order, err := t.sources(ctx, m, deleted)
		if err != nil {
			return err
		}
		for _, src := range order {
			sm, err := t.mailboxByID(ctx, src)
			if err != nil {
				return err
			}
			if _, err := t.expungeReal(ctx, sm, groups[src].srcUIDs); err != nil {
				return err
			}
			out = append(out, groups[src].uids...)
		}
		sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
		return nil
	})
	return out, err
}

// ExpireBefore expunges a real mailbox's messages saved there before cutoff.
func (s *Store) ExpireBefore(ctx context.Context, acct, mailboxID string, cutoff time.Time) ([]uint32, error) {
	var out []uint32
	err := s.write(ctx, acct, changeData, func(t *tx) error {
		m, err := t.mailboxByID(ctx, mailboxID)
		if err != nil {
			return err
		}
		if m.Virtual != "" {
			return ErrVirtual
		}
		uids, err := collectUIDs(t.query(ctx, `SELECT uid FROM messages WHERE account_id = ? AND mailbox_id = ? AND saved_at < ?`,
			t.acct, m.ID, cutoff.Unix()))
		if err != nil {
			return err
		}
		out, err = t.expungeReal(ctx, m, uids)
		return err
	})
	return out, err
}

func (t *tx) expungeReal(ctx context.Context, m *Mailbox, uids []uint32) ([]uint32, error) {
	uids = sortedUnique(append([]uint32{}, uids...))
	if len(uids) == 0 {
		return nil, nil
	}
	modseq, err := t.bump(ctx, m.ID)
	if err != nil {
		return nil, err
	}
	now := t.s.now()
	var gone []uint32
	err = chunks(uids, func(c []uint32) error {
		rows, err := t.query(ctx, `SELECT uid, blob_key FROM messages WHERE account_id = ? AND mailbox_id = ? AND uid IN `+inList(len(c)),
			uidArgs([]any{t.acct, m.ID}, c)...)
		if err != nil {
			return err
		}
		type row struct {
			uid uint32
			key string
		}
		var found []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.uid, &r.key); err != nil {
				rows.Close()
				return err
			}
			found = append(found, r)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, r := range found {
			for _, q := range []struct {
				sql  string
				args []any
			}{
				{`DELETE FROM messages WHERE account_id = ? AND mailbox_id = ? AND uid = ?`, []any{t.acct, m.ID, r.uid}},
				{`DELETE FROM message_text WHERE account_id = ? AND blob_key = ?`, []any{t.acct, r.key}},
				{`INSERT INTO expunged (account_id, mailbox_id, uid, modseq, expunged_at) VALUES (?, ?, ?, ?, ?)
					ON CONFLICT (account_id, mailbox_id, uid) DO UPDATE SET modseq = excluded.modseq`, []any{t.acct, m.ID, r.uid, modseq, now.Unix()}},
			} {
				if _, err := t.exec(ctx, q.sql, q.args...); err != nil {
					return err
				}
			}
			if err := t.enqueue(ctx, opDelete, r.key, nil); err != nil {
				return err
			}
			gone = append(gone, r.uid)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	t.touched = true
	return gone, t.virtualRemove(ctx, m, gone)
}

// Move moves uids to dst keeping their blobs, and returns the source and
// destination UIDs in matching order.
func (s *Store) Move(ctx context.Context, acct, srcID string, uids []uint32, dstID string) ([]uint32, []uint32, uint32, error) {
	var from, to []uint32
	var validity uint32
	err := s.write(ctx, acct, changeData, func(t *tx) error {
		src, err := t.mailboxByID(ctx, srcID)
		if err != nil {
			return err
		}
		dst, err := t.mailboxByID(ctx, dstID)
		if err != nil {
			return err
		}
		if dst.Virtual != "" {
			return ErrVirtual
		}
		validity = dst.UIDValidity
		if src.Virtual == "" {
			from, to, err = t.move(ctx, src, uids, dst)
			return err
		}
		// Destination UIDs follow the virtual ones, so that COPYUID's two sets
		// pair up in order (RFC 4315 §3).
		groups, order, err := t.sources(ctx, src, uids)
		if err != nil {
			return err
		}
		type taken struct {
			uid uint32 // virtual
			msg Message
		}
		var all []taken
		for _, sid := range order {
			sm, err := t.mailboxByID(ctx, sid)
			if err != nil {
				return err
			}
			g := groups[sid]
			virt := map[uint32]uint32{}
			for i, su := range g.srcUIDs {
				virt[su] = g.uids[i]
			}
			ms, err := t.take(ctx, sm, g.srcUIDs)
			if err != nil {
				return err
			}
			for _, msg := range ms {
				all = append(all, taken{virt[msg.UID], msg})
			}
		}
		sort.Slice(all, func(i, j int) bool { return all[i].uid < all[j].uid })
		ms := make([]Message, len(all))
		for i, tk := range all {
			from = append(from, tk.uid)
			ms[i] = tk.msg
		}
		to, err = t.put(ctx, ms, dst)
		return err
	})
	return from, to, validity, err
}

func (t *tx) move(ctx context.Context, src *Mailbox, uids []uint32, dst *Mailbox) ([]uint32, []uint32, error) {
	ms, err := t.take(ctx, src, uids)
	if err != nil || len(ms) == 0 {
		return nil, nil, err
	}
	from := make([]uint32, len(ms))
	for i, msg := range ms {
		from[i] = msg.UID
	}
	to, err := t.put(ctx, ms, dst)
	return from, to, err
}

// take removes messages from src but keeps their objects and search text,
// and returns them in UID order.
func (t *tx) take(ctx context.Context, src *Mailbox, uids []uint32) ([]Message, error) {
	ms, err := t.messages(ctx, src, uids, FetchWhat{Header: true, BodyStructure: true})
	if err != nil || len(ms) == 0 {
		return nil, err
	}
	gone := make([]uint32, len(ms))
	for i, msg := range ms {
		gone[i] = msg.UID
	}
	// The blob key is unique per account, so the old rows go first. The search
	// text is keyed by blob and stays where it is.
	if _, err := t.expungeRows(ctx, src, gone); err != nil {
		return nil, err
	}
	return ms, nil
}

// put inserts taken messages into dst in their order and queues the rewrite
// of their objects' placement.
func (t *tx) put(ctx context.Context, ms []Message, dst *Mailbox) ([]uint32, error) {
	if len(ms) == 0 {
		return nil, nil
	}
	news := make([]NewMessage, len(ms))
	for i, msg := range ms {
		news[i] = NewMessage{
			BlobKey: msg.BlobKey, Flags: msg.Flags, InternalDate: msg.InternalDate, Size: msg.Size,
			Header: msg.Header, BodyStructure: msg.BodyStructure,
		}
	}
	to, err := t.insert(ctx, dst, news)
	if err != nil {
		return nil, err
	}
	for _, msg := range ms {
		meta := ObjectMeta{Mailbox: dst.ID, MailboxName: dst.Name, InternalDate: msg.InternalDate}
		if err := t.enqueue(ctx, opMeta, msg.BlobKey, &meta); err != nil {
			return nil, err
		}
	}
	return to, nil
}

// expungeRows removes rows like expungeReal but keeps their blobs and text.
func (t *tx) expungeRows(ctx context.Context, m *Mailbox, uids []uint32) ([]uint32, error) {
	modseq, err := t.bump(ctx, m.ID)
	if err != nil {
		return nil, err
	}
	now := t.s.now().Unix()
	err = chunks(uids, func(c []uint32) error {
		args := uidArgs([]any{t.acct, m.ID}, c)
		if _, err := t.exec(ctx, `DELETE FROM messages WHERE account_id = ? AND mailbox_id = ? AND uid IN `+inList(len(c)), args...); err != nil {
			return err
		}
		for _, u := range c {
			if _, err := t.exec(ctx, `INSERT INTO expunged (account_id, mailbox_id, uid, modseq, expunged_at) VALUES (?, ?, ?, ?, ?)
				ON CONFLICT (account_id, mailbox_id, uid) DO UPDATE SET modseq = excluded.modseq`, t.acct, m.ID, u, modseq, now); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	t.touched = true
	return uids, t.virtualRemove(ctx, m, uids)
}

// View returns a mailbox's UIDs with the MODSEQ they are current as of.
func (s *Store) View(ctx context.Context, acct string, m *Mailbox) ([]uint32, uint64, error) {
	d := s.read()
	var highest uint64
	// The watermark is read first: anything committed later has a higher MODSEQ
	// and shows up in the next Changes.
	if err := d.row(ctx, `SELECT highest_modseq FROM mailboxes WHERE account_id = ? AND id = ?`, acct, m.ID).Scan(&highest); err != nil {
		return nil, 0, notFound(err)
	}
	q := `SELECT uid FROM messages WHERE account_id = ? AND mailbox_id = ? ORDER BY uid`
	if m.Virtual != "" {
		q = `SELECT uid FROM virtual_members WHERE account_id = ? AND mailbox_id = ? ORDER BY uid`
	}
	uids, err := collectUIDs(d.query(ctx, q, acct, m.ID))
	return uids, highest, err
}

type ChangeSet struct {
	HighestModSeq uint64
	Changed       []FlagChange
	Expunged      []uint32
}

// Changes returns what happened in a mailbox after MODSEQ since.
func (s *Store) Changes(ctx context.Context, acct string, m *Mailbox, since uint64) (*ChangeSet, error) {
	d := s.read()
	cs := &ChangeSet{}
	if err := d.row(ctx, `SELECT highest_modseq FROM mailboxes WHERE account_id = ? AND id = ?`, acct, m.ID).Scan(&cs.HighestModSeq); err != nil {
		return nil, notFound(err)
	}
	if cs.HighestModSeq <= since {
		return cs, nil
	}
	q := `SELECT uid, flags, modseq FROM messages WHERE account_id = ? AND mailbox_id = ? AND modseq > ? ORDER BY uid`
	if m.Virtual != "" {
		q = `SELECT v.uid, m.flags, v.modseq FROM virtual_members v JOIN messages m
			ON m.account_id = v.account_id AND m.mailbox_id = v.src_mailbox_id AND m.uid = v.src_uid
			WHERE v.account_id = ? AND v.mailbox_id = ? AND v.modseq > ? ORDER BY v.uid`
	}
	rows, err := d.query(ctx, q, acct, m.ID, since)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var c FlagChange
		var f string
		if err := rows.Scan(&c.UID, &f, &c.ModSeq); err != nil {
			rows.Close()
			return nil, err
		}
		c.Flags = splitFlags(f)
		cs.Changed = append(cs.Changed, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	cs.Expunged, err = collectUIDs(d.query(ctx, `SELECT uid FROM expunged WHERE account_id = ? AND mailbox_id = ? AND modseq > ? ORDER BY uid`,
		acct, m.ID, since))
	return cs, err
}

type FetchWhat struct {
	Header        bool
	BodyStructure bool
}

// Messages returns the given messages of a mailbox ordered by UID; missing
// UIDs are skipped.
func (s *Store) Messages(ctx context.Context, acct string, m *Mailbox, uids []uint32, what FetchWhat) ([]Message, error) {
	t := &tx{db: s.read(), acct: acct}
	return t.messages(ctx, m, uids, what)
}

func (t *tx) messages(ctx context.Context, m *Mailbox, uids []uint32, what FetchWhat) ([]Message, error) {
	cols := `m.uid, m.blob_key, m.modseq, m.flags, m.internal_date, m.saved_at, m.size, m.mailbox_id, m.uid`
	from := `messages m`
	where := `m.account_id = ? AND m.mailbox_id = ? AND m.uid IN `
	if m.Virtual != "" {
		cols = `v.uid, m.blob_key, v.modseq, m.flags, m.internal_date, m.saved_at, m.size, m.mailbox_id, m.uid`
		from = `virtual_members v JOIN messages m ON m.account_id = v.account_id AND m.mailbox_id = v.src_mailbox_id AND m.uid = v.src_uid`
		where = `v.account_id = ? AND v.mailbox_id = ? AND v.uid IN `
	}
	if what.Header {
		cols += `, m.header`
	} else {
		cols += `, NULL`
	}
	if what.BodyStructure {
		cols += `, m.body_structure`
	} else {
		cols += `, NULL`
	}
	var out []Message
	err := chunks(sortedUnique(append([]uint32{}, uids...)), func(c []uint32) error {
		rows, err := t.query(ctx, `SELECT `+cols+` FROM `+from+` WHERE `+where+inList(len(c)), uidArgs([]any{t.acct, m.ID}, c)...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var msg Message
			var flags string
			var date, saved int64
			if err := rows.Scan(&msg.UID, &msg.BlobKey, &msg.ModSeq, &flags, &date, &saved, &msg.Size,
				&msg.SrcMailbox, &msg.SrcUID, &msg.Header, &msg.BodyStructure); err != nil {
				return err
			}
			msg.Flags = splitFlags(flags)
			msg.InternalDate, msg.SavedAt = time.Unix(date, 0), time.Unix(saved, 0)
			out = append(out, msg)
		}
		return rows.Err()
	})
	sort.Slice(out, func(i, j int) bool { return out[i].UID < out[j].UID })
	return out, err
}

// SearchText returns the UIDs whose text contains needle (case-insensitively).
func (s *Store) SearchText(ctx context.Context, acct string, m *Mailbox, needle string) (map[uint32]bool, error) {
	pattern := "%" + strings.TrimSuffix(likePrefix(strings.ToLower(needle)), "%") + "%"
	q := `SELECT m.uid FROM messages m JOIN message_text t ON t.account_id = m.account_id AND t.blob_key = m.blob_key
		WHERE m.account_id = ? AND m.mailbox_id = ? AND t.body LIKE ? ESCAPE '\'`
	if m.Virtual != "" {
		q = `SELECT v.uid FROM virtual_members v
			JOIN messages m ON m.account_id = v.account_id AND m.mailbox_id = v.src_mailbox_id AND m.uid = v.src_uid
			JOIN message_text t ON t.account_id = m.account_id AND t.blob_key = m.blob_key
			WHERE v.account_id = ? AND v.mailbox_id = ? AND t.body LIKE ? ESCAPE '\'`
	}
	uids, err := collectUIDs(s.read().query(ctx, q, acct, m.ID, pattern))
	if err != nil {
		return nil, err
	}
	out := make(map[uint32]bool, len(uids))
	for _, u := range uids {
		out[u] = true
	}
	return out, nil
}

type sourceGroup struct {
	uids    []uint32 // virtual UIDs
	srcUIDs []uint32 // matching UIDs in the source mailbox
}

// sources maps virtual UIDs to the real messages behind them.
func (t *tx) sources(ctx context.Context, v *Mailbox, uids []uint32) (map[string]*sourceGroup, []string, error) {
	groups := map[string]*sourceGroup{}
	var order []string
	err := chunks(sortedUnique(append([]uint32{}, uids...)), func(c []uint32) error {
		rows, err := t.query(ctx, `SELECT uid, src_mailbox_id, src_uid FROM virtual_members WHERE account_id = ? AND mailbox_id = ? AND uid IN `+inList(len(c))+` ORDER BY uid`,
			uidArgs([]any{t.acct, v.ID}, c)...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var uid, su uint32
			var sm string
			if err := rows.Scan(&uid, &sm, &su); err != nil {
				return err
			}
			g := groups[sm]
			if g == nil {
				g = &sourceGroup{}
				groups[sm] = g
				order = append(order, sm)
			}
			g.uids = append(g.uids, uid)
			g.srcUIDs = append(g.srcUIDs, su)
		}
		return rows.Err()
	})
	sort.Strings(order)
	return groups, order, err
}

const (
	opMeta   = "meta"
	opDelete = "delete"
)

func (t *tx) enqueue(ctx context.Context, op, key string, meta *ObjectMeta) error {
	var m string
	if meta != nil {
		b, err := json.Marshal(meta)
		if err != nil {
			return err
		}
		m = string(b)
		// only the latest placement matters
		if _, err := t.exec(ctx, `DELETE FROM outbox WHERE account_id = ? AND blob_key = ? AND op = ?`, t.acct, key, opMeta); err != nil {
			return err
		}
	}
	_, err := t.exec(ctx, `INSERT INTO outbox (id, account_id, op, blob_key, meta, due_at) VALUES (?, ?, ?, ?, ?, ?)`,
		newID(), t.acct, op, key, m, t.s.now().Unix())
	return err
}
