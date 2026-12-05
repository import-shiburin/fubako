package store

import (
	"context"
	"errors"
	"sort"
)

// Virtual mailboxes keep their own UIDs in virtual_members, maintained in the
// same transaction as every change to the real mailboxes they show.

type member struct {
	src   string // source mailbox, for populate
	uid   uint32
	flags []string
	date  int64
}

func (r VirtualRule) wants(flags []string) bool {
	return r.Match == "all" || HasFlag(flags, FlagFlagged)
}

type vtarget struct {
	rule VirtualRule
	box  *Mailbox
}

// virtualTargets lists the virtual mailboxes that show messages of m.
func (t *tx) virtualTargets(ctx context.Context, m *Mailbox, all bool) ([]vtarget, error) {
	if m.Virtual != "" {
		return nil, nil
	}
	var out []vtarget
	for _, r := range t.s.rules {
		if !all && !r.includes(m.Name, t.s.sep) {
			continue
		}
		v, err := t.mailboxByName(ctx, r.Name)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if v.Virtual == "" {
			continue
		}
		out = append(out, vtarget{rule: r, box: v})
	}
	return out, nil
}

func (t *tx) addMembers(ctx context.Context, v *Mailbox, ms []member, srcMailbox string) error {
	if len(ms) == 0 {
		return nil
	}
	first, modseq, err := t.allocate(ctx, v.ID, len(ms))
	if err != nil {
		return err
	}
	for i, m := range ms {
		src := srcMailbox
		if src == "" {
			src = m.src
		}
		if _, err := t.exec(ctx, `INSERT INTO virtual_members (account_id, mailbox_id, uid, modseq, src_mailbox_id, src_uid) VALUES (?, ?, ?, ?, ?, ?)`,
			t.acct, v.ID, first+uint32(i), modseq, src, m.uid); err != nil {
			return err
		}
	}
	return nil
}

func (t *tx) removeMembers(ctx context.Context, v *Mailbox, srcMailbox string, srcUIDs []uint32) error {
	var gone []uint32
	err := chunks(sortedUnique(append([]uint32{}, srcUIDs...)), func(c []uint32) error {
		uids, err := collectUIDs(t.query(ctx, `SELECT uid FROM virtual_members WHERE account_id = ? AND mailbox_id = ? AND src_mailbox_id = ? AND src_uid IN `+inList(len(c)),
			uidArgs([]any{t.acct, v.ID, srcMailbox}, c)...))
		gone = append(gone, uids...)
		return err
	})
	if err != nil || len(gone) == 0 {
		return err
	}
	modseq, err := t.bump(ctx, v.ID)
	if err != nil {
		return err
	}
	now := t.s.now().Unix()
	return chunks(gone, func(c []uint32) error {
		if _, err := t.exec(ctx, `DELETE FROM virtual_members WHERE account_id = ? AND mailbox_id = ? AND uid IN `+inList(len(c)),
			uidArgs([]any{t.acct, v.ID}, c)...); err != nil {
			return err
		}
		for _, u := range c {
			if _, err := t.exec(ctx, `INSERT INTO expunged (account_id, mailbox_id, uid, modseq, expunged_at) VALUES (?, ?, ?, ?, ?)
				ON CONFLICT (account_id, mailbox_id, uid) DO UPDATE SET modseq = excluded.modseq`, t.acct, v.ID, u, modseq, now); err != nil {
				return err
			}
		}
		return nil
	})
}

func (t *tx) touchMembers(ctx context.Context, v *Mailbox, srcMailbox string, srcUIDs []uint32) error {
	if len(srcUIDs) == 0 {
		return nil
	}
	modseq, err := t.bump(ctx, v.ID)
	if err != nil {
		return err
	}
	return chunks(srcUIDs, func(c []uint32) error {
		_, err := t.exec(ctx, `UPDATE virtual_members SET modseq = ? WHERE account_id = ? AND mailbox_id = ? AND src_mailbox_id = ? AND src_uid IN `+inList(len(c)),
			uidArgs([]any{modseq, t.acct, v.ID, srcMailbox}, c)...)
		return err
	})
}

func (t *tx) virtualInsert(ctx context.Context, m *Mailbox, added []member) error {
	targets, err := t.virtualTargets(ctx, m, false)
	if err != nil {
		return err
	}
	for _, vt := range targets {
		var ms []member
		for _, a := range added {
			if vt.rule.wants(a.flags) {
				ms = append(ms, a)
			}
		}
		if err := t.addMembers(ctx, vt.box, ms, m.ID); err != nil {
			return err
		}
	}
	return nil
}

func (t *tx) virtualFlags(ctx context.Context, m *Mailbox, deltas []flagDelta) error {
	targets, err := t.virtualTargets(ctx, m, false)
	if err != nil {
		return err
	}
	for _, vt := range targets {
		var add []member
		var remove, touch []uint32
		for _, d := range deltas {
			was, is := vt.rule.wants(d.old), vt.rule.wants(d.new)
			switch {
			case is && !was:
				add = append(add, member{uid: d.uid, flags: d.new})
			case was && !is:
				remove = append(remove, d.uid)
			case was && is:
				touch = append(touch, d.uid)
			}
		}
		if err := t.touchMembers(ctx, vt.box, m.ID, touch); err != nil {
			return err
		}
		if err := t.removeMembers(ctx, vt.box, m.ID, remove); err != nil {
			return err
		}
		if err := t.addMembers(ctx, vt.box, add, m.ID); err != nil {
			return err
		}
	}
	return nil
}

func (t *tx) virtualRemove(ctx context.Context, m *Mailbox, uids []uint32) error {
	if len(uids) == 0 {
		return nil
	}
	targets, err := t.virtualTargets(ctx, m, true)
	if err != nil {
		return err
	}
	for _, vt := range targets {
		if err := t.removeMembers(ctx, vt.box, m.ID, uids); err != nil {
			return err
		}
	}
	return nil
}

// mailboxMembers lists the messages of a real mailbox that rule r shows.
func (t *tx) mailboxMembers(ctx context.Context, r VirtualRule, m *Mailbox) ([]member, error) {
	rows, err := t.query(ctx, `SELECT uid, flags, internal_date FROM messages WHERE account_id = ? AND mailbox_id = ? ORDER BY uid`, t.acct, m.ID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []member
	for rows.Next() {
		var mb member
		var f string
		if err := rows.Scan(&mb.uid, &f, &mb.date); err != nil {
			return nil, err
		}
		mb.flags, mb.src = splitFlags(f), m.ID
		if r.wants(mb.flags) {
			out = append(out, mb)
		}
	}
	return out, rows.Err()
}

// populateVirtual fills a new virtual mailbox, oldest message first.
func (t *tx) populateVirtual(ctx context.Context, r VirtualRule, vID string) error {
	boxes, err := t.mailboxes(ctx)
	if err != nil {
		return err
	}
	var all []member
	for _, m := range boxes {
		if m.Virtual != "" || !r.includes(m.Name, t.s.sep) {
			continue
		}
		ms, err := t.mailboxMembers(ctx, r, m)
		if err != nil {
			return err
		}
		all = append(all, ms...)
	}
	sort.SliceStable(all, func(i, j int) bool { return all[i].date < all[j].date })
	v, err := t.mailboxByID(ctx, vID)
	if err != nil {
		return err
	}
	return t.addMembers(ctx, v, all, "")
}

// reconsiderVirtual updates membership after m was renamed from before.
func (t *tx) reconsiderVirtual(ctx context.Context, m *Mailbox, before string) error {
	for _, r := range t.s.rules {
		was, is := r.includes(before, t.s.sep), r.includes(m.Name, t.s.sep)
		if was == is {
			continue
		}
		v, err := t.mailboxByName(ctx, r.Name)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if was {
			uids, err := t.allUIDs(ctx, m.ID)
			if err != nil {
				return err
			}
			if err := t.removeMembers(ctx, v, m.ID, uids); err != nil {
				return err
			}
			continue
		}
		ms, err := t.mailboxMembers(ctx, r, m)
		if err != nil {
			return err
		}
		if err := t.addMembers(ctx, v, ms, m.ID); err != nil {
			return err
		}
	}
	return nil
}
