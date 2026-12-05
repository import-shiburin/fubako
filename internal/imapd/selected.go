package imapd

import (
	"errors"
	"log/slog"
	"sort"
	"time"

	"github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapserver"

	"github.com/import-shiburin/fubako/internal/store"
)

// selected is a session's view of its mailbox. Sequence number n is uids[n-1].
// The view only changes at points where the client may be told about it;
// everything else is read from the database by MODSEQ, so sessions on other
// nodes see the same changes.
type selected struct {
	box      *store.Mailbox
	readOnly bool
	uids     []uint32
	modseq   uint64
	// expunged holds UIDs removed from the database but still in the view,
	// waiting for a point where EXPUNGE may be sent.
	expunged map[uint32]bool
	// own holds MODSEQs of this session's flag changes, which it already
	// answered with FETCH responses.
	own    map[uint64]bool
	notify <-chan struct{}
	unsub  func()
	dirty  bool
}

func (sel *selected) index(uid uint32) int {
	i := sort.Search(len(sel.uids), func(i int) bool { return sel.uids[i] >= uid })
	if i < len(sel.uids) && sel.uids[i] == uid {
		return i
	}
	return -1
}

func (sel *selected) remove(i int) {
	delete(sel.expunged, sel.uids[i])
	sel.uids = append(sel.uids[:i], sel.uids[i+1:]...)
}

// resolve maps a sequence or UID set onto positions in the view, in order.
func (ss *session) resolve(set imap.NumSet) []int {
	sel := ss.sel
	var out []int
	switch set := set.(type) {
	case imap.SeqSet:
		n := uint32(len(sel.uids))
		for _, r := range set {
			start, stop := r.Start, r.Stop
			if start == 0 {
				start = n
			}
			if stop == 0 {
				stop = n
			}
			if start > stop {
				start, stop = stop, start
			}
			for s := max(start, 1); s <= stop && s <= n; s++ {
				out = append(out, int(s-1))
			}
		}
	case imap.UIDSet:
		if imap.IsSearchRes(set) {
			for _, u := range ss.searchRes {
				if i := sel.index(u); i >= 0 {
					out = append(out, i)
				}
			}
			break
		}
		last := uint32(0)
		if len(sel.uids) > 0 {
			last = sel.uids[len(sel.uids)-1]
		}
		for _, r := range set {
			start, stop := uint32(r.Start), uint32(r.Stop)
			if start == 0 {
				start = last
			}
			if stop == 0 {
				stop = last
			}
			if start > stop {
				start, stop = stop, start
			}
			i := sort.Search(len(sel.uids), func(i int) bool { return sel.uids[i] >= start })
			for ; i < len(sel.uids) && sel.uids[i] <= stop; i++ {
				out = append(out, i)
			}
		}
	}
	sort.Ints(out)
	uniq := out[:0]
	for i, v := range out {
		if i == 0 || v != out[i-1] {
			uniq = append(uniq, v)
		}
	}
	return uniq
}

func (ss *session) uidsAt(idx []int) []uint32 {
	out := make([]uint32, len(idx))
	for i, j := range idx {
		out[i] = ss.sel.uids[j]
	}
	return out
}

// selection returns the selected mailbox. There is none once this session
// deleted it, while go-imap still treats the connection as selected.
func (ss *session) selection() (*selected, error) {
	if ss.sel == nil {
		return nil, no(imap.ResponseCodeNonExistent, "The selected mailbox was deleted")
	}
	return ss.sel, nil
}

// Poll tells the client what changed since it last looked.
func (ss *session) Poll(w *imapserver.UpdateWriter, allowExpunge bool) error {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	return ss.poll(w, allowExpunge)
}

func (ss *session) poll(w *imapserver.UpdateWriter, allowExpunge bool) error {
	sel := ss.sel
	if sel == nil {
		return nil
	}
	select {
	case <-sel.notify:
		sel.dirty = true
	default:
	}
	if !sel.dirty && (!allowExpunge || len(sel.expunged) == 0) {
		return nil
	}
	c, cancel := ctx()
	defer cancel()
	cs, err := ss.st.Changes(c, ss.acct.ID, sel.box, sel.modseq)
	if errors.Is(err, store.ErrNotFound) {
		// deleted by another session (RFC 2180 §3)
		return ss.conn.Bye("The selected mailbox was deleted")
	}
	if err != nil {
		// go-imap would drop the connection on an error; dirty retries next time
		slog.Warn("imap: reading mailbox changes", "account", ss.acct.Name, "err", err)
		return nil
	}
	sel.dirty = false
	sel.modseq = cs.HighestModSeq
	if sel.expunged == nil {
		sel.expunged = map[uint32]bool{}
	}
	for _, u := range cs.Expunged {
		if sel.index(u) >= 0 {
			sel.expunged[u] = true
		}
	}
	if allowExpunge {
		var gone []int
		for u := range sel.expunged {
			gone = append(gone, sel.index(u))
		}
		// highest first, so the lower sequence numbers stay valid
		sort.Sort(sort.Reverse(sort.IntSlice(gone)))
		for _, i := range gone {
			if err := w.WriteExpunge(uint32(i + 1)); err != nil {
				return err
			}
			sel.remove(i)
		}
	}
	last := uint32(0)
	if len(sel.uids) > 0 {
		last = sel.uids[len(sel.uids)-1]
	}
	grew := false
	var flagged []store.FlagChange
	for _, ch := range cs.Changed {
		switch {
		case ch.UID > last:
			sel.uids = append(sel.uids, ch.UID)
			last = ch.UID
			grew = true
		case sel.own[ch.ModSeq] || sel.expunged[ch.UID]:
		default:
			if sel.index(ch.UID) >= 0 {
				flagged = append(flagged, ch)
			}
		}
	}
	if grew {
		if err := w.WriteNumMessages(uint32(len(sel.uids))); err != nil {
			return err
		}
	}
	for _, ch := range flagged {
		if err := w.WriteMessageFlags(uint32(sel.index(ch.UID)+1), imap.UID(ch.UID), imapFlags(ch.Flags)); err != nil {
			return err
		}
	}
	clear(sel.own)
	return nil
}

func (ss *session) Idle(w *imapserver.UpdateWriter, stop <-chan struct{}) error {
	// a periodic check catches changes whose notification was missed
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		ss.mu.Lock()
		select {
		case <-stop:
			ss.mu.Unlock()
			return nil
		default:
		}
		sel := ss.sel
		err := ss.poll(w, true)
		ss.mu.Unlock()
		if err != nil {
			return err
		}
		var notify <-chan struct{}
		if sel != nil {
			notify = sel.notify
		}
		select {
		case <-stop:
			return nil
		case <-notify:
		case <-t.C:
		}
		if sel != nil {
			ss.mu.Lock()
			sel.dirty = true
			ss.mu.Unlock()
		}
	}
}

func (ss *session) Expunge(w *imapserver.ExpungeWriter, uids *imap.UIDSet) error {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	sel := ss.sel
	if sel == nil {
		return nil
	}
	if sel.readOnly {
		return no(imap.ResponseCodeCannot, "Mailbox is read-only")
	}
	var only []uint32
	if uids != nil {
		only = ss.uidsAt(ss.resolve(*uids))
		if len(only) == 0 {
			return nil
		}
	}
	c, cancel := ctx()
	defer cancel()
	gone, err := ss.st.Expunge(c, ss.acct.ID, sel.box.ID, only)
	if err != nil {
		return storeErr(err)
	}
	for _, u := range gone {
		if i := sel.index(u); i >= 0 {
			if err := w.WriteExpunge(uint32(i + 1)); err != nil {
				return err
			}
			sel.remove(i)
		}
	}
	return nil
}
