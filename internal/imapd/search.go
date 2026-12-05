package imapd

import (
	"strings"
	"time"

	"github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapserver"
	gomessage "github.com/emersion/go-message"
	"github.com/emersion/go-message/mail"
	"github.com/emersion/go-message/textproto"

	"github.com/import-shiburin/fubako/internal/msg"
	"github.com/import-shiburin/fubako/internal/store"
)

func (ss *session) Search(kind imapserver.NumKind, criteria *imap.SearchCriteria, opts *imap.SearchOptions) (_ *imap.SearchData, err error) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	defer func() {
		// RFC 9051 §6.4.4.1: a SAVE search answered NO empties $
		if err != nil && opts.ReturnSave {
			ss.searchRes = nil
		}
	}()
	sel, err := ss.selection()
	if err != nil {
		return nil, err
	}
	c, cancel := ctx()
	defer cancel()
	ms, err := ss.st.Messages(c, ss.acct.ID, sel.box, sel.uids, store.FetchWhat{Header: needsHeader(criteria)})
	if err != nil {
		return nil, internal(err)
	}
	ev := &evaluator{ss: ss, text: map[string]map[uint32]bool{}}
	for _, term := range textTerms(criteria) {
		if _, ok := ev.text[term]; ok {
			continue
		}
		if ev.text[term], err = ss.st.SearchText(c, ss.acct.ID, sel.box, term); err != nil {
			return nil, internal(err)
		}
	}
	byUID := make(map[uint32]*store.Message, len(ms))
	for i := range ms {
		byUID[ms[i].UID] = &ms[i]
	}

	data := &imap.SearchData{}
	var seqs imap.SeqSet
	var uids imap.UIDSet
	var saved []uint32
	for i, u := range sel.uids {
		m := byUID[u]
		if m == nil || sel.expunged[u] || !ev.match(criteria, uint32(i+1), m) {
			continue
		}
		num := uint32(i + 1)
		if kind == imapserver.NumKindUID {
			num = u
		}
		if data.Count == 0 {
			data.Min = num
		}
		data.Max = num
		data.Count++
		seqs.AddNum(uint32(i + 1))
		uids.AddNum(imap.UID(u))
		saved = append(saved, u)
	}
	if opts.ReturnSave {
		// RFC 9051 §6.4.4.1 Table 4: with MIN or MAX alone, $ holds just those
		if (opts.ReturnMin || opts.ReturnMax) && !opts.ReturnAll && !opts.ReturnCount && len(saved) > 0 {
			var minMax []uint32
			if opts.ReturnMin {
				minMax = append(minMax, saved[0])
			}
			if opts.ReturnMax && (!opts.ReturnMin || len(saved) > 1) {
				minMax = append(minMax, saved[len(saved)-1])
			}
			saved = minMax
		}
		ss.searchRes = saved
	}
	if opts.ReturnAll || !(opts.ReturnMin || opts.ReturnMax || opts.ReturnCount || opts.ReturnSave) {
		if kind == imapserver.NumKindUID {
			data.All = uids
		} else {
			data.All = seqs
		}
	}
	if !opts.ReturnMin && !opts.ReturnMax {
		data.Min, data.Max = 0, 0
	}
	return data, nil
}

func needsHeader(c *imap.SearchCriteria) bool {
	if len(c.Header) > 0 || len(c.Text) > 0 || !c.SentSince.IsZero() || !c.SentBefore.IsZero() {
		return true
	}
	for i := range c.Not {
		if needsHeader(&c.Not[i]) {
			return true
		}
	}
	for _, or := range c.Or {
		if needsHeader(&or[0]) || needsHeader(&or[1]) {
			return true
		}
	}
	return false
}

func textTerms(c *imap.SearchCriteria) []string {
	var out []string
	for _, t := range append(append([]string{}, c.Body...), c.Text...) {
		out = append(out, msg.Fold(t))
	}
	for i := range c.Not {
		out = append(out, textTerms(&c.Not[i])...)
	}
	for _, or := range c.Or {
		out = append(out, textTerms(&or[0])...)
		out = append(out, textTerms(&or[1])...)
	}
	return out
}

type evaluator struct {
	ss   *session
	text map[string]map[uint32]bool

	// per-message parse cache
	cur    *store.Message
	header textproto.Header
	plain  string
}

func (ev *evaluator) parsed(m *store.Message) {
	if ev.cur == m {
		return
	}
	ev.cur = m
	ev.header = msg.ParseHeader(m.Header)
	ev.plain = ""
}

func (ev *evaluator) match(c *imap.SearchCriteria, seq uint32, m *store.Message) bool {
	sel := ev.ss.sel
	for _, set := range c.SeqNum {
		if !containsNum(set, seq, uint32(len(sel.uids))) {
			return false
		}
	}
	for _, set := range c.UID {
		if !ev.containsUID(set, m.UID) {
			return false
		}
	}
	day := func(t time.Time) time.Time {
		y, mo, d := t.Date()
		return time.Date(y, mo, d, 0, 0, 0, 0, time.UTC)
	}
	if !c.Since.IsZero() && day(m.InternalDate.Local()).Before(day(c.Since)) {
		return false
	}
	if !c.Before.IsZero() && !day(m.InternalDate.Local()).Before(day(c.Before)) {
		return false
	}
	if !c.SentSince.IsZero() || !c.SentBefore.IsZero() {
		ev.parsed(m)
		mh := mail.Header{Header: gomessage.Header{Header: ev.header}}
		sent, err := mh.Date()
		if err != nil {
			return false
		}
		if !c.SentSince.IsZero() && day(sent).Before(day(c.SentSince)) {
			return false
		}
		if !c.SentBefore.IsZero() && !day(sent).Before(day(c.SentBefore)) {
			return false
		}
	}
	for _, f := range c.Flag {
		if f == flagRecent || !store.HasFlag(m.Flags, string(f)) {
			return false
		}
	}
	for _, f := range c.NotFlag {
		if f != flagRecent && store.HasFlag(m.Flags, string(f)) {
			return false
		}
	}
	if c.Larger > 0 && m.Size <= c.Larger {
		return false
	}
	if c.Smaller > 0 && m.Size >= c.Smaller {
		return false
	}
	for _, h := range c.Header {
		ev.parsed(m)
		if !headerContains(ev.header, h.Key, h.Value) {
			return false
		}
	}
	for _, t := range c.Body {
		if !ev.text[msg.Fold(t)][m.UID] {
			return false
		}
	}
	for _, t := range c.Text {
		if ev.text[msg.Fold(t)][m.UID] {
			continue
		}
		ev.parsed(m)
		if ev.plain == "" {
			ev.plain = strings.ToLower(msg.DecodeWords(string(m.Header)))
		}
		if !strings.Contains(ev.plain, strings.ToLower(t)) {
			return false
		}
	}
	for i := range c.Not {
		if ev.match(&c.Not[i], seq, m) {
			return false
		}
	}
	for _, or := range c.Or {
		if !ev.match(&or[0], seq, m) && !ev.match(&or[1], seq, m) {
			return false
		}
	}
	return true
}

func containsNum(set imap.SeqSet, n, last uint32) bool {
	for _, r := range set {
		start, stop := r.Start, r.Stop
		if start == 0 {
			start = last
		}
		if stop == 0 {
			stop = last
		}
		if start > stop {
			start, stop = stop, start
		}
		if n >= start && n <= stop {
			return true
		}
	}
	return false
}

func (ev *evaluator) containsUID(set imap.UIDSet, uid uint32) bool {
	if imap.IsSearchRes(set) {
		for _, u := range ev.ss.searchRes {
			if u == uid {
				return true
			}
		}
		return false
	}
	last := uint32(0)
	if uids := ev.ss.sel.uids; len(uids) > 0 {
		last = uids[len(uids)-1]
	}
	seq := make(imap.SeqSet, len(set))
	for i, r := range set {
		seq[i] = imap.SeqRange{Start: uint32(r.Start), Stop: uint32(r.Stop)}
	}
	return containsNum(seq, uid, last)
}

// headerContains matches RFC 9051 §6.4.4 HEADER: a case-insensitive substring
// of the decoded field value; an empty value only asks for the field.
func headerContains(h textproto.Header, key, value string) bool {
	needle := strings.ToLower(value)
	fields := h.FieldsByKey(key)
	for fields.Next() {
		if needle == "" || strings.Contains(strings.ToLower(msg.DecodeWords(fields.Value())), needle) {
			return true
		}
	}
	return false
}
