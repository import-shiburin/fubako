package imapd

import (
	"errors"
	"io"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapserver"

	"github.com/import-shiburin/fubako/internal/core"
	"github.com/import-shiburin/fubako/internal/msg"
	"github.com/import-shiburin/fubako/internal/store"
)

// flagRecent is IMAP4rev1's \Recent, which this server never sets.
const flagRecent = imap.Flag(`\Recent`)

var systemFlags = []imap.Flag{imap.FlagSeen, imap.FlagAnswered, imap.FlagFlagged, imap.FlagDeleted, imap.FlagDraft}

func (ss *session) mailbox(name string) (*store.Mailbox, error) {
	c, cancel := ctx()
	defer cancel()
	m, err := ss.st.MailboxByName(c, ss.acct.ID, name)
	return m, storeErr(err)
}

func (ss *session) Select(name string, opts *imap.SelectOptions) (*imap.SelectData, error) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	ss.unselect()
	m, err := ss.mailbox(name)
	if err != nil {
		return nil, err
	}
	c, cancel := ctx()
	defer cancel()
	uids, modseq, err := ss.st.View(c, ss.acct.ID, m)
	if err != nil {
		return nil, storeErr(err)
	}
	var unseen uint32
	// RFC 3501 §6.3.1 lists OK [UNSEEN] among the required responses; IMAP4rev2 dropped it
	if !ss.conn.EnabledCaps().Has(imap.CapIMAP4rev2) {
		uid, err := ss.st.FirstUnseen(c, ss.acct.ID, m)
		if err != nil {
			return nil, internal(err)
		}
		if i := sort.Search(len(uids), func(i int) bool { return uids[i] >= uid }); uid != 0 && i < len(uids) && uids[i] == uid {
			unseen = uint32(i + 1)
		}
	}
	ch, unsub := ss.st.Subscribe(ss.acct.ID)
	ss.sel = &selected{box: m, readOnly: opts.ReadOnly, uids: uids, modseq: modseq, notify: ch, unsub: unsub, own: map[uint64]bool{}}
	data := &imap.SelectData{
		Flags:             systemFlags,
		NumMessages:       uint32(len(uids)),
		UIDNext:           imap.UID(m.UIDNext),
		UIDValidity:       m.UIDValidity,
		FirstUnseenSeqNum: unseen,
		ReadOnly:          opts.ReadOnly,
	}
	if !opts.ReadOnly {
		data.PermanentFlags = append(append([]imap.Flag{}, systemFlags...), imap.FlagWildcard)
	}
	return data, nil
}

func (ss *session) Unselect() error {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	ss.unselect()
	return nil
}

func (ss *session) unselect() {
	if ss.sel != nil {
		ss.sel.unsub()
		ss.sel = nil
	}
	// RFC 9051 §6.4.4.1: selecting a mailbox empties $
	ss.searchRes = nil
}

var specialUses = map[imap.MailboxAttr]bool{
	imap.MailboxAttrAll: true, imap.MailboxAttrArchive: true, imap.MailboxAttrDrafts: true, imap.MailboxAttrFlagged: true,
	imap.MailboxAttrJunk: true, imap.MailboxAttrSent: true, imap.MailboxAttrTrash: true,
}

func (ss *session) Create(name string, opts *imap.CreateOptions) error {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	use := ""
	if opts != nil {
		for _, a := range opts.SpecialUse {
			if !specialUses[a] || use != "" {
				return &imap.Error{Type: imap.StatusResponseTypeNo, Code: "USEATTR", Text: "Unsupported special-use attribute"}
			}
			use = string(a)
		}
	}
	c, cancel := ctx()
	defer cancel()
	// a trailing separator only says children will follow (RFC 9051 §6.3.4)
	return storeErr(ss.st.CreateMailbox(c, ss.acct.ID, strings.TrimSuffix(name, ss.s.Sep), use, false))
}

func (ss *session) Delete(name string) error {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	m, err := ss.mailbox(name)
	if err != nil {
		return err
	}
	c, cancel := ctx()
	defer cancel()
	if err := ss.st.DeleteMailbox(c, ss.acct.ID, name); err != nil {
		return storeErr(err)
	}
	if ss.sel != nil && ss.sel.box.ID == m.ID {
		ss.unselect()
	}
	return nil
}

func (ss *session) Rename(oldName, newName string, _ *imap.RenameOptions) error {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	c, cancel := ctx()
	defer cancel()
	return storeErr(ss.st.RenameMailbox(c, ss.acct.ID, oldName, newName))
}

// Subscribe takes only existing mailboxes, like Dovecot (RFC 9051 §6.3.7:
// MAY validate).
func (ss *session) Subscribe(name string) error {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if _, err := ss.mailbox(name); err != nil {
		return err
	}
	c, cancel := ctx()
	defer cancel()
	return storeErr(ss.st.SetSubscribed(c, ss.acct.ID, name, true))
}

// Unsubscribe succeeds for a name that isn't subscribed (RFC 9051 §6.3.8).
func (ss *session) Unsubscribe(name string) error {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	c, cancel := ctx()
	defer cancel()
	return storeErr(ss.st.SetSubscribed(c, ss.acct.ID, name, false))
}

func (ss *session) List(w *imapserver.ListWriter, ref string, patterns []string, opts *imap.ListOptions) error {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	sep := ss.s.Sep
	if len(patterns) == 1 && patterns[0] == "" {
		// RFC 9051 §6.3.9: an empty pattern asks for the hierarchy separator
		return w.WriteList(&imap.ListData{Attrs: []imap.MailboxAttr{imap.MailboxAttrNoSelect}, Delim: rune(sep[0])})
	}
	c, cancel := ctx()
	defer cancel()
	boxes, err := ss.st.Mailboxes(c, ss.acct.ID)
	if err != nil {
		return internal(err)
	}
	subList, err := ss.st.Subscriptions(c, ss.acct.ID)
	if err != nil {
		return internal(err)
	}
	above := func(name string, into map[string]bool) {
		for i := 1; i < len(name); i++ {
			if strings.HasPrefix(name[i:], sep) {
				into[name[:i]] = true
			}
		}
	}
	byName := map[string]*store.Mailbox{}
	// every level of hierarchy above a mailbox, a mailbox itself or not
	parents := map[string]bool{}
	candidates := map[string]bool{}
	for _, m := range boxes {
		byName[m.Name] = m
		candidates[m.Name] = true
		above(m.Name, parents)
		above(m.Name, candidates)
	}
	subs := map[string]bool{}
	for _, n := range subList {
		subs[n] = true
		// RFC 9051 §6.3.9.1: SUBSCRIBED lists names that don't exist too
		if opts.SelectSubscribed {
			candidates[n] = true
			above(n, candidates)
		}
	}
	names := slices.Sorted(maps.Keys(candidates))

	// match reports whether a pattern matches name, and whether one that does
	// ends with %
	match := func(name string) (bool, bool) {
		matched, percent := false, false
		for _, p := range patterns {
			if p := store.CanonicalName(ref+p, sep); store.MatchPattern(p, name, sep) {
				matched, percent = true, percent || strings.HasSuffix(p, "%")
			}
		}
		return matched, percent
	}
	// RFC 5258 §3.5: RECURSIVEMATCH reports a name whose subscribed
	// descendant the patterns don't match themselves
	subscribedBelow := func(name string) bool {
		for n := range subs {
			if strings.HasPrefix(n, name+sep) {
				if ok, _ := match(n); !ok {
					return true
				}
			}
		}
		return false
	}
	returnSub := opts.ReturnSubscribed || opts.SelectSubscribed
	for _, name := range names {
		matched, percent := match(name)
		if !matched {
			continue
		}
		m, sub := byName[name], subs[name]
		data := &imap.ListData{Delim: rune(sep[0]), Mailbox: name}
		switch {
		case m != nil && (!opts.SelectSubscribed || sub) && (!opts.SelectSpecialUse || m.SpecialUse != ""):
			data.Attrs = listAttrs(m, parents[name], sub && returnSub)
		case m == nil && sub && opts.SelectSubscribed && !opts.SelectSpecialUse:
			data.Attrs = nonExistentAttrs(parents[name], true)
		case opts.SelectRecursiveMatch && opts.SelectSubscribed && subscribedBelow(name):
			data.ChildInfo = &imap.ListDataChildInfo{Subscribed: true}
			if m == nil {
				data.Attrs = nonExistentAttrs(parents[name], sub)
			} else {
				data.Attrs = listAttrs(m, parents[name], sub)
			}
		case m == nil && percent && !opts.SelectSubscribed && !opts.SelectSpecialUse:
			// RFC 9051 §6.3.9: levels of hierarchy % matches that aren't mailboxes
			data.Attrs = []imap.MailboxAttr{imap.MailboxAttrNoSelect, imap.MailboxAttrHasChildren}
			if sub && returnSub {
				data.Attrs = append(data.Attrs, imap.MailboxAttrSubscribed)
			}
		default:
			continue
		}
		if m != nil && opts.ReturnStatus != nil {
			if data.Status, err = ss.status(m, opts.ReturnStatus); err != nil {
				return err
			}
		}
		if err := w.WriteList(data); err != nil {
			return err
		}
	}
	return nil
}

func listAttrs(m *store.Mailbox, children, subscribed bool) []imap.MailboxAttr {
	attrs := []imap.MailboxAttr{imap.MailboxAttrHasNoChildren}
	if children {
		attrs[0] = imap.MailboxAttrHasChildren
	}
	if m.SpecialUse != "" {
		attrs = append(attrs, imap.MailboxAttr(m.SpecialUse))
	}
	if subscribed {
		attrs = append(attrs, imap.MailboxAttrSubscribed)
	}
	return attrs
}

// nonExistentAttrs describes a listed name that isn't a mailbox: a
// subscription that outlived it, or a level above a subscribed name.
func nonExistentAttrs(children, subscribed bool) []imap.MailboxAttr {
	attrs := []imap.MailboxAttr{imap.MailboxAttrNonExistent}
	if children {
		attrs = append(attrs, imap.MailboxAttrHasChildren)
	}
	if subscribed {
		attrs = append(attrs, imap.MailboxAttrSubscribed)
	}
	return attrs
}

func (ss *session) Status(name string, opts *imap.StatusOptions) (*imap.StatusData, error) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	m, err := ss.mailbox(name)
	if err != nil {
		return nil, err
	}
	return ss.status(m, opts)
}

func (ss *session) status(m *store.Mailbox, opts *imap.StatusOptions) (*imap.StatusData, error) {
	c, cancel := ctx()
	defer cancel()
	n, err := ss.st.Counts(c, ss.acct.ID, m)
	if err != nil {
		return nil, internal(err)
	}
	d := &imap.StatusData{Mailbox: m.Name}
	if opts.NumMessages {
		d.NumMessages = &n.Messages
	}
	if opts.NumRecent {
		zero := uint32(0)
		d.NumRecent = &zero
	}
	if opts.UIDNext {
		d.UIDNext = imap.UID(m.UIDNext)
	}
	if opts.UIDValidity {
		d.UIDValidity = m.UIDValidity
	}
	if opts.NumUnseen {
		d.NumUnseen = &n.Unseen
	}
	if opts.NumDeleted {
		d.NumDeleted = &n.Deleted
	}
	if opts.Size {
		d.Size = &n.Size
	}
	if opts.AppendLimit {
		l := ss.AppendLimit()
		d.AppendLimit = &l
	}
	return d, nil
}

func (ss *session) Append(name string, r imap.LiteralReader, opts *imap.AppendOptions) (*imap.AppendData, error) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	flags, err := flagStrings(opts.Flags)
	if err != nil {
		return nil, err
	}
	m, err := ss.mailbox(name)
	if err != nil {
		var ie *imap.Error
		if errors.As(err, &ie) && ie.Code == imap.ResponseCodeNonExistent {
			return nil, no(imap.ResponseCodeTryCreate, "No such mailbox")
		}
		return nil, err
	}
	if m.Virtual != "" {
		return nil, storeErr(store.ErrVirtual)
	}
	raw, err := msg.ReadNormalized(r, ss.s.Core.MaxSize)
	if errors.Is(err, msg.ErrTooBig) {
		return nil, no(imap.ResponseCodeTooBig, "Message too big")
	}
	if err != nil {
		return nil, err
	}
	if _, err := io.Copy(io.Discard, r); err != nil {
		return nil, err
	}
	date := opts.Time
	if date.IsZero() {
		date = time.Now()
	}
	p, err := core.Prepare(raw)
	if err != nil {
		return nil, internal(err)
	}
	c, cancel := ctx()
	defer cancel()
	saved, err := ss.s.Core.Save(c, ss.acct, []core.Placement{{Mailbox: m, Flags: flags}}, p, date)
	if err != nil {
		return nil, storeErr(err)
	}
	ss.s.Core.Learn(ss.acct, nil, m, []string{saved[0].BlobKey})
	return &imap.AppendData{UID: imap.UID(saved[0].UID), UIDValidity: saved[0].UIDValidity}, nil
}

// flagStrings turns a client's flags into stored ones. \Recent can't be set;
// other flags starting with \ that aren't system flags are refused, since
// servers must not echo them (RFC 9051 §9, flag-extension).
func flagStrings(flags []imap.Flag) ([]string, error) {
	out := make([]string, 0, len(flags))
	for _, f := range flags {
		if f == flagRecent {
			continue
		}
		if strings.HasPrefix(string(f), `\`) && !slices.ContainsFunc(systemFlags, func(s imap.Flag) bool { return strings.EqualFold(string(s), string(f)) }) {
			return nil, &imap.Error{Type: imap.StatusResponseTypeBad, Text: "Unknown system flag " + string(f)}
		}
		out = append(out, string(f))
	}
	return out, nil
}

func imapFlags(flags []string) []imap.Flag {
	out := make([]imap.Flag, len(flags))
	for i, f := range flags {
		out[i] = imap.Flag(f)
	}
	return out
}
