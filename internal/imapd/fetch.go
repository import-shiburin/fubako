package imapd

import (
	"io"

	"github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapserver"

	"github.com/import-shiburin/fubako/internal/msg"
	"github.com/import-shiburin/fubako/internal/store"
)

// headerOnly reports whether a section can be served from the stored header,
// without the message body.
func headerOnly(s *imap.FetchItemBodySection) bool {
	return len(s.Part) == 0 && s.Specifier == imap.PartSpecifierHeader
}

func (ss *session) Fetch(w *imapserver.FetchWriter, numSet imap.NumSet, opts *imap.FetchOptions) error {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	sel, err := ss.selection()
	if err != nil {
		return err
	}
	idx := ss.resolve(numSet)
	if len(idx) == 0 {
		return nil
	}
	uids := ss.uidsAt(idx)

	what := store.FetchWhat{Header: opts.Envelope, BodyStructure: opts.BodyStructure != nil}
	needBlob := len(opts.BinarySection) > 0 || len(opts.BinarySectionSize) > 0
	setSeen := false
	for _, s := range opts.BodySection {
		if headerOnly(s) {
			what.Header = true
		} else {
			needBlob = true
		}
		setSeen = setSeen || !s.Peek
	}
	for _, s := range opts.BinarySection {
		setSeen = setSeen || !s.Peek
	}
	setSeen = setSeen && !sel.readOnly

	c, cancel := ctx()
	defer cancel()
	if setSeen {
		// RFC 9051 §6.4.5: fetching a body without PEEK sets \Seen
		changed, err := ss.st.UpdateFlags(c, ss.acct.ID, sel.box.ID, uids, store.FlagsAdd, []string{store.FlagSeen})
		if err != nil {
			return storeErr(err)
		}
		for _, ch := range changed {
			sel.own[ch.ModSeq] = true
		}
	}
	ms, err := ss.st.Messages(c, ss.acct.ID, sel.box, uids, what)
	if err != nil {
		return internal(err)
	}
	// go-imap quotes 8-bit strings once these are enabled (imapserver/conn.go)
	enabled := ss.conn.EnabledCaps()
	utf8 := enabled.Has(imap.CapIMAP4rev2) || enabled.Has(imap.CapUTF8Accept)
	byUID := make(map[uint32]*store.Message, len(ms))
	for i := range ms {
		byUID[ms[i].UID] = &ms[i]
	}
	for _, i := range idx {
		m := byUID[sel.uids[i]]
		if m == nil {
			// expunged elsewhere; the client hears about it at the next legal point
			continue
		}
		if err := ss.fetchOne(w, uint32(i+1), m, opts, setSeen, needBlob, utf8); err != nil {
			return err
		}
	}
	return nil
}

func (ss *session) fetchOne(w *imapserver.FetchWriter, seq uint32, m *store.Message, opts *imap.FetchOptions, flags, needBlob, utf8 bool) error {
	// what can fail comes first: a FETCH response can't be taken back
	var bs imap.BodyStructure
	if opts.BodyStructure != nil {
		var err error
		if bs, err = msg.UnmarshalBodyStructure(m.BodyStructure); err != nil {
			return internal(err)
		}
		if utf8 {
			msg.ValidBodyStructure(bs)
		}
	}
	var raw []byte
	if needBlob {
		c, cancel := ctx()
		var err error
		raw, err = ss.s.Core.Blobs.Read(c, ss.acct.ID, m.BlobKey)
		cancel()
		if err != nil {
			return internal(err)
		}
	}
	binary := make([][]byte, len(opts.BinarySection))
	for i, s := range opts.BinarySection {
		var err error
		if binary[i], err = msg.BinarySection(raw, s.Part, s.Partial); err != nil {
			return unknownCTE()
		}
	}
	sizes := make([]uint32, len(opts.BinarySectionSize))
	for i, s := range opts.BinarySectionSize {
		data, err := msg.BinarySection(raw, s.Part, nil)
		if err != nil {
			return unknownCTE()
		}
		sizes[i] = uint32(len(data))
	}

	rw := w.CreateMessage(seq)
	rw.WriteUID(imap.UID(m.UID))
	if opts.Flags || flags {
		rw.WriteFlags(imapFlags(m.Flags))
	}
	if opts.InternalDate {
		rw.WriteInternalDate(m.InternalDate)
	}
	if opts.RFC822Size {
		rw.WriteRFC822Size(m.Size)
	}
	if opts.Envelope {
		env := msg.Envelope(msg.ParseHeader(m.Header))
		if utf8 {
			msg.ValidEnvelope(env)
		}
		rw.WriteEnvelope(env)
	}
	if bs != nil {
		rw.WriteBodyStructure(bs)
	}
	for _, s := range opts.BodySection {
		src := raw
		if headerOnly(s) {
			src = m.Header
		}
		data := msg.Section(src, s)
		if err := writeLiteral(rw.WriteBodySection(s, int64(len(data))), data); err != nil {
			return err
		}
	}
	for i, s := range opts.BinarySection {
		if err := writeLiteral(rw.WriteBinarySection(s, int64(len(binary[i]))), binary[i]); err != nil {
			return err
		}
	}
	for i, s := range opts.BinarySectionSize {
		rw.WriteBinarySectionSize(s, sizes[i])
	}
	return rw.Close()
}

// unknownCTE fails a BINARY fetch whose transfer encoding can't be removed
// (RFC 3516 §4.3).
func unknownCTE() error {
	return no(imap.ResponseCodeUnknownCTE, "Unknown Content-Transfer-Encoding")
}

func writeLiteral(wc io.WriteCloser, data []byte) error {
	_, err := wc.Write(data)
	if cerr := wc.Close(); err == nil {
		err = cerr
	}
	return err
}

func (ss *session) Store(w *imapserver.FetchWriter, numSet imap.NumSet, flags *imap.StoreFlags, _ *imap.StoreOptions) error {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	sel, err := ss.selection()
	if err != nil {
		return err
	}
	set, err := flagStrings(flags.Flags)
	if err != nil {
		return err
	}
	if sel.readOnly {
		return no(imap.ResponseCodeCannot, "Mailbox is read-only")
	}
	idx := ss.resolve(numSet)
	if len(idx) == 0 {
		return nil
	}
	uids := ss.uidsAt(idx)
	op := map[imap.StoreFlagsOp]store.StoreOp{
		imap.StoreFlagsSet: store.FlagsSet, imap.StoreFlagsAdd: store.FlagsAdd, imap.StoreFlagsDel: store.FlagsRemove,
	}[flags.Op]
	c, cancel := ctx()
	defer cancel()
	changed, err := ss.st.UpdateFlags(c, ss.acct.ID, sel.box.ID, uids, op, set)
	if err != nil {
		return storeErr(err)
	}
	for _, ch := range changed {
		sel.own[ch.ModSeq] = true
	}
	if flags.Silent {
		return nil
	}
	ms, err := ss.st.Messages(c, ss.acct.ID, sel.box, uids, store.FetchWhat{})
	if err != nil {
		return internal(err)
	}
	for _, m := range ms {
		i := sel.index(m.UID)
		if i < 0 {
			continue
		}
		rw := w.CreateMessage(uint32(i + 1))
		rw.WriteUID(imap.UID(m.UID))
		rw.WriteFlags(imapFlags(m.Flags))
		if err := rw.Close(); err != nil {
			return err
		}
	}
	return nil
}

func (ss *session) destination(name string) (*store.Mailbox, error) {
	m, err := ss.mailbox(name)
	if err != nil {
		return nil, no(imap.ResponseCodeTryCreate, "No such mailbox")
	}
	if m.Virtual != "" {
		return nil, storeErr(store.ErrVirtual)
	}
	return m, nil
}

// copyData is the COPYUID response code, nil when nothing was copied (RFC 9051
// §6.4.9: nonexistent UIDs are ignored, the command still succeeds).
func copyData(validity uint32, from, to []uint32) *imap.CopyData {
	if len(from) == 0 {
		return nil
	}
	d := &imap.CopyData{UIDValidity: validity}
	for i := range from {
		d.SourceUIDs.AddNum(imap.UID(from[i]))
		d.DestUIDs.AddNum(imap.UID(to[i]))
	}
	return d
}

func (ss *session) Copy(numSet imap.NumSet, dest string) (*imap.CopyData, error) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	sel, err := ss.selection()
	if err != nil {
		return nil, err
	}
	dst, err := ss.destination(dest)
	if err != nil {
		return nil, err
	}
	uids := ss.uidsAt(ss.resolve(numSet))
	if len(uids) == 0 {
		return nil, nil
	}
	c, cancel := ctx()
	defer cancel()
	from, to, validity, err := ss.s.Core.Copy(c, ss.acct, sel.box, uids, dst)
	if err != nil {
		return nil, storeErr(err)
	}
	return copyData(validity, from, to), nil
}

func (ss *session) Move(w *imapserver.MoveWriter, numSet imap.NumSet, dest string) error {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	sel, err := ss.selection()
	if err != nil {
		return err
	}
	if sel.readOnly {
		return no(imap.ResponseCodeCannot, "Mailbox is read-only")
	}
	dst, err := ss.destination(dest)
	if err != nil {
		return err
	}
	uids := ss.uidsAt(ss.resolve(numSet))
	if len(uids) == 0 {
		return nil
	}
	c, cancel := ctx()
	defer cancel()
	from, to, validity, err := ss.s.Core.Move(c, ss.acct, sel.box, uids, dst)
	if err != nil {
		return storeErr(err)
	}
	if d := copyData(validity, from, to); d != nil {
		if err := w.WriteCopyData(d); err != nil {
			return err
		}
	}
	for _, u := range from {
		if i := sel.index(u); i >= 0 {
			if err := w.WriteExpunge(uint32(i + 1)); err != nil {
				return err
			}
			sel.remove(i)
		}
	}
	return nil
}
