// Package maildir moves accounts between fubako and Dovecot's Maildir++
// format, keeping UIDVALIDITY, UIDs, flags and keywords so that clients don't
// notice the switch.
package maildir

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/import-shiburin/fubako/internal/core"
	"github.com/import-shiburin/fubako/internal/directory"
	"github.com/import-shiburin/fubako/internal/msg"
	"github.com/import-shiburin/fubako/internal/store"
)

// flagLetters are the Maildir info flags (cr.yp.to/proto/maildir.html);
// P (passed) has no IMAP flag.
var flagLetters = map[byte]string{
	'D': store.FlagDraft, 'F': store.FlagFlagged, 'R': store.FlagAnswered, 'S': store.FlagSeen, 'T': store.FlagDeleted,
}

type folder struct {
	name        string
	dir         string
	uidValidity uint32
	uidNext     uint32
	known       map[string]uint32 // base name -> UID, from dovecot-uidlist
	keywords    map[int]string
}

type file struct {
	path  string
	base  string
	flags []string
	mtime time.Time
	uid   uint32
}

// splitInfo splits a Maildir file name into its base and info. ':' may appear
// as U+F022, Samba's private-use stand-in.
func splitInfo(name string) (base, info string) {
	for _, sep := range []string{":", "\uf022"} {
		if i := strings.LastIndex(name, sep); i >= 0 {
			return name[:i], name[i+len(sep):]
		}
	}
	return name, ""
}

func readFolders(root, sep string) ([]*folder, error) {
	folders := []*folder{{name: store.Inbox, dir: root}}
	ents, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	for _, e := range ents {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), ".") || e.Name() == "." || e.Name() == ".." {
			continue
		}
		// a folder Dovecot was deleting, which its listing skips
		if e.Name() == "..DOVECOT-TRASHED" { // Dovecot's mailbox-list-maildir.c; '.' on disk whatever the IMAP separator
			continue
		}
		// empty folders may have lost cur/, new/ and tmp/ in a copy
		if !anyExists(filepath.Join(root, e.Name()), "cur", "new", "maildirfolder", "dovecot-uidlist") {
			continue
		}
		parts := strings.Split(strings.TrimPrefix(e.Name(), "."), ".")
		for i, p := range parts {
			if parts[i], err = decodeUTF7(p); err != nil {
				return nil, fmt.Errorf("folder %s: %w", e.Name(), err)
			}
		}
		folders = append(folders, &folder{name: strings.Join(parts, sep), dir: filepath.Join(root, e.Name())})
	}
	for _, f := range folders {
		if err := f.readUIDList(); err != nil {
			return nil, fmt.Errorf("%s: %w", f.dir, err)
		}
		if err := f.readKeywords(); err != nil {
			return nil, fmt.Errorf("%s: %w", f.dir, err)
		}
	}
	return folders, nil
}

func anyExists(dir string, names ...string) bool {
	for _, n := range names {
		if _, err := os.Stat(filepath.Join(dir, n)); err == nil {
			return true
		}
	}
	return false
}

// readUIDList parses dovecot-uidlist version 3: a header "3 V<uidvalidity>
// N<next uid> ..." and lines "<uid> [fields] :<base name>".
func (f *folder) readUIDList() error {
	f.known = map[string]uint32{}
	fh, err := os.Open(filepath.Join(f.dir, "dovecot-uidlist"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer fh.Close()
	sc := bufio.NewScanner(fh)
	sc.Buffer(make([]byte, 1<<16), 1<<20)
	if !sc.Scan() {
		return sc.Err()
	}
	hdr := strings.Fields(sc.Text())
	if len(hdr) == 0 || hdr[0] != "3" {
		return fmt.Errorf("unsupported dovecot-uidlist version %q", sc.Text())
	}
	for _, h := range hdr[1:] {
		n, err := strconv.ParseUint(h[1:], 10, 32)
		switch {
		case h[0] == 'V' && err == nil:
			f.uidValidity = uint32(n)
		case h[0] == 'N' && err == nil:
			f.uidNext = uint32(n)
		}
	}
	for sc.Scan() {
		line := sc.Text()
		uidStr, rest, ok := strings.Cut(line, " ")
		colon := strings.IndexByte(rest, ':')
		uid, err := strconv.ParseUint(uidStr, 10, 32)
		if !ok || colon < 0 || err != nil {
			return fmt.Errorf("bad dovecot-uidlist line %q", line)
		}
		base, _ := splitInfo(rest[colon+1:])
		f.known[base] = uint32(uid)
	}
	return sc.Err()
}

func (f *folder) readKeywords() error {
	f.keywords = map[int]string{}
	data, err := os.ReadFile(filepath.Join(f.dir, "dovecot-keywords"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, line := range strings.Split(string(data), "\n") {
		idx, kw, ok := strings.Cut(strings.TrimSpace(line), " ")
		n, err := strconv.Atoi(idx)
		if ok && err == nil && n >= 0 && n < 26 {
			f.keywords[n] = kw
		}
	}
	return nil
}

// files lists the folder's messages with their UIDs, giving the ones Dovecot
// hadn't numbered yet the next UIDs in arrival order.
func (f *folder) files() ([]*file, error) {
	var out, unknown []*file
	// A copy that never deletes keeps every name a message had:
	// in new/, then one in cur/ per flag change. Flags mostly accumulate, so
	// the message gets the union.
	seen := map[string]*file{}
	for _, sub := range []string{"cur", "new"} {
		ents, err := os.ReadDir(filepath.Join(f.dir, sub))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		for _, e := range ents {
			if !e.Type().IsRegular() {
				continue
			}
			info, err := e.Info()
			if err != nil {
				return nil, err
			}
			base, mdInfo := splitInfo(e.Name())
			fl := &file{path: filepath.Join(f.dir, sub, e.Name()), base: base, mtime: info.ModTime()}
			if strings.HasPrefix(mdInfo, "2,") {
				for _, c := range []byte(mdInfo[2:]) {
					switch {
					case flagLetters[c] != "":
						fl.flags = append(fl.flags, flagLetters[c])
					case c >= 'a' && c <= 'z' && f.keywords[int(c-'a')] != "":
						fl.flags = append(fl.flags, f.keywords[int(c-'a')])
					}
				}
			}
			if prev := seen[base]; prev != nil {
				prev.flags = store.CanonicalFlags(append(prev.flags, fl.flags...))
				slog.Warn("maildir: message stored under several names, merging their flags", "folder", f.name, "file", base)
				continue
			}
			seen[base] = fl
			if uid, ok := f.known[base]; ok {
				fl.uid = uid
				out = append(out, fl)
			} else {
				unknown = append(unknown, fl)
			}
		}
	}
	// Without a dovecot-uidlist (Dovecot never opened the folder) UIDs follow
	// arrival order, and the mailbox keeps whatever UIDVALIDITY it gets first.
	next := max(f.uidNext, 1)
	for _, fl := range out {
		next = max(next, fl.uid+1)
	}
	sort.Slice(unknown, func(i, j int) bool { return unknown[i].mtime.Before(unknown[j].mtime) })
	for _, fl := range unknown {
		fl.uid = next
		next++
	}
	f.uidNext = next
	out = append(out, unknown...)
	sort.Slice(out, func(i, j int) bool { return out[i].uid < out[j].uid })
	return out, nil
}

func readSubscriptions(root, sep string) ([]string, error) {
	data, err := os.ReadFile(filepath.Join(root, "subscriptions"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(data), "\n")
	// version 2 files start with "V\t2" and a blank line, and separate
	// hierarchy levels with a tab
	if len(lines) > 0 && strings.HasPrefix(lines[0], "V\t") {
		lines = lines[1:]
	}
	var out []string
	for _, l := range lines {
		l = strings.TrimSpace(strings.ReplaceAll(l, "\t", sep))
		if l == "" {
			continue
		}
		if dec, err := decodeUTF7(l); err == nil {
			l = dec
		}
		out = append(out, store.CanonicalName(l, sep))
	}
	return out, nil
}

const importWorkers = 16

// Import copies a Maildir++ account into a. It can run again: messages it
// already copied are only brought up to date, and messages gone from the
// Maildir are expunged, so a final run right before the cutover catches up.
func Import(ctx context.Context, c *core.Core, a *directory.Account, root string) error {
	if err := c.CheckRecorded(ctx, a); err != nil {
		return err
	}
	st := c.Store(a)
	sep := st.Separator()
	folders, err := readFolders(root, sep)
	if err != nil {
		return err
	}
	subs, err := readSubscriptions(root, sep)
	if err != nil {
		return err
	}
	special := map[string]string{}
	for _, d := range c.Defaults {
		special[d.Name] = d.SpecialUse
	}
	for _, f := range folders {
		files, err := f.files()
		if err != nil {
			return fmt.Errorf("%s: %w", f.dir, err)
		}
		m, err := st.ImportMailbox(ctx, a.ID, store.Mailbox{Name: f.name, UIDValidity: f.uidValidity, SpecialUse: special[f.name]})
		if err != nil {
			return err
		}
		added, updated, removed, err := syncFolder(ctx, c, a, m, files)
		if err == nil {
			err = st.ImportDone(ctx, a.ID, m.ID, f.uidNext)
		}
		if err != nil {
			return fmt.Errorf("%s: %w", f.name, err)
		}
		slog.Info("maildir: imported", "account", a.Name, "mailbox", f.name, "uidvalidity", m.UIDValidity,
			"messages", len(files), "added", added, "flags updated", updated, "expunged", removed)
	}
	// on top of the default folders' subscriptions; never removes one
	for _, name := range subs {
		if err := st.SetSubscribed(ctx, a.ID, name, true); err != nil {
			return fmt.Errorf("subscription %q: %w", name, err)
		}
	}
	return importSieve(ctx, c, a, root)
}

func syncFolder(ctx context.Context, c *core.Core, a *directory.Account, m *store.Mailbox, files []*file) (added, updated, removed int, err error) {
	// Messages fubako saved there itself took UIDs the Maildir may give other
	// messages, and syncing would expunge them.
	if m.UIDNext > max(m.ImportUIDNext, 1) {
		return 0, 0, 0, fmt.Errorf("fubako saved messages into %s since it was imported; refusing to sync it", m.Name)
	}
	st := c.Store(a)
	present, _, err := st.View(ctx, a.ID, m)
	if err != nil {
		return 0, 0, 0, err
	}
	have := map[uint32]bool{}
	for _, u := range present {
		have[u] = true
	}
	src := map[uint32]*file{}
	var todo []*file
	for _, fl := range files {
		src[fl.uid] = fl
		if !have[fl.uid] {
			if fl.uid < m.UIDNext {
				slog.Warn("maildir: skipping a message whose UID was already used here", "mailbox", m.Name, "uid", fl.uid)
				continue
			}
			todo = append(todo, fl)
		}
	}

	// flags of messages copied before
	if len(present) > 0 {
		ms, err := st.Messages(ctx, a.ID, m, present, store.FetchWhat{})
		if err != nil {
			return 0, 0, 0, err
		}
		var gone []uint32
		for _, cur := range ms {
			fl := src[cur.UID]
			if fl == nil {
				gone = append(gone, cur.UID)
				continue
			}
			if strings.Join(store.CanonicalFlags(fl.flags), " ") != strings.Join(cur.Flags, " ") {
				if _, err := st.UpdateFlags(ctx, a.ID, m.ID, []uint32{cur.UID}, store.FlagsSet, fl.flags); err != nil {
					return 0, 0, 0, err
				}
				updated++
			}
		}
		if len(gone) > 0 {
			if _, err := st.UpdateFlags(ctx, a.ID, m.ID, gone, store.FlagsAdd, []string{store.FlagDeleted}); err != nil {
				return 0, 0, 0, err
			}
			out, err := st.Expunge(ctx, a.ID, m.ID, gone)
			if err != nil {
				return 0, 0, 0, err
			}
			removed = len(out)
		}
	}

	// new messages, uploaded in parallel and inserted in UID order
	const batch = 200
	for len(todo) > 0 {
		n := min(len(todo), batch)
		news, err := upload(ctx, c, a, m, todo[:n])
		if err != nil {
			return added, updated, removed, err
		}
		if _, _, err := st.Insert(ctx, a.ID, m.ID, news); err != nil {
			c.Discard(a, blobKeys(news), err)
			return added, updated, removed, err
		}
		added += n
		todo = todo[n:]
	}
	return added, updated, removed, nil
}

func upload(ctx context.Context, c *core.Core, a *directory.Account, m *store.Mailbox, files []*file) ([]store.NewMessage, error) {
	news := make([]store.NewMessage, len(files))
	errs := make([]error, len(files))
	work := make(chan int)
	var wg sync.WaitGroup
	for w := 0; w < importWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range work {
				fl := files[i]
				data, err := os.ReadFile(fl.path)
				if err != nil {
					errs[i] = err
					continue
				}
				raw := msg.Normalize(data)
				p, err := core.Prepare(raw)
				if err != nil {
					errs[i] = fmt.Errorf("%s: %w", fl.path, err)
					continue
				}
				id := core.NewBlobID()
				if err := c.Blobs.Put(ctx, a.ID, id, raw, store.ObjectMeta{Mailbox: m.ID, MailboxName: m.Name, InternalDate: fl.mtime}); err != nil {
					errs[i] = err
					continue
				}
				news[i] = store.NewMessage{
					UID: fl.uid, BlobKey: id, Flags: fl.flags, InternalDate: fl.mtime, Size: int64(len(raw)),
					Header: p.Header, BodyStructure: p.BodyStructure, Text: p.Text,
				}
			}
		}()
	}
	for i := range files {
		work <- i
	}
	close(work)
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		c.Discard(a, blobKeys(news), err)
		return nil, err
	}
	return news, nil
}

// blobKeys lists the objects of messages that were uploaded.
func blobKeys(news []store.NewMessage) []string {
	var out []string
	for _, nm := range news {
		if nm.BlobKey != "" {
			out = append(out, nm.BlobKey)
		}
	}
	return out
}

// importSieve copies ~/sieve/*.sieve; ~/.dovecot.sieve names the active one.
func importSieve(ctx context.Context, c *core.Core, a *directory.Account, root string) error {
	st := c.Store(a)
	paths, err := filepath.Glob(filepath.Join(root, "sieve", "*.sieve"))
	if err != nil || len(paths) == 0 {
		return err
	}
	active := ""
	if target, err := os.Readlink(filepath.Join(root, ".dovecot.sieve")); err == nil {
		active = strings.TrimSuffix(filepath.Base(target), ".sieve")
	} else if len(paths) == 1 {
		active = strings.TrimSuffix(filepath.Base(paths[0]), ".sieve")
	}
	for _, p := range paths {
		src, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		name := strings.TrimSuffix(filepath.Base(p), ".sieve")
		if err := st.PutScript(ctx, a.ID, name, src); err != nil {
			return err
		}
		slog.Info("maildir: imported sieve script", "account", a.Name, "script", name, "active", name == active)
	}
	if active != "" {
		return st.SetActive(ctx, a.ID, active)
	}
	if len(paths) > 1 {
		slog.Warn("maildir: several sieve scripts and no .dovecot.sieve link; none activated", "account", a.Name)
	}
	return nil
}
