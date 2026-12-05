package maildir

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/import-shiburin/fubako/internal/core"
	"github.com/import-shiburin/fubako/internal/directory"
	"github.com/import-shiburin/fubako/internal/store"
)

var letterFor = map[string]byte{}

func init() {
	for l, f := range flagLetters {
		letterFor[f] = l
	}
}

// Export writes a as a Maildir++ tree Dovecot reads as is: same UIDVALIDITY,
// UIDs, flags, keywords, subscriptions and sieve scripts.
func Export(ctx context.Context, c *core.Core, a *directory.Account, out string) error {
	if ents, err := os.ReadDir(out); err == nil && len(ents) > 0 {
		return fmt.Errorf("%s is not empty", out)
	}
	st := c.Store(a)
	boxes, err := st.Mailboxes(ctx, a.ID)
	if err != nil {
		return err
	}
	sep := st.Separator()
	virtual := map[string]bool{}
	for _, m := range boxes {
		if m.Virtual != "" {
			virtual[m.Name] = true
			continue
		}
		dir := out
		if m.Name != store.Inbox {
			parts := strings.Split(m.Name, sep)
			for i, p := range parts {
				parts[i] = encodeUTF7(p)
			}
			dir = filepath.Join(out, "."+strings.Join(parts, "."))
		}
		n, err := exportMailbox(ctx, c, a, m, dir, m.Name != store.Inbox)
		if err != nil {
			return fmt.Errorf("%s: %w", m.Name, err)
		}
		slog.Info("maildir: exported", "account", a.Name, "mailbox", m.Name, "messages", n)
	}
	names, err := st.Subscriptions(ctx, a.ID)
	if err != nil {
		return err
	}
	var subs []string
	for _, n := range names {
		// fubako's virtual mailboxes aren't in the Maildir
		if !virtual[n] {
			subs = append(subs, strings.ReplaceAll(n, sep, "\t"))
		}
	}
	sort.Strings(subs)
	if err := os.WriteFile(filepath.Join(out, "subscriptions"), []byte("V\t2\n\n"+strings.Join(subs, "\n")+"\n"), 0o600); err != nil {
		return err
	}
	return exportSieve(ctx, st, a, out)
}

func exportMailbox(ctx context.Context, c *core.Core, a *directory.Account, m *store.Mailbox, dir string, sub bool) (int, error) {
	for _, d := range []string{"cur", "new", "tmp"} {
		if err := os.MkdirAll(filepath.Join(dir, d), 0o700); err != nil {
			return 0, err
		}
	}
	if sub {
		if err := os.WriteFile(filepath.Join(dir, "maildirfolder"), nil, 0o600); err != nil {
			return 0, err
		}
	}
	st := c.Store(a)
	uids, _, err := st.View(ctx, a.ID, m)
	if err != nil {
		return 0, err
	}
	ms, err := st.Messages(ctx, a.ID, m, uids, store.FetchWhat{})
	if err != nil {
		return 0, err
	}
	keywords := map[string]int{}
	var kwOrder []string
	var list strings.Builder
	fmt.Fprintf(&list, "3 V%d N%d\n", m.UIDValidity, m.UIDNext)
	for _, msg := range ms {
		f, err := c.Blobs.Open(ctx, a.ID, msg.BlobKey)
		if err != nil {
			return 0, err
		}
		crlf, err := io.ReadAll(f)
		f.Close()
		if err != nil {
			return 0, err
		}
		lf := bytes.ReplaceAll(crlf, []byte("\r\n"), []byte("\n"))
		// Dovecot's own naming: S= is the size on disk, W= the CRLF size.
		base := fmt.Sprintf("%d.M%dP0.fubako,S=%d,W=%d", msg.InternalDate.Unix(), msg.UID, len(lf), len(crlf))
		var letters []byte
		for _, fl := range msg.Flags {
			if l, ok := letterFor[fl]; ok {
				letters = append(letters, l)
				continue
			}
			k := strings.ToLower(fl)
			i, ok := keywords[k]
			if !ok {
				if len(kwOrder) == 26 {
					slog.Warn("maildir: more than 26 keywords in one mailbox; dropping", "mailbox", m.Name, "keyword", fl)
					continue
				}
				i = len(kwOrder)
				keywords[k] = i
				kwOrder = append(kwOrder, fl)
			}
			letters = append(letters, byte('a'+i))
		}
		sort.Slice(letters, func(i, j int) bool { return letters[i] < letters[j] })
		path := filepath.Join(dir, "cur", base+":2,"+string(letters))
		if err := os.WriteFile(path, lf, 0o600); err != nil {
			return 0, err
		}
		if err := os.Chtimes(path, msg.InternalDate, msg.InternalDate); err != nil {
			return 0, err
		}
		fmt.Fprintf(&list, "%d :%s\n", msg.UID, base)
	}
	if err := os.WriteFile(filepath.Join(dir, "dovecot-uidlist"), []byte(list.String()), 0o600); err != nil {
		return 0, err
	}
	if len(kwOrder) > 0 {
		var kw strings.Builder
		for i, k := range kwOrder {
			fmt.Fprintf(&kw, "%d %s\n", i, k)
		}
		if err := os.WriteFile(filepath.Join(dir, "dovecot-keywords"), []byte(kw.String()), 0o600); err != nil {
			return 0, err
		}
	}
	return len(ms), nil
}

func exportSieve(ctx context.Context, st *store.Store, a *directory.Account, out string) error {
	scripts, err := st.Scripts(ctx, a.ID)
	if err != nil || len(scripts) == 0 {
		return err
	}
	if err := os.MkdirAll(filepath.Join(out, "sieve"), 0o700); err != nil {
		return err
	}
	for _, s := range scripts {
		sc, err := st.Script(ctx, a.ID, s.Name)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(out, "sieve", s.Name+".sieve"), sc.Content, 0o600); err != nil {
			return err
		}
		if s.Active {
			if err := os.Symlink(filepath.Join("sieve", s.Name+".sieve"), filepath.Join(out, ".dovecot.sieve")); err != nil {
				return err
			}
		}
	}
	return nil
}
