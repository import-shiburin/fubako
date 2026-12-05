package rebuild_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/import-shiburin/fubako/internal/blob"
	"github.com/import-shiburin/fubako/internal/config"
	"github.com/import-shiburin/fubako/internal/core"
	"github.com/import-shiburin/fubako/internal/directory"
	"github.com/import-shiburin/fubako/internal/maildir"
	"github.com/import-shiburin/fubako/internal/rebuild"
	"github.com/import-shiburin/fubako/internal/server"
	"github.com/import-shiburin/fubako/internal/store"
	"github.com/import-shiburin/fubako/internal/testenv"
)

func TestMain(m *testing.M) { testenv.Main(m) }

const acctName = "me@example.org"

// writeMaildir builds a small Dovecot Maildir++ account: numbered messages,
// keywords, a mUTF-7 folder, a message Dovecot hasn't numbered yet, one under
// two names, subscriptions and an active sieve script.
func writeMaildir(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	write := func(path, content string, mtime time.Time) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		if !mtime.IsZero() {
			os.Chtimes(path, mtime, mtime)
		}
	}
	mail := func(subject string) string {
		return "From: a@example.net\nSubject: " + subject + "\nMessage-ID: <" + uuid.NewString() + "@x>\n\nbody of " + subject + "\n"
	}
	day := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	write(filepath.Join(root, "dovecot-uidlist"), "3 V1709612028 N8 G0123456789abcdef0123456789abcdef\n5 :1.M1P1.host,S=1,W=1\n7 :2.M2P2.host,S=1,W=1\n", time.Time{})
	write(filepath.Join(root, "dovecot-keywords"), "0 $Forwarded\n1 NonJunk\n", time.Time{})
	write(filepath.Join(root, "cur", "1.M1P1.host,S=1,W=1:2,RSa"), mail("one"), day)
	// ':' stored as U+F022
	write(filepath.Join(root, "cur", "2.M2P2.host,S=1,W=1\uf0222,Fb"), mail("two"), day.Add(time.Hour))
	write(filepath.Join(root, "new", "3.M3P3.host"), mail("three, not yet numbered"), day.Add(2*time.Hour))
	// 받은 메일 in modified UTF-7
	folder := filepath.Join(root, ".Archive.&vBvHQA- &ulTHfA-")
	write(filepath.Join(folder, "dovecot-uidlist"), "3 V1709612099 N3\n2 :9.M9P9.host,S=1,W=1\n", time.Time{})
	write(filepath.Join(folder, "maildirfolder"), "", time.Time{})
	archived := mail("archived")
	write(filepath.Join(folder, "cur", "9.M9P9.host,S=1,W=1:2,S"), archived, day.Add(3*time.Hour))
	// left by a copy that never deletes: the name before \Seen was set
	write(filepath.Join(folder, "cur", "9.M9P9.host,S=1,W=1:2,"), archived, day.Add(3*time.Hour))
	write(filepath.Join(root, ".Trash", "cur", "10.M1P1.host:2,ST"), mail("trashed"), day.Add(4*time.Hour))
	// emptied in Dovecot, which keeps counting UIDs
	write(filepath.Join(root, ".Empty", "dovecot-uidlist"), "3 V1709612101 N500\n", time.Time{})
	write(filepath.Join(root, ".Empty", "maildirfolder"), "", time.Time{})
	// left by a folder deletion Dovecot didn't finish
	write(filepath.Join(root, "..DOVECOT-TRASHED", "maildirfolder"), "", time.Time{})
	write(filepath.Join(root, "..DOVECOT-TRASHED", "dovecot-uidlist"), "3 V1709612100 N1\n", time.Time{})
	write(filepath.Join(root, "subscriptions"), "V\t2\n\nArchive\t&vBvHQA- &ulTHfA-\nTrash\n", time.Time{})
	write(filepath.Join(root, "sieve", "roundcube.sieve"), "require [\"fileinto\"];\nif header :contains \"subject\" \"x\" { fileinto \"Trash\"; }\n", time.Time{})
	return root
}

type state struct {
	Mailbox    string
	UID        uint32
	Flags      string
	Date       int64
	Subscribed bool
}

func dump(t *testing.T, s *server.Server, a *directory.Account) []state {
	t.Helper()
	ctx := context.Background()
	st := s.Core.Store(a)
	boxes, err := st.Mailboxes(ctx, a.ID)
	if err != nil {
		t.Fatal(err)
	}
	subs, err := st.Subscriptions(ctx, a.ID)
	if err != nil {
		t.Fatal(err)
	}
	var out []state
	for _, m := range boxes {
		if m.Virtual != "" {
			continue
		}
		uids, _, err := st.View(ctx, a.ID, m)
		if err != nil {
			t.Fatal(err)
		}
		ms, err := st.Messages(ctx, a.ID, m, uids, store.FetchWhat{})
		if err != nil {
			t.Fatal(err)
		}
		for _, msg := range ms {
			out = append(out, state{m.Name, msg.UID, strings.Join(msg.Flags, " "), msg.InternalDate.Unix(), slices.Contains(subs, m.Name)})
		}
	}
	sort.Slice(out, func(i, j int) bool { return fmt.Sprint(out[i]) < fmt.Sprint(out[j]) })
	return out
}

func open(t *testing.T, cfg *config.Config) (*server.Server, *directory.Account) {
	t.Helper()
	s, err := server.Open(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s, s.Core.Dir.ByName(acctName)
}

// newConfig returns a configuration on driver's engine and a function that
// swaps its database for an empty one, as after losing it.
func newConfig(t *testing.T, driver, sep string) (*config.Config, func(*testing.T)) {
	t.Helper()
	testenv.S3Env(t)
	endpoint, bucket := testenv.S3(t)
	dir := t.TempDir()
	shard := config.Shard{Name: "main", Driver: "sqlite", Path: filepath.Join(dir, "main.db")}
	lose := func(*testing.T) {
		for _, f := range []string{"main.db", "main.db-wal", "main.db-shm"} {
			os.Remove(filepath.Join(dir, f))
		}
	}
	if driver == "postgres" {
		t.Setenv("FUBAKO_TEST_DSN", testenv.Postgres(t))
		shard = config.Shard{Name: "main", Driver: "postgres", DSNEnv: "FUBAKO_TEST_DSN"}
		lose = func(t *testing.T) { t.Setenv("FUBAKO_TEST_DSN", testenv.Postgres(t)) }
	}
	cfg := &config.Config{
		Hostname: "mail.example.org", HierarchySeparator: sep,
		Storage: config.Storage{CacheDir: filepath.Join(dir, "cache"), CacheSize: 1 << 30,
			S3: config.S3{Bucket: bucket, Region: testenv.S3Region, Endpoint: endpoint, PathStyle: true}},
		Shards:     []config.Shard{shard},
		Accounts:   []config.Account{{ID: uuid.NewString(), Name: acctName, Password: directory.HashPassword("x"), Addresses: []string{acctName}}},
		SpecialUse: []config.SpecialUse{{Name: "Trash", Use: `\Trash`}, {Name: "Sent", Use: `\Sent`}},
		Virtual:    []config.Virtual{{Name: "Virtual" + sep + "All", SpecialUse: `\All`, Match: "all", Exclude: []string{"Trash", "Trash" + sep + "*"}}},
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	return cfg, lose
}

func TestImportExportRebuild(t *testing.T) {
	for _, driver := range []string{"sqlite", "postgres"} {
		t.Run(driver, func(t *testing.T) { importExportRebuild(t, driver) })
	}
}

func importExportRebuild(t *testing.T, driver string) {
	cfg, lose := newConfig(t, driver, ".")
	ctx := context.Background()
	src := writeMaildir(t)

	s, a := open(t, cfg)
	if err := maildir.Import(ctx, s.Core, a, src); err != nil {
		t.Fatal(err)
	}
	// a second run changes nothing
	if err := maildir.Import(ctx, s.Core, a, src); err != nil {
		t.Fatal(err)
	}
	imported := dump(t, s, a)
	want := []state{
		{"Archive.받은 메일", 2, `\Seen`, 1772334000, true},
		{"INBOX", 5, `$Forwarded \Answered \Seen`, 1772323200, true},
		{"INBOX", 7, `NonJunk \Flagged`, 1772326800, true},
		{"INBOX", 8, ``, 1772330400, true},
		{"Trash", 1, `\Deleted \Seen`, 1772337600, true},
	}
	sort.Slice(want, func(i, j int) bool { return fmt.Sprint(want[i]) < fmt.Sprint(want[j]) })
	if !reflect.DeepEqual(imported, want) {
		t.Fatalf("imported\n got %+v\nwant %+v", imported, want)
	}
	inbox, _ := s.Core.Store(a).MailboxByName(ctx, a.ID, "INBOX")
	if inbox.UIDValidity != 1709612028 || inbox.UIDNext != 9 {
		t.Fatalf("INBOX identity %+v", inbox)
	}
	// RFC 9051 §2.3.1.1: the UIDs Dovecot gave expunged messages stay used
	if empty, _ := s.Core.Store(a).MailboxByName(ctx, a.ID, "Empty"); empty == nil || empty.UIDValidity != 1709612101 || empty.UIDNext != 500 {
		t.Fatalf("emptied folder identity %+v", empty)
	}
	if act, _ := s.Core.Store(a).ActiveScript(ctx, a.ID); act == nil || act.Name != "roundcube" {
		t.Fatalf("active script %+v", act)
	}
	all, _ := s.Core.Store(a).MailboxByName(ctx, a.ID, "Virtual.All")
	if uids, _, _ := s.Core.Store(a).View(ctx, a.ID, all); len(uids) != 4 {
		t.Fatalf("Virtual.All has %d messages", len(uids))
	}
	boxes, _ := s.Core.Store(a).Mailboxes(ctx, a.ID)
	for _, m := range boxes {
		if strings.Contains(m.Name, "DOVECOT-TRASHED") {
			t.Fatalf("imported Dovecot's trash dir as %q", m.Name)
		}
	}

	// export and import the export: nothing changes
	out := filepath.Join(t.TempDir(), "export")
	if err := maildir.Export(ctx, s.Core, a, out); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(out, "dovecot-uidlist")); err != nil || !strings.HasPrefix(string(b), "3 V1709612028 N9\n") {
		t.Fatalf("exported uidlist %q %v", b, err)
	}
	if target, err := os.Readlink(filepath.Join(out, ".dovecot.sieve")); err != nil || target != "sieve/roundcube.sieve" {
		t.Fatalf("active script link %q %v", target, err)
	}

	// a subscription outlives its folder, and a default folder can lose its own
	st := s.Core.Store(a)
	if err := st.SetSubscribed(ctx, a.ID, "Empty", true); err != nil {
		t.Fatal(err)
	}
	if err := st.DeleteMailbox(ctx, a.ID, "Empty"); err != nil {
		t.Fatal(err)
	}
	if err := st.SetSubscribed(ctx, a.ID, "Sent", false); err != nil {
		t.Fatal(err)
	}
	subs, _ := st.Subscriptions(ctx, a.ID)
	if want := []string{"Archive.받은 메일", "Empty", "INBOX", "Trash", "Virtual.All"}; !reflect.DeepEqual(subs, want) {
		t.Fatalf("subscriptions %q, want %q", subs, want)
	}
	if err := s.Core.WriteSnapshot(ctx, st, a.ID); err != nil {
		t.Fatal(err)
	}
	s.Close()

	// the database is gone; the objects and the snapshot are left
	for _, mode := range []struct {
		name     string
		snapshot bool
		subs     []string
	}{
		{"snapshot", true, subs},
		// the default folders' and every folder recovered from objects
		{"objects-only", false, []string{"Archive.받은 메일", "INBOX", "Sent", "Trash", "Virtual.All"}},
	} {
		t.Run(mode.name, func(t *testing.T) {
			lose(t)
			s, a := open(t, cfg)
			if err := s.Core.CheckRecorded(ctx, a); err == nil || !strings.Contains(err.Error(), "rebuild") {
				t.Fatalf("serving an account whose rows are gone: %v", err)
			}
			if err := rebuild.Account(ctx, s.Core, a, mode.snapshot); err != nil {
				t.Fatal(err)
			}
			if err := s.Core.CheckRecorded(ctx, a); err != nil {
				t.Fatalf("after rebuild: %v", err)
			}
			got := dump(t, s, a)
			if len(got) != len(want) {
				t.Fatalf("rebuilt %+v", got)
			}
			for i := range got {
				if got[i].Mailbox != want[i].Mailbox || got[i].Date != want[i].Date {
					t.Fatalf("placement %d: got %+v want %+v", i, got[i], want[i])
				}
				if mode.snapshot && got[i].Flags != want[i].Flags {
					t.Fatalf("flags %d: got %+v want %+v", i, got[i], want[i])
				}
			}
			inbox, _ := s.Core.Store(a).MailboxByName(ctx, a.ID, "INBOX")
			if inbox.UIDValidity <= 1709612028 {
				t.Fatalf("UIDVALIDITY did not move forward: %d", inbox.UIDValidity)
			}
			if act, _ := s.Core.Store(a).ActiveScript(ctx, a.ID); mode.snapshot && (act == nil || act.Name != "roundcube") {
				t.Fatalf("script not restored: %+v", act)
			}
			if subs, _ := s.Core.Store(a).Subscriptions(ctx, a.ID); !reflect.DeepEqual(subs, mode.subs) {
				t.Fatalf("subscriptions %q, want %q", subs, mode.subs)
			}
			if err := rebuild.Account(ctx, s.Core, a, mode.snapshot); err == nil {
				t.Fatal("a second rebuild over existing messages must refuse")
			}
		})
	}
}

func TestImportRefusesAfterLocalMail(t *testing.T) {
	cfg, _ := newConfig(t, "sqlite", ".")
	ctx := context.Background()
	src := writeMaildir(t)
	s, a := open(t, cfg)
	if err := maildir.Import(ctx, s.Core, a, src); err != nil {
		t.Fatal(err)
	}
	st := s.Core.Store(a)
	inbox, err := st.MailboxByName(ctx, a.ID, "INBOX")
	if err != nil {
		t.Fatal(err)
	}
	p, err := core.Prepare([]byte("Subject: delivered to fubako\r\n\r\nhi\r\n"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Core.Save(ctx, a, []core.Placement{{Mailbox: inbox}}, p, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := maildir.Import(ctx, s.Core, a, src); err == nil || !strings.Contains(err.Error(), "refusing") {
		t.Fatalf("import after a local delivery: %v", err)
	}
	if uids, _, _ := st.View(ctx, a.ID, inbox); len(uids) != 4 {
		t.Fatalf("INBOX holds %v", uids)
	}
}

func TestImportSlashSeparator(t *testing.T) {
	cfg, _ := newConfig(t, "sqlite", "/")
	ctx := context.Background()
	s, a := open(t, cfg)
	if err := maildir.Import(ctx, s.Core, a, writeMaildir(t)); err != nil {
		t.Fatal(err)
	}
	st := s.Core.Store(a)
	subs, _ := st.Subscriptions(ctx, a.ID)
	if m, err := st.MailboxByName(ctx, a.ID, "Archive/받은 메일"); err != nil || !slices.Contains(subs, m.Name) {
		t.Fatalf("nested folder: %+v %v %q", m, err, subs)
	}
	boxes, _ := st.Mailboxes(ctx, a.ID)
	for _, m := range boxes {
		if strings.Contains(m.Name, ".") || strings.Contains(m.Name, "DOVECOT-TRASHED") {
			t.Fatalf("imported %q", m.Name)
		}
	}
}

// The sweep puts an object no row refers to back into the mailbox its
// metadata names, once it is too old to be a save still committing.
func TestSweepReattachesOrphans(t *testing.T) {
	for _, driver := range []string{"sqlite", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			cfg, _ := newConfig(t, driver, ".")
			ctx := context.Background()
			s, a := open(t, cfg)
			st := s.Core.Store(a)
			inbox, err := st.MailboxByName(ctx, a.ID, "INBOX")
			if err != nil {
				t.Fatal(err)
			}
			date := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
			raw := []byte("Subject: orphan\r\n\r\nbody\r\n")
			// one whose mailbox exists, one whose mailbox is gone
			for _, meta := range []store.ObjectMeta{
				{Mailbox: inbox.ID, MailboxName: "INBOX", InternalDate: date},
				{Mailbox: uuid.NewString(), MailboxName: "Lost", InternalDate: date},
			} {
				if err := s.Core.Blobs.Put(ctx, a.ID, core.NewBlobID(), raw, meta); err != nil {
					t.Fatal(err)
				}
			}
			contents := func(name string) []time.Time {
				t.Helper()
				m, err := st.MailboxByName(ctx, a.ID, name)
				if errors.Is(err, store.ErrNotFound) {
					return nil
				}
				if err != nil {
					t.Fatal(err)
				}
				uids, _, err := st.View(ctx, a.ID, m)
				if err != nil {
					t.Fatal(err)
				}
				ms, err := st.Messages(ctx, a.ID, m, uids, store.FetchWhat{})
				if err != nil {
					t.Fatal(err)
				}
				var dates []time.Time
				for _, msg := range ms {
					dates = append(dates, msg.InternalDate.UTC())
				}
				return dates
			}

			if err := s.Core.Reattach(ctx, a); err != nil {
				t.Fatal(err)
			}
			if got := contents("INBOX"); len(got) != 0 {
				t.Fatalf("reattached an object young enough to be in flight: %v", got)
			}
			s.Core.Now = func() time.Time { return time.Now().Add(2 * time.Hour) }
			// the second sweep finds nothing left to do
			for range 2 {
				if err := s.Core.Reattach(ctx, a); err != nil {
					t.Fatal(err)
				}
			}
			for _, name := range []string{"INBOX", "Lost"} {
				if got := contents(name); !reflect.DeepEqual(got, []time.Time{date}) {
					t.Fatalf("%s after the sweep: %v", name, got)
				}
			}
			if subs, _ := st.Subscriptions(ctx, a.ID); !slices.Contains(subs, "Lost") {
				t.Fatalf("recreated mailbox not subscribed: %q", subs)
			}
		})
	}
}

func TestImportFailureLeavesNoObjects(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads unreadable files")
	}
	cfg, _ := newConfig(t, "sqlite", ".")
	ctx := context.Background()
	src := writeMaildir(t)
	if err := os.Chmod(filepath.Join(src, "new", "3.M3P3.host"), 0); err != nil {
		t.Fatal(err)
	}
	s, a := open(t, cfg)
	if err := maildir.Import(ctx, s.Core, a, src); err == nil {
		t.Fatal("import of an unreadable message succeeded")
	}
	n := 0
	if err := s.Core.Blobs.List(ctx, a.ID, func(blob.Object) error { n++; return nil }); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("%d objects left behind by the failed batch", n)
	}
}
