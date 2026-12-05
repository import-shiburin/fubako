package store

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/import-shiburin/fubako/internal/testenv"
)

func TestMain(m *testing.M) { testenv.Main(m) }

var rules = []VirtualRule{
	{Name: "Virtual/All", SpecialUse: `\All`, Match: "all", Exclude: []string{"Trash", "Trash/*", "Junk", "Junk/*", "Sent", "Sent/*"}},
	{Name: "Virtual/Flagged", SpecialUse: `\Flagged`, Match: "flagged", Exclude: []string{"Trash", "Trash/*"}},
}

var defaults = []DefaultMailbox{{Name: "Sent", SpecialUse: `\Sent`}, {Name: "Trash", SpecialUse: `\Trash`}, {Name: "Junk", SpecialUse: `\Junk`}}

// engines runs a test against both database engines.
func engines(t *testing.T, fn func(t *testing.T, s *Store, acct string)) {
	for _, d := range []Driver{SQLite, Postgres} {
		t.Run(string(d), func(t *testing.T) {
			dsn := filepath.Join(t.TempDir(), "main.db")
			if d == Postgres {
				dsn = testenv.Postgres(t)
			}
			s, err := Open(context.Background(), Options{Driver: d, DSN: dsn, Separator: "/", Virtual: rules})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { s.Close() })
			acct := uuid.NewString()
			if err := s.EnsureAccount(context.Background(), acct, defaults); err != nil {
				t.Fatal(err)
			}
			fn(t, s, acct)
		})
	}
}

func box(t *testing.T, s *Store, acct, name string) *Mailbox {
	t.Helper()
	m, err := s.MailboxByName(context.Background(), acct, name)
	if err != nil {
		t.Fatalf("mailbox %s: %v", name, err)
	}
	return m
}

func put(t *testing.T, s *Store, acct, mailbox string, flags ...string) uint32 {
	t.Helper()
	m := box(t, s, acct, mailbox)
	uids, _, err := s.Insert(context.Background(), acct, m.ID, []NewMessage{{
		BlobKey: uuid.Must(uuid.NewV7()).String(), Flags: flags, InternalDate: time.Unix(1700000000, 0),
		Size: 10, Header: []byte("Subject: x\r\n\r\n"), BodyStructure: []byte(`{}`), Text: "hello world",
	}})
	if err != nil {
		t.Fatal(err)
	}
	return uids[0]
}

func view(t *testing.T, s *Store, acct, name string) []uint32 {
	t.Helper()
	uids, _, err := s.View(context.Background(), acct, box(t, s, acct, name))
	if err != nil {
		t.Fatal(err)
	}
	return uids
}

func TestDefaults(t *testing.T) {
	engines(t, func(t *testing.T, s *Store, acct string) {
		ms, err := s.Mailboxes(context.Background(), acct)
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, m := range ms {
			names = append(names, m.Name)
		}
		want := []string{"INBOX", "Junk", "Sent", "Trash", "Virtual/All", "Virtual/Flagged"}
		if !reflect.DeepEqual(names, want) {
			t.Fatalf("mailboxes = %v, want %v", names, want)
		}
		// running again changes nothing
		before := box(t, s, acct, "Virtual/All").UIDValidity
		if err := s.EnsureAccount(context.Background(), acct, defaults); err != nil {
			t.Fatal(err)
		}
		if box(t, s, acct, "Virtual/All").UIDValidity != before {
			t.Fatal("EnsureAccount recreated an unchanged virtual mailbox")
		}
	})
}

func TestInsertChangesExpunge(t *testing.T) {
	engines(t, func(t *testing.T, s *Store, acct string) {
		ctx := context.Background()
		inbox := box(t, s, acct, "INBOX")
		_, since, _ := s.View(ctx, acct, inbox)
		a, b := put(t, s, acct, "INBOX"), put(t, s, acct, "INBOX", `\seen`)
		if a != 1 || b != 2 {
			t.Fatalf("uids %d %d", a, b)
		}
		cs, err := s.Changes(ctx, acct, inbox, since)
		if err != nil {
			t.Fatal(err)
		}
		if len(cs.Changed) != 2 || !reflect.DeepEqual(cs.Changed[1].Flags, []string{FlagSeen}) {
			t.Fatalf("changes %+v", cs.Changed)
		}
		since = cs.HighestModSeq

		ch, err := s.UpdateFlags(ctx, acct, inbox.ID, []uint32{a, b}, FlagsAdd, []string{`\Deleted`})
		if err != nil || len(ch) != 2 {
			t.Fatalf("store: %v %+v", err, ch)
		}
		gone, err := s.Expunge(ctx, acct, inbox.ID, []uint32{a})
		if err != nil || !reflect.DeepEqual(gone, []uint32{a}) {
			t.Fatalf("expunge: %v %v", err, gone)
		}
		cs, err = s.Changes(ctx, acct, inbox, since)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(cs.Expunged, []uint32{a}) {
			t.Fatalf("expunged %v", cs.Expunged)
		}
		if got := view(t, s, acct, "INBOX"); !reflect.DeepEqual(got, []uint32{b}) {
			t.Fatalf("view %v", got)
		}
		items, err := s.DueOutbox(ctx, 10)
		if err != nil || len(items) != 1 || !items[0].Delete() {
			t.Fatalf("outbox %v %+v", err, items)
		}
		// the next UID never reuses an expunged one
		if c := put(t, s, acct, "INBOX"); c != 3 {
			t.Fatalf("uid after expunge = %d", c)
		}
	})
}

func TestVirtual(t *testing.T) {
	engines(t, func(t *testing.T, s *Store, acct string) {
		ctx := context.Background()
		in := put(t, s, acct, "INBOX")
		put(t, s, acct, "Trash")
		put(t, s, acct, "Sent", `\Flagged`)
		if got := view(t, s, acct, "Virtual/All"); len(got) != 1 {
			t.Fatalf("All shows %v; Trash and Sent are excluded", got)
		}
		if got := view(t, s, acct, "Virtual/Flagged"); len(got) != 1 {
			t.Fatalf("Flagged shows %v; the flagged Sent message belongs there", got)
		}

		// flagging through the virtual mailbox flags the source
		all := box(t, s, acct, "Virtual/All")
		vu := view(t, s, acct, "Virtual/All")[0]
		ch, err := s.UpdateFlags(ctx, acct, all.ID, []uint32{vu}, FlagsAdd, []string{FlagFlagged})
		if err != nil || len(ch) != 1 || ch[0].UID != vu {
			t.Fatalf("virtual store: %v %+v", err, ch)
		}
		ms, _ := s.Messages(ctx, acct, box(t, s, acct, "INBOX"), []uint32{in}, FetchWhat{})
		if !HasFlag(ms[0].Flags, FlagFlagged) {
			t.Fatal("source not flagged")
		}
		if got := view(t, s, acct, "Virtual/Flagged"); len(got) != 2 {
			t.Fatalf("Flagged = %v after flagging", got)
		}

		// unflagging drops it from Flagged with a tombstone
		fl := box(t, s, acct, "Virtual/Flagged")
		_, since, _ := s.View(ctx, acct, fl)
		if _, err := s.UpdateFlags(ctx, acct, box(t, s, acct, "INBOX").ID, []uint32{in}, FlagsRemove, []string{FlagFlagged}); err != nil {
			t.Fatal(err)
		}
		cs, _ := s.Changes(ctx, acct, fl, since)
		if len(cs.Expunged) != 1 {
			t.Fatalf("Flagged changes %+v", cs)
		}

		// expunging through the virtual mailbox expunges the source
		if _, err := s.UpdateFlags(ctx, acct, all.ID, []uint32{vu}, FlagsAdd, []string{FlagDeleted}); err != nil {
			t.Fatal(err)
		}
		gone, err := s.Expunge(ctx, acct, all.ID, nil)
		if err != nil || !reflect.DeepEqual(gone, []uint32{vu}) {
			t.Fatalf("virtual expunge: %v %v", err, gone)
		}
		if got := view(t, s, acct, "INBOX"); len(got) != 0 {
			t.Fatalf("INBOX still has %v", got)
		}
		if _, _, err := s.Insert(ctx, acct, all.ID, nil); !errors.Is(err, ErrVirtual) {
			t.Fatalf("insert into virtual: %v", err)
		}
	})
}

func TestMoveAndRename(t *testing.T) {
	engines(t, func(t *testing.T, s *Store, acct string) {
		ctx := context.Background()
		if err := s.CreateMailbox(ctx, acct, "Archive/2026", "", false); err != nil {
			t.Fatal(err)
		}
		if box(t, s, acct, "Archive") == nil {
			t.Fatal("parent not created")
		}
		u := put(t, s, acct, "INBOX", `\Seen`)
		inbox, arch := box(t, s, acct, "INBOX"), box(t, s, acct, "Archive/2026")
		before, _ := s.Messages(ctx, acct, inbox, []uint32{u}, FetchWhat{})
		from, to, _, err := s.Move(ctx, acct, inbox.ID, []uint32{u}, arch.ID)
		if err != nil || !reflect.DeepEqual(from, []uint32{u}) || len(to) != 1 {
			t.Fatalf("move: %v %v %v", err, from, to)
		}
		after, _ := s.Messages(ctx, acct, box(t, s, acct, "Archive/2026"), to, FetchWhat{})
		if len(after) != 1 || after[0].BlobKey != before[0].BlobKey || !HasFlag(after[0].Flags, FlagSeen) {
			t.Fatalf("moved message %+v", after)
		}
		hits, err := s.SearchText(ctx, acct, box(t, s, acct, "Archive/2026"), "WORLD")
		if err != nil || !hits[to[0]] {
			t.Fatalf("text lost in move: %v %v", err, hits)
		}
		items, _ := s.DueOutbox(ctx, 10)
		if len(items) != 1 || items[0].Meta == nil || items[0].Meta.Mailbox != arch.ID {
			t.Fatalf("outbox %+v", items)
		}
		if len(view(t, s, acct, "Virtual/All")) != 1 {
			t.Fatal("moved message missing from All")
		}

		// renaming into an excluded name takes the messages out of All
		if err := s.RenameMailbox(ctx, acct, "Archive", "Trash/Archive"); err != nil {
			t.Fatal(err)
		}
		if box(t, s, acct, "Trash/Archive/2026").ID != arch.ID {
			t.Fatal("child not renamed")
		}
		if got := view(t, s, acct, "Virtual/All"); len(got) != 0 {
			t.Fatalf("All = %v after rename into Trash", got)
		}
		if err := s.DeleteMailbox(ctx, acct, "Trash/Archive"); !errors.Is(err, ErrHasChildren) {
			t.Fatalf("delete parent: %v", err)
		}
		if err := s.DeleteMailbox(ctx, acct, "Trash/Archive/2026"); err != nil {
			t.Fatal(err)
		}
		if err := s.DeleteMailbox(ctx, acct, "inbox"); !errors.Is(err, ErrInboxProtect) {
			t.Fatalf("delete INBOX: %v", err)
		}
	})
}

func TestMoveFromVirtualPairsUIDs(t *testing.T) {
	engines(t, func(t *testing.T, s *Store, acct string) {
		ctx := context.Background()
		if err := s.CreateMailbox(ctx, acct, "Archive", "", false); err != nil {
			t.Fatal(err)
		}
		// Virtual/All interleaves the two sources
		for _, name := range []string{"Archive", "INBOX", "Archive", "INBOX"} {
			put(t, s, acct, name)
		}
		all := box(t, s, acct, "Virtual/All")
		vuids := view(t, s, acct, "Virtual/All")
		before, err := s.Messages(ctx, acct, all, vuids, FetchWhat{})
		if err != nil || len(before) != 4 {
			t.Fatalf("Virtual/All: %v %+v", err, before)
		}
		blob := map[uint32]string{}
		for _, m := range before {
			blob[m.UID] = m.BlobKey
		}
		junk := box(t, s, acct, "Junk")
		from, to, _, err := s.Move(ctx, acct, all.ID, vuids, junk.ID)
		if err != nil || len(from) != 4 || len(to) != 4 {
			t.Fatalf("move: %v %v %v", err, from, to)
		}
		// go-imap sorts both COPYUID sets, so both must ascend together
		if !sort.SliceIsSorted(from, func(i, j int) bool { return from[i] < from[j] }) ||
			!sort.SliceIsSorted(to, func(i, j int) bool { return to[i] < to[j] }) {
			t.Fatalf("COPYUID sets out of order: %v %v", from, to)
		}
		after, err := s.Messages(ctx, acct, junk, to, FetchWhat{})
		if err != nil || len(after) != 4 {
			t.Fatalf("Junk: %v %+v", err, after)
		}
		for i := range from {
			if after[i].UID != to[i] || after[i].BlobKey != blob[from[i]] {
				t.Fatalf("virtual UID %d landed as %d, but its message is at %d", from[i], to[i], after[i].UID)
			}
		}
	})
}

func TestConcurrentInserts(t *testing.T) {
	engines(t, func(t *testing.T, s *Store, acct string) {
		var wg sync.WaitGroup
		errs := make(chan error, 40)
		for i := 0; i < 40; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				m, err := s.MailboxByName(context.Background(), acct, "INBOX")
				if err == nil {
					_, _, err = s.Insert(context.Background(), acct, m.ID, []NewMessage{{
						BlobKey: uuid.NewString(), InternalDate: time.Now(), Header: []byte{}, BodyStructure: []byte{},
					}})
				}
				errs <- err
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
		got := view(t, s, acct, "INBOX")
		for i, u := range got {
			if u != uint32(i+1) {
				t.Fatalf("uids %v", got)
			}
		}
		if len(got) != 40 || len(view(t, s, acct, "Virtual/All")) != 40 {
			t.Fatalf("%d messages", len(got))
		}
	})
}

func TestVirtualNameTaken(t *testing.T) {
	for _, d := range []Driver{SQLite, Postgres} {
		t.Run(string(d), func(t *testing.T) {
			ctx := context.Background()
			dsn := filepath.Join(t.TempDir(), "main.db")
			if d == Postgres {
				dsn = testenv.Postgres(t)
			}
			open := func(rules []VirtualRule) *Store {
				t.Helper()
				s, err := Open(ctx, Options{Driver: d, DSN: dsn, Separator: "/", Virtual: rules})
				if err != nil {
					t.Fatal(err)
				}
				return s
			}
			acct := uuid.NewString()
			s := open(nil)
			if err := s.EnsureAccount(ctx, acct, nil); err != nil {
				t.Fatal(err)
			}
			if err := s.CreateMailbox(ctx, acct, "Virtual/All", "", false); err != nil {
				t.Fatal(err)
			}
			put(t, s, acct, "Virtual/All")
			s.Close()

			s = open(rules)
			if err := s.EnsureAccount(ctx, acct, nil); err == nil {
				t.Fatal("a virtual mailbox replaced a real one of the same name")
			}
			s.Close()
			s = open(nil)
			defer s.Close()
			if got := view(t, s, acct, "Virtual/All"); len(got) != 1 {
				t.Fatalf("the real mailbox lost its message: %v", got)
			}
		})
	}
}

func TestInsertEachIsAtomic(t *testing.T) {
	engines(t, func(t *testing.T, s *Store, acct string) {
		ctx := context.Background()
		msg := func() NewMessage {
			return NewMessage{BlobKey: uuid.NewString(), InternalDate: time.Now(), Header: []byte{}, BodyStructure: []byte{}}
		}
		inbox, all := box(t, s, acct, "INBOX"), box(t, s, acct, "Virtual/All")
		if _, err := s.InsertEach(ctx, acct, []Placement{{inbox.ID, msg()}, {all.ID, msg()}}); !errors.Is(err, ErrVirtual) {
			t.Fatalf("insert into a virtual mailbox: %v", err)
		}
		if got := view(t, s, acct, "INBOX"); len(got) != 0 {
			t.Fatalf("INBOX kept %v from a failed insert", got)
		}
		placed, err := s.InsertEach(ctx, acct, []Placement{{inbox.ID, msg()}, {box(t, s, acct, "Junk").ID, msg()}})
		if err != nil || len(placed) != 2 || placed[0].UID != 1 || placed[1].UID != 1 {
			t.Fatalf("insert: %v %+v", err, placed)
		}
	})
}

func TestFresh(t *testing.T) {
	engines(t, func(t *testing.T, s *Store, acct string) {
		ctx := context.Background()
		for _, a := range []string{acct, uuid.NewString()} {
			if fresh, err := s.Fresh(ctx, a); err != nil || !fresh {
				t.Fatalf("account %s before any message: %v %v", a, fresh, err)
			}
		}
		put(t, s, acct, "INBOX")
		if fresh, err := s.Fresh(ctx, acct); err != nil || fresh {
			t.Fatalf("account with a message: %v %v", fresh, err)
		}
	})
}

func TestMatchPattern(t *testing.T) {
	for _, c := range []struct {
		pattern, name string
		want          bool
	}{
		{"*", "a/b", true},
		{"%", "a/b", false},
		{"%", "a", true},
		{"a/%", "a/b", true},
		{"a/%", "a/b/c", false},
		{"a/*", "a/b/c", true},
		{"%/c", "a/b/c", false},
		{"*/c", "a/b/c", true},
		{"a%b", "ab", true},
		{"a%b", "a/b", false},
		{"", "", true},
		{"", "a", false},
		{"INBOX", "INBOX", true},
	} {
		if got := MatchPattern(c.pattern, c.name, "/"); got != c.want {
			t.Errorf("%q against %q: %v", c.pattern, c.name, got)
		}
	}
	start := time.Now()
	MatchPattern(strings.Repeat("*%", 500)+"x", strings.Repeat("a", 200), "/")
	if d := time.Since(start); d > time.Second {
		t.Errorf("1000 wildcards took %v", d)
	}
}

func TestImportMailboxRejectsInvalidNames(t *testing.T) {
	engines(t, func(t *testing.T, s *Store, acct string) {
		for _, name := range []string{"/DOVECOT-TRASHED", "a//b", "a/", "a*b"} {
			if _, err := s.ImportMailbox(context.Background(), acct, Mailbox{Name: name}); !errors.Is(err, ErrInvalidName) {
				t.Errorf("import %q: %v", name, err)
			}
		}
	})
}

func TestCanonicalFlagsDropsInvalid(t *testing.T) {
	got := CanonicalFlags([]string{"ok", "a b", "x\x00y", `\*`, `\seen`, "", "(x", "漢"})
	if !reflect.DeepEqual(got, []string{`\Seen`, "ok"}) {
		t.Errorf("flags %q", got)
	}
}

func TestScriptsAndDump(t *testing.T) {
	engines(t, func(t *testing.T, s *Store, acct string) {
		ctx := context.Background()
		if err := s.PutScript(ctx, acct, "a", []byte("keep;")); err != nil {
			t.Fatal(err)
		}
		if err := s.SetActive(ctx, acct, "a"); err != nil {
			t.Fatal(err)
		}
		if err := s.DeleteScript(ctx, acct, "a"); !errors.Is(err, ErrActive) {
			t.Fatalf("delete active: %v", err)
		}
		if err := s.RenameScript(ctx, acct, "a", "b"); err != nil {
			t.Fatal(err)
		}
		act, err := s.ActiveScript(ctx, acct)
		if err != nil || act == nil || act.Name != "b" {
			t.Fatalf("active %v %+v", err, act)
		}
		put(t, s, acct, "INBOX", `\Seen`)
		var boxes, subs, msgs, scripts int
		err = s.Dump(ctx, acct, func(*Mailbox) error { boxes++; return nil },
			func(string) error { subs++; return nil },
			func(m DumpMessage) error { msgs++; return nil },
			func(sc Script) error { scripts++; return nil })
		// every mailbox EnsureAccount made is subscribed
		if err != nil || boxes != 6 || subs != 6 || msgs != 1 || scripts != 1 {
			t.Fatal(err, boxes, subs, msgs, scripts)
		}
		due, err := s.SnapshotDue(ctx, -time.Hour, time.Hour)
		if err != nil || fmt.Sprint(due) != fmt.Sprint([]string{acct}) {
			t.Fatalf("due %v %v", err, due)
		}
	})
}

func TestLeadIsExclusive(t *testing.T) {
	dsn := testenv.Postgres(t)
	var stores [2]*Store
	var stops [2]context.CancelFunc
	var done [2]chan struct{}
	for i := range stores {
		s, err := Open(context.Background(), Options{Driver: Postgres, DSN: dsn, Separator: "/"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		ctx, cancel := context.WithCancel(context.Background())
		tried, finished := make(chan struct{}), make(chan struct{})
		go func() { s.Lead(ctx, tried); close(finished) }()
		<-tried
		stores[i], stops[i], done[i] = s, cancel, finished
	}
	t.Cleanup(func() {
		for i := range stops {
			stops[i]()
			<-done[i]
		}
	})
	if stores[0].Leader() == stores[1].Leader() {
		t.Fatalf("leaders: %v %v", stores[0].Leader(), stores[1].Leader())
	}
	leader, other := 0, 1
	if stores[1].Leader() {
		leader, other = 1, 0
	}
	stops[leader]()
	<-done[leader]
	if stores[leader].Leader() {
		t.Fatal("a stopped node still leads")
	}
	for deadline := time.Now().Add(15 * time.Second); !stores[other].Leader(); time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no node took over")
		}
	}
}

func TestConcurrentFirstOpens(t *testing.T) {
	dsn := testenv.Postgres(t)
	errs := make(chan error, 4)
	for i := 0; i < 4; i++ {
		go func() {
			s, err := Open(context.Background(), Options{Driver: Postgres, DSN: dsn, Separator: "/"})
			if err == nil {
				s.Close()
			}
			errs <- err
		}()
	}
	for i := 0; i < 4; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
}
