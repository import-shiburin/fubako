//go:build difftest

package difftest

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/import-shiburin/fubako/internal/config"
	"github.com/import-shiburin/fubako/internal/directory"
	"github.com/import-shiburin/fubako/internal/maildir"
	"github.com/import-shiburin/fubako/internal/rebuild"
	"github.com/import-shiburin/fubako/internal/server"
	"github.com/import-shiburin/fubako/internal/testenv"
)

// TestDrill is the disaster drill on real mail: import every account, import
// again, let the server write the snapshots, then lose the database and
// rebuild it, from objects and snapshots and then from objects alone,
// comparing each state with the first import. The Maildir tree is only read.
//
//	go test -tags difftest ./internal/difftest -run TestDrill -maildir /path/to/backup -driver postgres -timeout 0
func TestDrill(t *testing.T) {
	if *root == "" {
		t.Fatal("-maildir is required")
	}
	ctx := context.Background()
	accounts := accountsUnder(t, *root)
	testenv.S3Env(t)
	endpoint, bucket := testenv.S3(t)
	cert, key, _ := testenv.TLS(t)
	dir := t.TempDir()
	exclude := []string{"Trash", "Trash.*", "Junk", "Junk.*", "Sent", "Sent.*"}
	cfg := &config.Config{
		Hostname: "drill", HierarchySeparator: ".",
		TLS:    config.TLS{Cert: cert, Key: key},
		Listen: config.Listen{IMAPS: testenv.FreeAddr(t)},
		Storage: config.Storage{CacheDir: filepath.Join(dir, "cache"), CacheSize: 1 << 30,
			S3: config.S3{Bucket: bucket, Region: testenv.S3Region, Endpoint: endpoint, PathStyle: true}},
		Limits: config.Limits{MaxMessageSize: 200 << 20},
		SpecialUse: []config.SpecialUse{{Name: "Sent", Use: `\Sent`}, {Name: "Drafts", Use: `\Drafts`},
			{Name: "Junk", Use: `\Junk`}, {Name: "Trash", Use: `\Trash`}},
		Virtual: []config.Virtual{
			{Name: "Virtual.All", SpecialUse: `\All`, Match: "all", Exclude: exclude},
			{Name: "Virtual.Flagged", SpecialUse: `\Flagged`, Match: "flagged", Exclude: exclude},
		},
	}
	hash := directory.HashPassword(password)
	for _, a := range accounts {
		cfg.Accounts = append(cfg.Accounts, config.Account{ID: uuid.NewString(), Name: a, Password: hash, Addresses: []string{a}})
	}

	// loseDatabase points the shard at a new, empty database; the objects stay.
	generation := 0
	loseDatabase := func() {
		generation++
		switch *driver {
		case "postgres":
			t.Setenv("FUBAKO_DRILL_DSN", testenv.Postgres(t))
			cfg.Shards = []config.Shard{{Name: "main", Driver: "postgres", DSNEnv: "FUBAKO_DRILL_DSN"}}
		default:
			cfg.Shards = []config.Shard{{Name: "main", Driver: "sqlite", Path: filepath.Join(dir, fmt.Sprintf("main%d.db", generation))}}
		}
		if err := cfg.Validate(); err != nil {
			t.Fatal(err)
		}
	}
	open := func() (*server.Server, *sql.DB) {
		srv, err := server.Open(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		var db *sql.DB
		if *driver == "postgres" {
			db, err = sql.Open("pgx", os.Getenv("FUBAKO_DRILL_DSN"))
		} else {
			db, err = sql.Open("sqlite", "file:"+cfg.Shards[0].Path+"?mode=ro")
		}
		if err != nil {
			t.Fatal(err)
		}
		return srv, db
	}
	importAll := func(srv *server.Server) {
		start := time.Now()
		for _, name := range accounts {
			local, domain, _ := strings.Cut(name, "@")
			if err := maildir.Import(ctx, srv.Core, srv.Core.Dir.ByName(name), filepath.Join(*root, domain, local)); err != nil {
				t.Fatalf("import %s: %v", name, err)
			}
		}
		t.Logf("import of %d accounts took %s", len(accounts), time.Since(start).Round(time.Second))
	}
	rebuildAll := func(srv *server.Server, useSnapshot bool) {
		start := time.Now()
		for _, a := range srv.Core.Dir.Accounts() {
			if err := rebuild.Account(ctx, srv.Core, a, useSnapshot); err != nil {
				t.Fatalf("rebuild %s: %v", a.Name, err)
			}
		}
		t.Logf("rebuild (snapshot %v) took %s", useSnapshot, time.Since(start).Round(time.Second))
	}

	loseDatabase()
	srv, db := open()
	importAll(srv)
	imported := dumpDrill(t, db)
	importAll(srv)
	again := dumpDrill(t, db)
	for part, same := range map[string]bool{
		"messages":       reflect.DeepEqual(imported.messages, again.messages),
		"mailboxes":      reflect.DeepEqual(imported.mailboxes, again.mailboxes),
		"subscriptions":  maps.Equal(imported.subscribed, again.subscribed),
		"virtual member": maps.Equal(imported.virtual, again.virtual),
	} {
		if !same {
			t.Errorf("the second import changed %s", part)
		}
	}

	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- srv.Run(runCtx) }()
	waitForSnapshots(t, db, 3*time.Minute)
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	db.Close()
	srv.Close()

	loseDatabase()
	srv, db = open()
	if err := srv.Run(ctx); err == nil || !strings.Contains(err.Error(), "has objects but no rows") {
		t.Fatalf("serve on a lost database: got %v, want a refusal that names rebuild", err)
	}
	rebuildAll(srv, true)
	compareDrill(t, "rebuild from objects and snapshots", imported, dumpDrill(t, db), true)
	runCtx, stop = context.WithTimeout(ctx, 5*time.Second)
	if err := srv.Run(runCtx); err != nil {
		t.Errorf("serve after the rebuild: %v", err)
	}
	stop()
	db.Close()
	srv.Close()

	loseDatabase()
	srv, db = open()
	rebuildAll(srv, false)
	compareDrill(t, "rebuild from objects alone", imported, dumpDrill(t, db), false)
	db.Close()
	srv.Close()
}

type drillState struct {
	messages   map[[2]string]drillMessage // by account and blob key
	mailboxes  map[[2]string]drillMailbox // by account and name
	subscribed map[[2]string]bool
	virtual    map[[2]string]int // members by account and virtual mailbox
}

type drillMessage struct {
	mailbox, flags string
	date, uid      int64
}

type drillMailbox struct {
	uidValidity, uidNext int64
	specialUse, virtual  string
}

func dumpDrill(t *testing.T, db *sql.DB) *drillState {
	t.Helper()
	s := &drillState{
		messages:   map[[2]string]drillMessage{},
		mailboxes:  map[[2]string]drillMailbox{},
		subscribed: map[[2]string]bool{},
		virtual:    map[[2]string]int{},
	}
	query := func(q string, scan func(*sql.Rows) error) {
		rows, err := db.Query(q)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		for rows.Next() {
			if err := scan(rows); err != nil {
				t.Fatal(err)
			}
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
	}
	query(`SELECT b.account_id, b.name, m.blob_key, m.flags, m.internal_date, m.uid
		FROM messages m JOIN mailboxes b ON b.account_id = m.account_id AND b.id = m.mailbox_id
		WHERE b.virtual = ''`, func(r *sql.Rows) error {
		var acct, key string
		var m drillMessage
		if err := r.Scan(&acct, &m.mailbox, &key, &m.flags, &m.date, &m.uid); err != nil {
			return err
		}
		flags := strings.Fields(m.flags)
		slices.Sort(flags)
		m.flags = strings.Join(flags, " ")
		s.messages[[2]string{acct, key}] = m
		return nil
	})
	query(`SELECT account_id, name, uid_validity, uid_next, special_use, virtual FROM mailboxes`, func(r *sql.Rows) error {
		var acct, name string
		var b drillMailbox
		if err := r.Scan(&acct, &name, &b.uidValidity, &b.uidNext, &b.specialUse, &b.virtual); err != nil {
			return err
		}
		s.mailboxes[[2]string{acct, name}] = b
		return nil
	})
	query(`SELECT account_id, name FROM subscriptions`, func(r *sql.Rows) error {
		var acct, name string
		if err := r.Scan(&acct, &name); err != nil {
			return err
		}
		s.subscribed[[2]string{acct, name}] = true
		return nil
	})
	query(`SELECT b.account_id, b.name, COUNT(*) FROM virtual_members v
		JOIN mailboxes b ON b.account_id = v.account_id AND b.id = v.mailbox_id
		GROUP BY b.account_id, b.name`, func(r *sql.Rows) error {
		var acct, name string
		var n int
		if err := r.Scan(&acct, &name, &n); err != nil {
			return err
		}
		s.virtual[[2]string{acct, name}] = n
		return nil
	})
	return s
}

func waitForSnapshots(t *testing.T, db *sql.DB, limit time.Duration) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for {
		var due int
		if err := db.QueryRow(`SELECT COUNT(*) FROM accounts
			WHERE snapshot_at = 0 OR snapshot_at < changed_at OR snapshot_at < structure_changed_at`).Scan(&due); err != nil {
			t.Fatal(err)
		}
		if due == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d accounts still without a current snapshot after %s", due, limit)
		}
		time.Sleep(time.Second)
	}
}

// compareDrill checks a rebuilt state against the import. Without the
// snapshot nothing restores flags, subscriptions or empty mailboxes.
func compareDrill(t *testing.T, label string, want, got *drillState, withSnapshot bool) {
	t.Helper()
	counts := map[string]int{}
	examples := map[string][]string{}
	note := func(kind string, format string, args ...any) {
		counts[kind]++
		if len(examples[kind]) < *maxExamples {
			examples[kind] = append(examples[kind], fmt.Sprintf(format, args...))
		}
	}

	held := map[[2]string]bool{}
	for k, w := range want.messages {
		held[[2]string{k[0], w.mailbox}] = true
		g, ok := got.messages[k]
		switch {
		case !ok:
			note("message lost", "%v in %s", k, w.mailbox)
			continue
		case g.mailbox != w.mailbox:
			note("message in another mailbox", "%v: %s, want %s", k, g.mailbox, w.mailbox)
		case g.date != w.date:
			note("internal date changed", "%v: %d, want %d", k, g.date, w.date)
		}
		if withSnapshot && g.flags != w.flags {
			note("flags changed", "%v: %q, want %q", k, g.flags, w.flags)
		}
		if !withSnapshot && g.flags != "" {
			note("flags without a snapshot", "%v: %q", k, g.flags)
		}
	}
	for k, g := range got.messages {
		if _, ok := want.messages[k]; !ok {
			note("message added", "%v in %s", k, g.mailbox)
		}
	}
	for k, w := range want.mailboxes {
		g, ok := got.mailboxes[k]
		if !ok {
			if withSnapshot || held[k] {
				note("mailbox lost", "%v", k)
			}
			continue
		}
		if g.uidValidity <= w.uidValidity {
			note("UIDVALIDITY not moved forward", "%v: %d, was %d", k, g.uidValidity, w.uidValidity)
		}
		if g.specialUse != w.specialUse || g.virtual != w.virtual {
			note("special use or virtual rule changed", "%v: %q %q, want %q %q", k, g.specialUse, g.virtual, w.specialUse, w.virtual)
		}
	}
	for k := range got.mailboxes {
		if _, ok := want.mailboxes[k]; !ok {
			note("mailbox added", "%v", k)
		}
	}
	if withSnapshot {
		for k := range want.subscribed {
			if !got.subscribed[k] {
				note("subscription lost", "%v", k)
			}
		}
		for k := range got.subscribed {
			if !want.subscribed[k] {
				note("subscription added", "%v", k)
			}
		}
		for k, n := range want.virtual {
			if got.virtual[k] != n {
				note("virtual membership changed", "%v: %d, want %d", k, got.virtual[k], n)
			}
		}
	}

	// rebuilt mailboxes number their messages in internal-date order
	byMailbox := map[[2]string][]drillMessage{}
	for k, g := range got.messages {
		box := [2]string{k[0], g.mailbox}
		byMailbox[box] = append(byMailbox[box], g)
	}
	for box, ms := range byMailbox {
		sort.Slice(ms, func(i, j int) bool { return ms[i].uid < ms[j].uid })
		for i := 1; i < len(ms); i++ {
			if ms[i].date < ms[i-1].date {
				note("UIDs out of internal-date order", "%v at UID %d", box, ms[i].uid)
				break
			}
		}
	}

	t.Logf("%s: %d messages in %d mailboxes, the import had %d in %d", label,
		len(got.messages), len(got.mailboxes), len(want.messages), len(want.mailboxes))
	kinds := slices.Sorted(maps.Keys(counts))
	for _, kind := range kinds {
		t.Errorf("%s: %s: %d, e.g. %s", label, kind, counts[kind], strings.Join(examples[kind], "; "))
	}
}
