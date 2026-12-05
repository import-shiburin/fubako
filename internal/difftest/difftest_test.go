//go:build difftest

// Package difftest checks fubako against Dovecot on real mail: it imports a
// Dovecot Maildir++ tree into fubako, serves the same tree with Dovecot's imap
// binary, and compares what both answer for every message.
//
//	go test -tags difftest ./internal/difftest -maildir /path/to/backup -timeout 0
//
// -maildir holds <domain>/<user>/ account roots. The tree is modified:
// Dovecot updates its index files and moves new/ messages to cur/.
// -driver postgres runs fubako on PostgreSQL instead of SQLite.
package difftest

import (
	"context"
	"crypto/sha256"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapclient"
	"github.com/google/uuid"

	"github.com/import-shiburin/fubako/internal/config"
	"github.com/import-shiburin/fubako/internal/directory"
	"github.com/import-shiburin/fubako/internal/maildir"
	"github.com/import-shiburin/fubako/internal/server"
	"github.com/import-shiburin/fubako/internal/testenv"
)

var (
	root        = flag.String("maildir", "", "directory of <domain>/<user> Maildir++ accounts")
	maxExamples = flag.Int("examples", 5, "differences listed per field and account")
	driver      = flag.String("driver", "sqlite", "database engine: sqlite or postgres")
)

func TestMain(m *testing.M) { testenv.Main(m) }

func TestAgainstDovecot(t *testing.T) {
	if *root == "" {
		t.Fatal("-maildir is required")
	}
	accounts := accountsUnder(t, *root)
	cfg, srv, client := startFubako(t, accounts)
	defer func() {
		info, err := os.Stat(cfg.Shards[0].Path)
		if err == nil {
			t.Logf("sqlite database: %.1f MiB", float64(info.Size())/(1<<20))
		}
	}()
	for _, name := range accounts {
		t.Run(name, func(t *testing.T) {
			local, domain, _ := strings.Cut(name, "@")
			dir := filepath.Join(*root, domain, local)
			start := time.Now()
			if err := maildir.Import(context.Background(), srv.Core, srv.Core.Dir.ByName(name), dir); err != nil {
				t.Fatal(err)
			}
			t.Logf("imported in %s", time.Since(start).Round(time.Millisecond))
			fb := login(t, cfg, client, name)
			dc := dovecot(t, dir)
			compare(t, cfg, dir, dc, fb)
		})
	}
}

// accountsUnder lists the <domain>/<user> account roots in dir as user@domain.
func accountsUnder(t *testing.T, dir string) []string {
	t.Helper()
	var accounts []string
	domains, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range domains {
		users, err := os.ReadDir(filepath.Join(dir, d.Name()))
		if err != nil {
			t.Fatal(err)
		}
		for _, u := range users {
			accounts = append(accounts, u.Name()+"@"+d.Name())
		}
	}
	return accounts
}

const password = "difftest"

func startFubako(t *testing.T, accounts []string) (*config.Config, *server.Server, *imapclient.Options) {
	testenv.S3Env(t)
	endpoint, bucket := testenv.S3(t)
	cert, key, tlsc := testenv.TLS(t)
	dir := t.TempDir()
	shard := config.Shard{Name: "main", Driver: *driver, Path: filepath.Join(dir, "main.db")}
	if *driver == "postgres" {
		t.Setenv("FUBAKO_DIFFTEST_DSN", testenv.Postgres(t))
		shard = config.Shard{Name: "main", Driver: "postgres", DSNEnv: "FUBAKO_DIFFTEST_DSN"}
	}
	cfg := &config.Config{
		Hostname: "difftest", HierarchySeparator: ".",
		TLS:    config.TLS{Cert: cert, Key: key},
		Listen: config.Listen{IMAPS: testenv.FreeAddr(t)},
		Storage: config.Storage{CacheDir: filepath.Join(dir, "cache"), CacheSize: 64 << 30,
			S3: config.S3{Bucket: bucket, Region: testenv.S3Region, Endpoint: endpoint, PathStyle: true}},
		Limits: config.Limits{MaxMessageSize: 200 << 20},
		Shards: []config.Shard{shard},
		// Dovecot's @mailbox_defaults: special-use by name in the inbox namespace
		SpecialUse: []config.SpecialUse{{Name: "Trash", Use: `\Trash`}, {Name: "Drafts", Use: `\Drafts`},
			{Name: "Sent", Use: `\Sent`}, {Name: "Junk", Use: `\Junk`}},
	}
	hash := directory.HashPassword(password)
	for _, a := range accounts {
		cfg.Accounts = append(cfg.Accounts, config.Account{ID: uuid.NewString(), Name: a, Password: hash, Addresses: []string{a}})
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	srv, err := server.Open(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
		srv.Close()
	})
	return cfg, srv, &imapclient.Options{TLSConfig: tlsc}
}

func login(t *testing.T, cfg *config.Config, opts *imapclient.Options, user string) *imapclient.Client {
	t.Helper()
	var c *imapclient.Client
	var err error
	for i := 0; i < 50; i++ {
		if c, err = imapclient.DialTLS(cfg.Listen.IMAPS, opts); err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	if err := c.Login(user, password).Wait(); err != nil {
		t.Fatal(err)
	}
	return c
}

// stdioConn runs a preauthenticated imap process, the way IMAP over SSH does.
type stdioConn struct {
	io.Reader
	io.WriteCloser
}

func (stdioConn) LocalAddr() net.Addr              { return &net.UnixAddr{Name: "stdio"} }
func (stdioConn) RemoteAddr() net.Addr             { return &net.UnixAddr{Name: "dovecot"} }
func (stdioConn) SetDeadline(time.Time) error      { return nil }
func (stdioConn) SetReadDeadline(time.Time) error  { return nil }
func (stdioConn) SetWriteDeadline(time.Time) error { return nil }

func dovecot(t *testing.T, mailDir string) *imapclient.Client {
	t.Helper()
	bin, err := exec.LookPath("dovecot")
	if err != nil {
		t.Fatal("dovecot not on PATH (run in the dev shell):", err)
	}
	imapBin := filepath.Join(filepath.Dir(bin), "..", "libexec", "dovecot", "imap")
	state := t.TempDir()
	conf := filepath.Join(state, "dovecot.conf")
	// Maildir++ with "." as separator, indexes elsewhere.
	err = os.WriteFile(conf, []byte(fmt.Sprintf(`dovecot_config_version = 2.4.5
dovecot_storage_version = 2.4.5
base_dir = %[1]s/run
state_dir = %[1]s/state
log_path = %[1]s/dovecot.log
mail_driver = maildir
mail_path = %[2]s
mail_home = %[1]s/home
mail_index_path = %[1]s/index
mailbox_list_layout = maildir++
namespace inbox {
  inbox = yes
  separator = .
}
`, state, mailDir)), 0o600)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(imapBin, "-c", conf)
	cmd.Env = append(os.Environ(), "USER=difftest", "HOME="+state)
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { in.Close(); cmd.Wait() })
	c := imapclient.New(stdioConn{Reader: out, WriteCloser: in}, nil)
	if err := c.WaitGreeting(); err != nil {
		t.Fatal(err)
	}
	return c
}

type msgInfo struct {
	Flags     []string
	Date      int64
	Size      int64
	Envelope  *imap.Envelope
	Structure imap.BodyStructure
	Body      [32]byte
}

func fetchAll(t *testing.T, c *imapclient.Client, mailbox string) (*imap.SelectData, map[imap.UID]*msgInfo) {
	t.Helper()
	sel, err := c.Select(mailbox, &imap.SelectOptions{ReadOnly: true}).Wait()
	if err != nil {
		t.Fatalf("examine %s: %v", mailbox, err)
	}
	out := map[imap.UID]*msgInfo{}
	if sel.NumMessages == 0 {
		return sel, out
	}
	cmd := c.Fetch(imap.SeqSet{{Start: 1, Stop: 0}}, &imap.FetchOptions{
		UID: true, Flags: true, InternalDate: true, RFC822Size: true, Envelope: true,
		BodyStructure: &imap.FetchItemBodyStructure{Extended: true},
		BodySection:   []*imap.FetchItemBodySection{{Peek: true}},
	})
	for {
		m := cmd.Next()
		if m == nil {
			break
		}
		buf, err := m.Collect()
		if err != nil {
			t.Fatal(err)
		}
		// go-imap's struct can only carry the parsed Date, so compare the instant
		if buf.Envelope != nil {
			buf.Envelope.Date = buf.Envelope.Date.UTC()
		}
		// go-imap's server lowercases encodings (for Outlook for iOS), Dovecot
		// writes some charsets lowercase; neither is case-sensitive
		lowerCaseless(buf.BodyStructure)
		info := &msgInfo{Date: buf.InternalDate.Unix(), Size: buf.RFC822Size, Envelope: buf.Envelope, Structure: buf.BodyStructure}
		for _, f := range buf.Flags {
			if !strings.EqualFold(string(f), `\Recent`) {
				info.Flags = append(info.Flags, string(f))
			}
		}
		sort.Strings(info.Flags)
		for _, s := range buf.BodySection {
			info.Body = sha256.Sum256(s.Bytes)
		}
		out[buf.UID] = info
	}
	if err := cmd.Close(); err != nil {
		t.Fatal(err)
	}
	return sel, out
}

func compare(t *testing.T, cfg *config.Config, dir string, dc, fb *imapclient.Client) {
	boxes, err := dc.List("", "*", nil).Collect()
	if err != nil {
		t.Fatal(err)
	}
	diffs := map[string]int{}
	examples := map[string][]string{}
	note := func(field, ex string) {
		diffs[field]++
		if len(examples[field]) < *maxExamples {
			examples[field] = append(examples[field], ex)
		}
	}
	// fubako creates its special-use folders, as Dovecot does with
	// auto = subscribe; any other mailbox only fubako lists is extra
	fboxes, err := fb.List("", "*", nil).Collect()
	if err != nil {
		t.Fatal(err)
	}
	listed := map[string]bool{}
	for _, b := range boxes {
		listed[b.Mailbox] = true
	}
	for _, su := range cfg.SpecialUse {
		listed[su.Name] = true
	}
	for _, b := range fboxes {
		if !listed[b.Mailbox] {
			note("mailbox", b.Mailbox)
		}
	}
	byUID, byHash := 0, 0
	uidLists := func() int {
		l, _ := filepath.Glob(filepath.Join(dir, "dovecot-uidlist"))
		more, _ := filepath.Glob(filepath.Join(dir, ".*", "dovecot-uidlist"))
		return len(l) + len(more)
	}
	for _, b := range boxes {
		before := uidLists()
		dsel, dmsgs := fetchAll(t, dc, b.Mailbox)
		fsel, fmsgs := fetchAll(t, fb, b.Mailbox)
		// a mailbox Dovecot never opened gets its uidlist now, and each side its own UIDVALIDITY
		if uidLists() == before && dsel.UIDValidity != fsel.UIDValidity {
			note("uidvalidity", fmt.Sprintf("%s: %d vs %d", b.Mailbox, dsel.UIDValidity, fsel.UIDValidity))
		}
		if len(dmsgs) != len(fmsgs) {
			note("count", fmt.Sprintf("%s: %d vs %d", b.Mailbox, len(dmsgs), len(fmsgs)))
		}
		// Messages whose file names were lost in the copy get new UIDs on both
		// sides, in different orders; those are paired by content instead.
		unclaimed := map[[32]byte][]imap.UID{}
		for uid, f := range fmsgs {
			unclaimed[f.Body] = append(unclaimed[f.Body], uid)
		}
		claim := func(h [32]byte, uid imap.UID) {
			l := unclaimed[h]
			for i, u := range l {
				if u == uid {
					unclaimed[h] = append(l[:i], l[i+1:]...)
					return
				}
			}
		}
		uids := make([]imap.UID, 0, len(dmsgs))
		for uid := range dmsgs {
			uids = append(uids, uid)
		}
		sort.Slice(uids, func(i, j int) bool { return uids[i] < uids[j] })
		var later []imap.UID
		for _, uid := range uids {
			d := dmsgs[uid]
			if f := fmsgs[uid]; f != nil && f.Body == d.Body {
				byUID++
				claim(f.Body, uid)
				id := fmt.Sprintf("%s/%d", b.Mailbox, uid)
				if !reflect.DeepEqual(d.Flags, f.Flags) {
					note("flags", fmt.Sprintf("%s: %v vs %v", id, d.Flags, f.Flags))
				}
				contentDiff(note, id, d, f)
				continue
			}
			later = append(later, uid)
		}
		for _, uid := range later {
			d := dmsgs[uid]
			id := fmt.Sprintf("%s/%d", b.Mailbox, uid)
			l := unclaimed[d.Body]
			if len(l) == 0 {
				note("missing", id)
				continue
			}
			byHash++
			pick := l[0]
			for _, u := range l { // identical bodies: the one with the same date
				if fmsgs[u].Date == d.Date {
					pick = u
					break
				}
			}
			claim(d.Body, pick)
			contentDiff(note, id, d, fmsgs[pick])
		}
	}
	t.Logf("%d mailboxes; %d messages paired by UID (flags compared), %d by content", len(boxes), byUID, byHash)
	var fields []string
	for f := range diffs {
		fields = append(fields, f)
	}
	sort.Strings(fields)
	for _, f := range fields {
		t.Errorf("%s differs for %d messages, e.g.\n  %s", f, diffs[f], strings.Join(examples[f], "\n  "))
	}
}

func contentDiff(note func(field, ex string), id string, d, f *msgInfo) {
	if d.Date != f.Date {
		note("internaldate", fmt.Sprintf("%s: %d vs %d", id, d.Date, f.Date))
	}
	if d.Size != f.Size {
		note("size", fmt.Sprintf("%s: %d vs %d", id, d.Size, f.Size))
	}
	if !reflect.DeepEqual(d.Envelope, f.Envelope) {
		note("envelope", fmt.Sprintf("%s:\n    dovecot %+v\n    fubako  %+v", id, d.Envelope, f.Envelope))
	}
	if !reflect.DeepEqual(d.Structure, f.Structure) {
		note("bodystructure", fmt.Sprintf("%s:\n    dovecot %s\n    fubako  %s", id, show(d.Structure), show(f.Structure)))
	}
}

func lowerCaseless(bs imap.BodyStructure) {
	switch bs := bs.(type) {
	case *imap.BodyStructureMultiPart:
		for _, c := range bs.Children {
			lowerCaseless(c)
		}
	case *imap.BodyStructureSinglePart:
		bs.Encoding = strings.ToLower(bs.Encoding)
		if cs, ok := bs.Params["charset"]; ok {
			bs.Params["charset"] = strings.ToLower(cs)
		}
		if bs.MessageRFC822 != nil {
			lowerCaseless(bs.MessageRFC822.BodyStructure)
		}
	}
}

func show(bs imap.BodyStructure) string {
	switch bs := bs.(type) {
	case *imap.BodyStructureMultiPart:
		parts := make([]string, len(bs.Children))
		for i, c := range bs.Children {
			parts[i] = show(c)
		}
		s := fmt.Sprintf("multipart/%s[%s]", bs.Subtype, strings.Join(parts, " "))
		if e := bs.Extended; e != nil {
			s += fmt.Sprintf("%v%s", e.Params, showExt(e.Disposition, e.Language, e.Location))
		}
		return s
	case *imap.BodyStructureSinglePart:
		s := fmt.Sprintf("(%s/%s %v id=%q desc=%q enc=%s size=%d", bs.Type, bs.Subtype, bs.Params, bs.ID, bs.Description, bs.Encoding, bs.Size)
		if bs.Text != nil {
			s += fmt.Sprintf(" lines=%d", bs.Text.NumLines)
		}
		if m := bs.MessageRFC822; m != nil {
			s += fmt.Sprintf(" message=(%+v %s lines=%d)", m.Envelope, show(m.BodyStructure), m.NumLines)
		}
		if e := bs.Extended; e != nil {
			s += showExt(e.Disposition, e.Language, e.Location)
		}
		return s + ")"
	}
	return fmt.Sprintf("%#v", bs)
}

func showExt(d *imap.BodyStructureDisposition, lang []string, loc string) string {
	s := " disposition=nil"
	if d != nil {
		s = fmt.Sprintf(" disposition=%s%v", d.Value, d.Params)
	}
	return s + fmt.Sprintf(" lang=%v loc=%q", lang, loc)
}
