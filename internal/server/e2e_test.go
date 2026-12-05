package server

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapclient"
	"github.com/emersion/go-smtp"
	"github.com/google/uuid"

	"github.com/import-shiburin/fubako/internal/config"
	"github.com/import-shiburin/fubako/internal/directory"
	"github.com/import-shiburin/fubako/internal/snapshot"
	"github.com/import-shiburin/fubako/internal/store"
	"github.com/import-shiburin/fubako/internal/testenv"
)

func TestMain(m *testing.M) { testenv.Main(m) }

type env struct {
	cfg    *config.Config
	srv    *Server
	client *tls.Config
	stop   func()
}

const (
	user     = "me@example.org"
	password = "correct horse"
)

func start(t *testing.T, driver string, tweaks ...func(*config.Config)) *env {
	t.Helper()
	cfg, client := testConfig(t, driver, tweaks...)
	return run(t, cfg, client)
}

// withSeparator names the hierarchy with sep instead of "/".
func withSeparator(sep string) func(*config.Config) {
	return func(c *config.Config) {
		c.HierarchySeparator = sep
		for i := range c.Virtual {
			c.Virtual[i].Name = strings.ReplaceAll(c.Virtual[i].Name, "/", sep)
		}
	}
}

// testConfig configures a server on driver's engine with a new database and
// bucket, and returns it with a client TLS configuration that trusts it.
func testConfig(t *testing.T, driver string, tweaks ...func(*config.Config)) (*config.Config, *tls.Config) {
	t.Helper()
	testenv.S3Env(t)
	endpoint, bucket := testenv.S3(t)
	cert, key, client := testenv.TLS(t)
	dir := t.TempDir()
	shard := config.Shard{Name: "main", Driver: "sqlite", Path: filepath.Join(dir, "main.db"), Replicate: true}
	if driver == "postgres" {
		t.Setenv("FUBAKO_TEST_DSN", testenv.Postgres(t))
		shard = config.Shard{Name: "main", Driver: "postgres", DSNEnv: "FUBAKO_TEST_DSN"}
	}
	cfg := &config.Config{
		Hostname: "mail.example.org", HierarchySeparator: "/", RecipientDelimiter: "+",
		TLS: config.TLS{Cert: cert, Key: key},
		Listen: config.Listen{
			IMAPS: testenv.FreeAddr(t), LMTP: testenv.FreeAddr(t), ManageSieve: testenv.FreeAddr(t),
			Auth: testenv.FreeAddr(t), Socketmap: testenv.FreeAddr(t),
		},
		Storage: config.Storage{CacheDir: filepath.Join(dir, "cache"), CacheSize: 1 << 30,
			S3: config.S3{Bucket: bucket, Prefix: "fubako", Region: testenv.S3Region, Endpoint: endpoint, PathStyle: true}},
		Limits: config.Limits{MaxMessageSize: 1 << 20},
		Sieve:  config.Sieve{MaxScriptSize: 1 << 16},
		Shards: []config.Shard{shard},
		Accounts: []config.Account{{
			ID: uuid.NewString(), Name: user, Password: directory.HashPassword(password),
			Addresses: []string{user, "alias@example.org"},
		}},
		SpecialUse: []config.SpecialUse{{Name: "Junk", Use: `\Junk`}, {Name: "Trash", Use: `\Trash`}, {Name: "Sent", Use: `\Sent`}},
		Virtual: []config.Virtual{
			{Name: "Virtual/All", SpecialUse: `\All`, Match: "all", Exclude: []string{"Trash", "Junk", "Sent"}},
			{Name: "Virtual/Flagged", SpecialUse: `\Flagged`, Match: "flagged", Exclude: []string{"Trash"}},
		},
	}
	for _, tweak := range tweaks {
		tweak(cfg)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	return cfg, client
}

// run starts a server and waits until it listens; stop ends it before the
// test does.
func run(t *testing.T, cfg *config.Config, client *tls.Config) *env {
	t.Helper()
	srv, err := Open(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()
	stop := sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
		srv.Close()
	})
	t.Cleanup(stop)
	for _, addr := range []string{cfg.Listen.IMAPS, cfg.Listen.LMTP} {
		for i := 0; ; i++ {
			c, err := net.Dial("tcp", addr)
			if err == nil {
				c.Close()
				break
			}
			if i > 100 {
				t.Fatal(err)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	return &env{cfg: cfg, srv: srv, client: client, stop: stop}
}

func (e *env) deliver(t *testing.T, rcpts []string, body string) map[string]error {
	t.Helper()
	conn, err := net.Dial("tcp", e.cfg.Listen.LMTP)
	if err != nil {
		t.Fatal(err)
	}
	c := smtp.NewClientLMTP(conn)
	defer c.Close()
	if err := c.Hello("mx.example.org"); err != nil {
		t.Fatal(err)
	}
	if err := c.Mail("sender@example.net", nil); err != nil {
		t.Fatal(err)
	}
	out := map[string]error{}
	var accepted []string
	for _, r := range rcpts {
		if err := c.Rcpt(r, nil); err != nil {
			out[r] = err
			continue
		}
		accepted = append(accepted, r)
	}
	w, err := c.Data()
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprint(w, body)
	_, err = w.CloseWithLMTPResponse()
	for _, r := range accepted {
		out[r] = nil
	}
	if lerr, ok := err.(smtp.LMTPDataError); ok {
		for r, e := range lerr {
			out[r] = e
		}
	} else if err != nil {
		t.Fatal(err)
	}
	return out
}

// rawIMAP logs in over TLS and returns a function that sends one command and
// returns its responses, for commands imapclient can't send.
func (e *env) rawIMAP(t *testing.T) func(cmd string) []string {
	t.Helper()
	conn, err := tls.Dial("tcp", e.cfg.Listen.IMAPS, e.client)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	r := bufio.NewReader(conn)
	if _, err := r.ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	n := 0
	do := func(cmd string) []string {
		t.Helper()
		n++
		tag := fmt.Sprintf("r%d", n)
		fmt.Fprintf(conn, "%s %s\r\n", tag, cmd)
		var lines []string
		for {
			l, err := r.ReadString('\n')
			if err != nil {
				t.Fatalf("%s: %v", cmd, err)
			}
			lines = append(lines, l)
			if strings.HasPrefix(l, tag+" ") {
				return lines
			}
		}
	}
	if l := do(fmt.Sprintf("LOGIN %q %q", user, password)); !strings.HasPrefix(l[len(l)-1], "r1 OK") {
		t.Fatalf("login: %q", l)
	}
	return do
}

func (e *env) imap(t *testing.T, h *imapclient.UnilateralDataHandler, wire io.Writer) *imapclient.Client {
	t.Helper()
	c, err := imapclient.DialTLS(e.cfg.Listen.IMAPS, &imapclient.Options{TLSConfig: e.client, UnilateralDataHandler: h, DebugWriter: wire})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	if err := c.Login(user, password).Wait(); err != nil {
		t.Fatal(err)
	}
	return c
}

func message(subject, body string) string {
	return "From: Sender <sender@example.net>\r\nTo: me@example.org\r\nSubject: " + subject +
		"\r\nMessage-ID: <" + uuid.NewString() + "@example.net>\r\nDate: Thu, 26 Nov 2026 12:00:00 +0900\r\n" +
		"Content-Type: text/plain; charset=utf-8\r\n\r\n" + body + "\r\n"
}

func TestEndToEnd(t *testing.T) {
	// one run on the default separator, one on Dovecot's Maildir++ one
	for _, tc := range []struct{ driver, sep string }{{"sqlite", "/"}, {"postgres", "."}} {
		t.Run(tc.driver, func(t *testing.T) { endToEnd(t, start(t, tc.driver, withSeparator(tc.sep))) })
	}
}

func endToEnd(t *testing.T, e *env) {
	sep := e.cfg.HierarchySeparator
	vAll, vFlagged := "Virtual"+sep+"All", "Virtual"+sep+"Flagged"
	got := e.deliver(t, []string{user, "nobody@example.org"}, message("=?UTF-8?B?5L2g5aW9?= hello", "first body"))
	if got[user] != nil {
		t.Fatalf("delivery: %v", got[user])
	}
	if se, ok := got["nobody@example.org"].(*smtp.SMTPError); !ok || se.Code != 550 {
		t.Fatalf("unknown recipient: %v", got["nobody@example.org"])
	}

	var mu sync.Mutex
	exists := make(chan uint32, 8)
	idler := e.imap(t, &imapclient.UnilateralDataHandler{Mailbox: func(d *imapclient.UnilateralDataMailbox) {
		mu.Lock()
		defer mu.Unlock()
		if d.NumMessages != nil {
			exists <- *d.NumMessages
		}
	}}, nil)
	if _, err := idler.Select("INBOX", nil).Wait(); err != nil {
		t.Fatal(err)
	}
	idle, err := idler.Idle()
	if err != nil {
		t.Fatal(err)
	}

	var wire syncBuffer
	c := e.imap(t, nil, &wire)
	boxes, err := c.List("", "*", nil).Collect()
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for _, b := range boxes {
		names[b.Mailbox] = true
	}
	for _, want := range []string{"INBOX", "Junk", "Trash", "Sent", vAll, vFlagged} {
		if !names[want] {
			t.Fatalf("LIST lacks %s: %v", want, names)
		}
	}
	for _, capa := range []imap.Cap{imap.CapSpecialUse, imap.CapCreateSpecialUse, imap.CapBinary, imap.CapMove, imap.CapUIDPlus} {
		if !c.Caps().Has(capa) {
			t.Errorf("%s not advertised", capa)
		}
	}
	// RFC 9051 §6.3.9: % returns the level above the virtual mailboxes, which isn't a mailbox
	top, err := c.List("", "%", nil).Collect()
	if err != nil {
		t.Fatal(err)
	}
	level := false
	for _, b := range top {
		if b.Mailbox == "Virtual" {
			level = slices.Contains(b.Attrs, imap.MailboxAttrNoSelect) && slices.Contains(b.Attrs, imap.MailboxAttrHasChildren)
		}
	}
	if !level {
		t.Fatalf("LIST %% lacks the Virtual level: %+v", top)
	}
	sel, err := c.Select("INBOX", nil).Wait()
	if err != nil || sel.NumMessages != 1 {
		t.Fatalf("select: %v %+v", err, sel)
	}
	if !strings.Contains(wire.String(), "* OK [UNSEEN 1]") {
		t.Fatal("SELECT without OK [UNSEEN] (RFC 3501 §6.3.1)")
	}
	msgs, err := c.Fetch(imap.SeqSetNum(1), &imap.FetchOptions{
		UID: true, Flags: true, Envelope: true, RFC822Size: true, BodyStructure: &imap.FetchItemBodyStructure{Extended: true},
		BodySection: []*imap.FetchItemBodySection{
			{Specifier: imap.PartSpecifierHeader, HeaderFields: []string{"Subject", "Delivered-To", "Received"}, Peek: true},
			{Specifier: imap.PartSpecifierText},
		},
	}).Collect()
	if err != nil || len(msgs) != 1 {
		t.Fatalf("fetch: %v %d", err, len(msgs))
	}
	m := msgs[0]
	// the client decodes it; on the wire it stays encoded (RFC 9051 §7.5.2)
	if m.Envelope.Subject != "你好 hello" || !strings.Contains(wire.String(), `"=?UTF-8?B?5L2g5aW9?= hello"`) {
		t.Fatalf("envelope subject %q", m.Envelope.Subject)
	}
	var header, text string
	for _, sec := range m.BodySection {
		if sec.Section.Specifier == imap.PartSpecifierText {
			text = string(sec.Bytes)
		} else {
			header = string(sec.Bytes)
		}
	}
	if !strings.Contains(header, "Delivered-To: me@example.org") || strings.Contains(header, "From:") {
		t.Fatalf("header fields %q", header)
	}
	if !strings.Contains(header, "Received: from mx.example.org ([127.0.0.1])\r\n\tby mail.example.org with LMTP\r\n\tfor <me@example.org>; ") {
		t.Fatalf("no Received trace field (RFC 5321 §4.4): %q", header)
	}
	if text != "first body\r\n" {
		t.Fatalf("text %q", text)
	}
	if bs, ok := m.BodyStructure.(*imap.BodyStructureSinglePart); !ok || bs.MediaType() != "text/plain" {
		t.Fatalf("bodystructure %#v", m.BodyStructure)
	}

	// BODY[TEXT] without PEEK set \Seen
	msgs, _ = c.Fetch(imap.SeqSetNum(1), &imap.FetchOptions{Flags: true}).Collect()
	if !hasFlag(msgs[0].Flags, imap.FlagSeen) {
		t.Fatalf("flags %v", msgs[0].Flags)
	}

	// IDLE sees a new delivery
	if res := e.deliver(t, []string{"alias@example.org"}, message("second", "second body")); res["alias@example.org"] != nil {
		t.Fatal(res)
	}
	select {
	case n := <-exists:
		if n != 2 {
			t.Fatalf("EXISTS %d", n)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no EXISTS during IDLE")
	}
	idle.Close()
	idle.Wait()

	// this connection learns about the new message at its next command
	if err := c.Noop().Wait(); err != nil {
		t.Fatal(err)
	}
	// search: header, text and flags
	sd, err := c.UIDSearch(&imap.SearchCriteria{Body: []string{"SECOND BODY"}}, nil).Wait()
	if err != nil || len(sd.AllUIDs()) != 1 || sd.AllUIDs()[0] != 2 {
		t.Fatalf("body search: %v %+v", err, sd)
	}
	sd, err = c.UIDSearch(&imap.SearchCriteria{Header: []imap.SearchCriteriaHeaderField{{Key: "Subject", Value: "你好"}}}, nil).Wait()
	if err != nil || len(sd.AllUIDs()) != 1 || sd.AllUIDs()[0] != 1 {
		t.Fatalf("decoded subject search: %v %+v", err, sd)
	}
	sd, err = c.UIDSearch(&imap.SearchCriteria{NotFlag: []imap.Flag{imap.FlagSeen}}, nil).Wait()
	if err != nil || len(sd.AllUIDs()) != 1 || sd.AllUIDs()[0] != 2 {
		t.Fatalf("unseen search: %v %+v", err, sd)
	}

	// flagging shows up in the virtual mailbox
	if err := c.Store(imap.UIDSetNum(2), &imap.StoreFlags{Op: imap.StoreFlagsAdd, Flags: []imap.Flag{imap.FlagFlagged}, Silent: true}, nil).Close(); err != nil {
		t.Fatal(err)
	}
	st, err := c.Status(vFlagged, &imap.StatusOptions{NumMessages: true}).Wait()
	if err != nil || *st.NumMessages != 1 {
		t.Fatalf("%s status: %v %+v", vFlagged, err, st)
	}

	// COPY into Junk
	cd, err := c.Copy(imap.UIDSetNum(1), "Junk").Wait()
	if err != nil || cd.DestUIDs.String() != "1" {
		t.Fatalf("copy: %v %+v", err, cd)
	}

	// MOVE to Trash leaves INBOX and Virtual/All
	md, err := c.Move(imap.UIDSetNum(2), "Trash").Wait()
	if err != nil || md.DestUIDs.String() != "1" {
		t.Fatalf("move: %v %+v", err, md)
	}
	st, err = c.Status(vAll, &imap.StatusOptions{NumMessages: true}).Wait()
	if err != nil || *st.NumMessages != 1 {
		t.Fatalf("%s after move: %v %+v", vAll, err, st)
	}

	// UID COPY of a UID that doesn't exist succeeds without COPYUID (RFC 9051 §6.4.9)
	if cd, err := c.Copy(imap.UIDSetNum(999), "Junk").Wait(); err != nil || cd.UIDValidity != 0 {
		t.Fatalf("copy of a missing UID: %v %+v", err, cd)
	}
	// a server must not take flag-extensions it doesn't define (RFC 9051 §9)
	if err := c.Store(imap.UIDSetNum(1), &imap.StoreFlags{Op: imap.StoreFlagsAdd, Flags: []imap.Flag{`\Foo`}}, nil).Close(); err == nil {
		t.Fatal(`STORE \Foo accepted`)
	}

	// APPEND, as clients save Sent and Drafts: flags and date are kept
	// (RFC 9051 §6.3.12), APPENDUID names the message (RFC 4315 §3)
	date := time.Date(2026, 11, 20, 9, 30, 0, 0, time.FixedZone("", 9*60*60))
	saved := message("sent by a client", "sent body")
	ad, err := appendMsg(c, "Sent", saved, &imap.AppendOptions{Flags: []imap.Flag{imap.FlagSeen, "$Label1"}, Time: date})
	if err != nil || ad.UID != 1 {
		t.Fatalf("append: %v %+v", err, ad)
	}
	reader := e.imap(t, nil, nil)
	sentSel, err := reader.Select("Sent", &imap.SelectOptions{ReadOnly: true}).Wait()
	if err != nil || sentSel.UIDValidity != ad.UIDValidity {
		t.Fatalf("Sent: %v %+v, APPENDUID %+v", err, sentSel, ad)
	}
	msgs, err = reader.Fetch(imap.UIDSetNum(1), &imap.FetchOptions{
		Flags: true, InternalDate: true, RFC822Size: true, BodySection: []*imap.FetchItemBodySection{{Peek: true}},
	}).Collect()
	if err != nil || len(msgs) != 1 {
		t.Fatalf("fetch appended: %v %v", err, msgs)
	}
	if m := msgs[0]; !m.InternalDate.Equal(date) || m.RFC822Size != int64(len(saved)) || string(m.BodySection[0].Bytes) != saved ||
		!hasFlag(m.Flags, imap.FlagSeen) || !hasFlag(m.Flags, "$Label1") || len(m.Flags) != 2 {
		t.Fatalf("appended message: %v %d %v %q", m.InternalDate, m.RFC822Size, m.Flags, m.BodySection[0].Bytes)
	}
	limit := int(e.cfg.Limits.MaxMessageSize)
	for _, tc := range []struct {
		mailbox, body string
		code          imap.ResponseCode
	}{
		{"Nope", saved, imap.ResponseCodeTryCreate},
		{vAll, saved, imap.ResponseCodeCannot},
		// under APPENDLIMIT until its bare LFs become CRLF
		{"Sent", strings.Repeat("a\n", limit/2), imap.ResponseCodeTooBig},
	} {
		if _, err := appendMsg(c, tc.mailbox, tc.body, nil); !hasCode(err, tc.code) {
			t.Fatalf("append of %d bytes to %s: %v, want %s", len(tc.body), tc.mailbox, err, tc.code)
		}
	}
	// the refused literals were read to their end
	if err := c.Noop().Wait(); err != nil {
		t.Fatal(err)
	}
	// past APPENDLIMIT the literal is refused before it is sent, after which
	// imapclient drops the connection
	if _, err := appendMsg(e.imap(t, nil, nil), "Sent", strings.Repeat("a", limit+1), nil); !hasCode(err, imap.ResponseCodeTooBig) {
		t.Fatalf("append past APPENDLIMIT: %v", err)
	}
	if _, err := c.Status("Nope", &imap.StatusOptions{NumMessages: true}).Wait(); !hasCode(err, imap.ResponseCodeNonExistent) {
		t.Fatalf("a refused APPEND created its mailbox: %v", err)
	}
	// SAVE with only MIN keeps just the minimum in $, and SELECT empties it
	// (RFC 9051 §6.4.4.1)
	if err := c.Create("Res", nil).Wait(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if _, err := c.Copy(imap.UIDSetNum(1), "Res").Wait(); err != nil {
			t.Fatal(err)
		}
	}
	// imapclient doesn't send SAVE
	raw := e.rawIMAP(t)
	raw(`SELECT "Res"`)
	raw("UID SEARCH RETURN (SAVE MIN) ALL")
	if got := strings.Join(raw("UID FETCH $ (UID)"), ""); strings.Count(got, " FETCH (") != 1 || !strings.Contains(got, "(UID 1)") {
		t.Fatalf("$ after SAVE MIN:\n%s", got)
	}
	raw("SELECT INBOX")
	if got := strings.Join(raw("UID FETCH $ (UID)"), ""); strings.Contains(got, " FETCH (") || !strings.Contains(got, " OK ") {
		t.Fatalf("$ after SELECT:\n%s", got)
	}
	if err := c.Delete("Res").Wait(); err != nil {
		t.Fatal(err)
	}
	// CREATE doesn't subscribe, like Dovecot. RFC 5258 §3.5: an unsubscribed
	// parent of a subscribed mailbox
	projSub, workSub := "Proj"+sep+"Sub", "Work"+sep+"Sub"
	if err := c.Create(projSub, nil).Wait(); err != nil {
		t.Fatal(err)
	}
	if err := c.Subscribe(projSub).Wait(); err != nil {
		t.Fatal(err)
	}
	subs, err := c.List("", "%", &imap.ListOptions{SelectSubscribed: true, SelectRecursiveMatch: true}).Collect()
	if err != nil {
		t.Fatal(err)
	}
	childInfo := false
	for _, b := range subs {
		if b.Mailbox == "Proj" {
			childInfo = b.ChildInfo != nil && b.ChildInfo.Subscribed && !slices.Contains(b.Attrs, imap.MailboxAttrSubscribed)
		}
	}
	if !childInfo {
		t.Fatalf("LIST (SUBSCRIBED RECURSIVEMATCH) lacks Proj with CHILDINFO: %+v", subs)
	}

	// RENAME takes the children and their messages along; subscriptions stay
	// with the names (RFC 9051 §6.3.6)
	if _, err := c.Copy(imap.UIDSetNum(1), projSub).Wait(); err != nil {
		t.Fatal(err)
	}
	before, err := c.Status(projSub, &imap.StatusOptions{UIDValidity: true}).Wait()
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Rename("Proj", "Work", nil).Wait(); err != nil {
		t.Fatal(err)
	}
	after, err := c.Status(workSub, &imap.StatusOptions{NumMessages: true, UIDValidity: true}).Wait()
	if err != nil || *after.NumMessages != 1 || after.UIDValidity != before.UIDValidity {
		t.Fatalf("%s after RENAME: %v %+v, before %+v", workSub, err, after, before)
	}
	if _, err := c.Status(projSub, &imap.StatusOptions{NumMessages: true}).Wait(); !hasCode(err, imap.ResponseCodeNonExistent) {
		t.Fatalf("%s still there after RENAME: %v", projSub, err)
	}
	// DELETE keeps the subscription too (RFC 9051 §6.3.7); LIST (SUBSCRIBED)
	// still returns it (§6.3.9.1)
	if err := c.Subscribe(workSub).Wait(); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{workSub, "Work"} {
		if err := c.Delete(name).Wait(); err != nil {
			t.Fatal(err)
		}
	}
	subs, err = c.List("", "*", &imap.ListOptions{SelectSubscribed: true}).Collect()
	if err != nil {
		t.Fatal(err)
	}
	gone := map[string]bool{}
	for _, b := range subs {
		if slices.Contains(b.Attrs, imap.MailboxAttrNonExistent) && slices.Contains(b.Attrs, imap.MailboxAttrSubscribed) {
			gone[b.Mailbox] = true
		}
	}
	if len(gone) != 2 || !gone[projSub] || !gone[workSub] {
		t.Fatalf("subscriptions without mailboxes: %v in %+v", gone, subs)
	}
	// UNSUBSCRIBE succeeds for a name that isn't subscribed (§6.3.8);
	// SUBSCRIBE takes only mailboxes that exist, like Dovecot
	for _, name := range []string{projSub, workSub, workSub} {
		if err := c.Unsubscribe(name).Wait(); err != nil {
			t.Fatalf("unsubscribe %s: %v", name, err)
		}
	}
	if err := c.Subscribe("Nope").Wait(); !hasCode(err, imap.ResponseCodeNonExistent) {
		t.Fatalf("subscribe to a missing mailbox: %v", err)
	}

	// EXPUNGE
	if err := c.Store(imap.UIDSetNum(1), &imap.StoreFlags{Op: imap.StoreFlagsAdd, Flags: []imap.Flag{imap.FlagDeleted}, Silent: true}, nil).Close(); err != nil {
		t.Fatal(err)
	}
	if gone, err := c.Expunge().Collect(); err != nil || len(gone) != 1 {
		t.Fatalf("expunge: %v %v", err, gone)
	}

	// the moved message's object metadata follows it to Trash
	a := e.srv.Core.Dir.ByName(user)
	trash, err := e.srv.Core.Store(a).MailboxByName(context.Background(), a.ID, "Trash")
	if err != nil {
		t.Fatal(err)
	}
	ms, err := e.srv.Core.Store(a).Messages(context.Background(), a.ID, trash, []uint32{1}, store.FetchWhat{})
	if err != nil || len(ms) != 1 {
		t.Fatalf("trash: %v %v", err, ms)
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		meta, err := e.srv.Core.Blobs.Head(context.Background(), a.ID, ms[0].BlobKey)
		if err == nil && meta.Mailbox == trash.ID && meta.MailboxName == "Trash" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("object metadata never followed the move: %+v %v", meta, err)
		}
		time.Sleep(200 * time.Millisecond)
	}

	// deleting the selected mailbox leaves this connection usable
	if err := c.Create("Tmp", nil).Wait(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Select("Tmp", nil).Wait(); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete("Tmp").Wait(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Fetch(imap.SeqSetNum(1), &imap.FetchOptions{Flags: true}).Collect(); err == nil {
		t.Fatal("FETCH in the deleted mailbox succeeded")
	}
	if err := c.Noop().Wait(); err != nil {
		t.Fatalf("connection after deleting its mailbox: %v", err)
	}
	// and says goodbye to another session that had it selected
	var otherWire syncBuffer
	other := e.imap(t, nil, &otherWire)
	if err := c.Create("Tmp", nil).Wait(); err != nil {
		t.Fatal(err)
	}
	if _, err := other.Select("Tmp", nil).Wait(); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete("Tmp").Wait(); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(10 * time.Second); other.Noop().Wait() == nil; time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the other session outlived its deleted mailbox")
		}
	}
	if !strings.Contains(otherWire.String(), "* BYE The selected mailbox was deleted") {
		t.Fatalf("no BYE before the connection closed: %q", otherWire.String())
	}

	// sieve over ManageSieve files the next list message
	e.managesieve(t, `require ["fileinto", "imap4flags"];
if header :contains "subject" "[list]" { fileinto "Lists"; addflag "\\Seen"; }
if header :contains "subject" "[bad]" { fileinto "Bad`+sep+`"; }
`)
	if res := e.deliver(t, []string{user}, message("[list] digest", "list body")); res[user] != nil {
		t.Fatal(res)
	}
	sel, err = c.Select("Lists", nil).Wait()
	if err != nil || sel.NumMessages != 1 {
		t.Fatalf("Lists after sieve: %v %+v", err, sel)
	}
	// a mailbox name that can't exist falls back to INBOX (RFC 5228 §2.10.6)
	if res := e.deliver(t, []string{user}, message("[bad] name", "fallback body")); res[user] != nil {
		t.Fatal(res)
	}
	sel, err = c.Select("INBOX", nil).Wait()
	if err != nil || sel.NumMessages != 1 {
		t.Fatalf("INBOX after a fileinto to an invalid name: %v %+v", err, sel)
	}

	// postfix SASL and table lookups
	e.dovecotAuth(t)
	e.socketmap(t, "mailbox alias+tag@example.org", "OK "+user)
	e.socketmap(t, "domain example.org", "OK example.org")
	e.socketmap(t, "mailbox nobody@example.org", "NOTFOUND ")

	// the snapshot carries the folders, the subscriptions and the sieve script
	if err := e.srv.Core.WriteSnapshot(context.Background(), e.srv.Core.Store(a), a.ID); err != nil {
		t.Fatal(err)
	}
	data, err := e.srv.Core.Blobs.Snapshot(context.Background(), a.ID)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := snapshot.Read(data)
	if err != nil || snap.Account != a.ID || len(snap.Scripts) != 1 || len(snap.Mailboxes) != 7 {
		t.Fatalf("snapshot: %v %+v", err, snap)
	}
	// the default and virtual mailboxes, and Lists, which fileinto created
	wantSubs := []string{"INBOX", "Junk", "Lists", "Sent", "Trash", vAll, vFlagged}
	if got := slices.Sorted(slices.Values(snap.Subscriptions)); !slices.Equal(got, wantSubs) {
		t.Fatalf("snapshot subscriptions %q, want %q", got, wantSubs)
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func hasFlag(flags []imap.Flag, f imap.Flag) bool {
	for _, x := range flags {
		if x == f {
			return true
		}
	}
	return false
}

func hasCode(err error, code imap.ResponseCode) bool {
	var ie *imap.Error
	return errors.As(err, &ie) && ie.Code == code
}

func appendMsg(c *imapclient.Client, mailbox, body string, opts *imap.AppendOptions) (*imap.AppendData, error) {
	cmd := c.Append(mailbox, int64(len(body)), opts)
	// a refused literal fails the write; Wait has the server's answer
	io.WriteString(cmd, body)
	cmd.Close()
	return cmd.Wait()
}

// managesieve speaks RFC 5804: STARTTLS, PLAIN, non-synchronizing literals.
func (e *env) managesieve(t *testing.T, script string) {
	t.Helper()
	conn, err := net.Dial("tcp", e.cfg.Listen.ManageSieve)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	r := bufio.NewReader(conn)
	expectOK := func() []string {
		t.Helper()
		var lines []string
		for {
			l, err := r.ReadString('\n')
			if err != nil {
				t.Fatal(err)
			}
			l = strings.TrimRight(l, "\r\n")
			if strings.HasPrefix(l, "OK") {
				return lines
			}
			if strings.HasPrefix(l, "NO") || strings.HasPrefix(l, "BYE") {
				t.Fatalf("managesieve: %s", l)
			}
			lines = append(lines, l)
		}
	}
	caps := strings.Join(expectOK(), "\n")
	if !strings.Contains(caps, `"STARTTLS"`) {
		t.Fatalf("capabilities %s", caps)
	}
	fmt.Fprintf(conn, "STARTTLS\r\n")
	expectOK()
	tc := tls.Client(conn, e.client)
	r = bufio.NewReader(tc)
	caps = strings.Join(expectOK(), "\n")
	if !strings.Contains(caps, `"SASL" "PLAIN"`) || !strings.Contains(caps, "imap4flags") {
		t.Fatalf("capabilities after TLS %s", caps)
	}
	b64 := base64.StdEncoding.EncodeToString([]byte("\x00" + user + "\x00" + password))
	fmt.Fprintf(tc, "AUTHENTICATE \"PLAIN\" {%d+}\r\n%s\r\n", len(b64), b64)
	expectOK()
	fmt.Fprintf(tc, "PUTSCRIPT \"lists\" {%d+}\r\n%s\r\n", len(script), script)
	expectOK()
	fmt.Fprintf(tc, "SETACTIVE \"lists\"\r\n")
	expectOK()
	fmt.Fprintf(tc, "LISTSCRIPTS\r\n")
	if l := expectOK(); len(l) != 1 || l[0] != `"lists" ACTIVE` {
		t.Fatalf("listscripts %v", l)
	}
	fmt.Fprintf(tc, "RENAMESCRIPT \"lists\" \"filters\"\r\n")
	expectOK()
	fmt.Fprintf(tc, "GETSCRIPT \"filters\"\r\n")
	if l := strings.Join(expectOK(), "\n"); !strings.Contains(l, `fileinto "Lists"`) {
		t.Fatalf("getscript %q", l)
	}
	fmt.Fprintf(tc, "PUTSCRIPT \"broken\" {9+}\r\nif true {\r\n")
	if l, _ := r.ReadString('\n'); !strings.HasPrefix(l, "NO") {
		t.Fatalf("broken script accepted: %q", l)
	}
	fmt.Fprintf(tc, "LOGOUT\r\n")
}

func (e *env) dovecotAuth(t *testing.T) {
	t.Helper()
	conn, err := net.Dial("tcp", e.cfg.Listen.Auth)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	r := bufio.NewReader(conn)
	fmt.Fprintf(conn, "VERSION\t1\t1\nCPID\t42\n")
	for {
		l, err := r.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if l == "DONE\n" {
			break
		}
	}
	try := func(pass, want string) {
		t.Helper()
		resp := base64.StdEncoding.EncodeToString([]byte("\x00" + user + "\x00" + pass))
		fmt.Fprintf(conn, "AUTH\t1\tPLAIN\tservice=smtp\trip=192.0.2.1\tresp=%s\n", resp)
		l, err := r.ReadString('\n')
		if err != nil || !strings.HasPrefix(l, want) {
			t.Fatalf("auth %q: got %q %v", pass, l, err)
		}
	}
	try(password, "OK\t1\tuser="+user)
	try("wrong", "FAIL\t1")
}

func (e *env) socketmap(t *testing.T, req, want string) {
	t.Helper()
	conn, err := net.Dial("tcp", e.cfg.Listen.Socketmap)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	fmt.Fprintf(conn, "%d:%s,", len(req), req)
	buf := make([]byte, 512)
	n, _ := conn.Read(buf)
	if got := string(buf[:n]); got != fmt.Sprintf("%d:%s,", len(want), want) {
		t.Fatalf("socketmap %q = %q, want %q", req, got, want)
	}
}

func TestProxyProtocol(t *testing.T) {
	e := start(t, "sqlite", func(c *config.Config) { c.Listen.ProxyTrusted = []string{"127.0.0.1"} })
	login := func(client, pass string) string {
		t.Helper()
		conn, err := net.Dial("tcp", e.cfg.Listen.IMAPS)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		fmt.Fprintf(conn, "PROXY TCP4 %s 192.0.2.1 40000 993\r\n", client)
		tc := tls.Client(conn, e.client)
		r := bufio.NewReader(tc)
		for want := "* OK"; ; want = "a " {
			l, err := r.ReadString('\n')
			if err != nil {
				t.Fatal(err)
			}
			if !strings.HasPrefix(l, want) {
				continue
			}
			if want == "a " {
				return l
			}
			fmt.Fprintf(tc, "a LOGIN %q %q\r\n", user, pass)
		}
	}
	for i := 0; i < 4; i++ {
		if l := login("192.0.2.10", "wrong"); !strings.HasPrefix(l, "a NO") {
			t.Fatalf("wrong password: %q", l)
		}
	}
	// the throttle counts the client the header names, not the proxy
	if l := login("192.0.2.10", password); !strings.HasPrefix(l, "a NO") {
		t.Fatalf("throttled client logged in: %q", l)
	}
	if l := login("192.0.2.11", password); !strings.HasPrefix(l, "a OK") {
		t.Fatalf("another client behind the same proxy: %q", l)
	}
}

// Copying, moving or appending into Junk teaches rspamd spam; moving out of
// it teaches ham, unless it goes to Trash.
func TestSpamLearning(t *testing.T) {
	type learned struct{ path, password, body string }
	got := make(chan learned, 16)
	controller := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		got <- learned{r.URL.Path, r.Header.Get("Password"), string(body)}
	}))
	t.Cleanup(controller.Close)
	t.Setenv("FUBAKO_TEST_RSPAMD_PASSWORD", "learn secret")
	e := start(t, "sqlite", func(c *config.Config) {
		c.Rspamd = config.Rspamd{Controller: controller.URL, PasswordEnv: "FUBAKO_TEST_RSPAMD_PASSWORD"}
	})
	// learning is queued in order, so a request nothing should have made
	// arrives before the next expected one
	expect := func(path, subject string) {
		t.Helper()
		select {
		case l := <-got:
			if l.path != path || l.password != "learn secret" || !strings.Contains(l.body, "\r\nSubject: "+subject+"\r\n") {
				t.Fatalf("rspamd got %s with password %q for %q, want %s for %q", l.path, l.password, l.body, path, subject)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("rspamd got no %s for %q", path, subject)
		}
	}
	for _, s := range []string{"one", "two"} {
		if res := e.deliver(t, []string{user}, message(s, s)); res[user] != nil {
			t.Fatal(res)
		}
	}
	c := e.imap(t, nil, nil)
	if _, err := c.Select("INBOX", nil).Wait(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Copy(imap.UIDSetNum(1), "Junk").Wait(); err != nil {
		t.Fatal(err)
	}
	expect("/learnspam", "one")
	if _, err := c.Move(imap.UIDSetNum(2), "Junk").Wait(); err != nil {
		t.Fatal(err)
	}
	expect("/learnspam", "two")
	if _, err := c.Select("Junk", nil).Wait(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Move(imap.UIDSetNum(1), "Trash").Wait(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Move(imap.UIDSetNum(2), "INBOX").Wait(); err != nil {
		t.Fatal(err)
	}
	expect("/learnham", "two")
	if _, err := appendMsg(c, "Junk", message("three", "three"), nil); err != nil {
		t.Fatal(err)
	}
	expect("/learnspam", "three")
	select {
	case l := <-got:
		t.Fatalf("rspamd got an extra %s for %q", l.path, l.body)
	case <-time.After(500 * time.Millisecond):
	}
}

// Two nodes share one PostgreSQL database and bucket: each sees the other's
// changes, the background work runs on one of them, and the other takes it
// over when that one stops.
func TestTwoNodes(t *testing.T) {
	first := start(t, "postgres")
	cfg := *first.cfg
	cfg.Listen = config.Listen{IMAPS: testenv.FreeAddr(t), LMTP: testenv.FreeAddr(t)}
	cfg.Storage.CacheDir = filepath.Join(t.TempDir(), "cache")
	second := run(t, &cfg, first.client)

	isLeader := func(e *env) bool { return e.srv.Core.Shards["main"].Leader() }
	var leader, other *env
	for deadline := time.Now().Add(15 * time.Second); leader == nil; time.Sleep(100 * time.Millisecond) {
		switch {
		case isLeader(first) && isLeader(second):
			t.Fatal("both nodes lead")
		case isLeader(first):
			leader, other = first, second
		case isLeader(second):
			leader, other = second, first
		}
		if time.Now().After(deadline) {
			t.Fatal("no node leads")
		}
	}

	// IDLE on one node sees a delivery through the other
	exists := make(chan uint32, 8)
	idler := other.imap(t, &imapclient.UnilateralDataHandler{Mailbox: func(d *imapclient.UnilateralDataMailbox) {
		if d.NumMessages != nil {
			exists <- *d.NumMessages
		}
	}}, nil)
	if _, err := idler.Select("INBOX", nil).Wait(); err != nil {
		t.Fatal(err)
	}
	idle, err := idler.Idle()
	if err != nil {
		t.Fatal(err)
	}
	if res := leader.deliver(t, []string{user}, message("across nodes", "body")); res[user] != nil {
		t.Fatal(res)
	}
	select {
	case n := <-exists:
		if n != 1 {
			t.Fatalf("EXISTS %d", n)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no EXISTS for a delivery through the other node")
	}
	idle.Close()
	idle.Wait()

	// a MOVE through the node that doesn't lead still gets its object's
	// metadata rewritten, by the one that does
	a := other.srv.Core.Dir.ByName(user)
	st := other.srv.Core.Store(a)
	c := other.imap(t, nil, nil)
	moved := func(from, to string) {
		t.Helper()
		if _, err := c.Select(from, nil).Wait(); err != nil {
			t.Fatal(err)
		}
		md, err := c.Move(imap.SeqSetNum(1), to).Wait()
		if err != nil {
			t.Fatal(err)
		}
		dst, err := st.MailboxByName(context.Background(), a.ID, to)
		if err != nil {
			t.Fatal(err)
		}
		ms, err := st.Messages(context.Background(), a.ID, dst, []uint32{uint32(md.DestUIDs.(imap.UIDSet)[0].Start)}, store.FetchWhat{})
		if err != nil || len(ms) != 1 {
			t.Fatalf("%s after MOVE: %v %v", to, err, ms)
		}
		for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
			meta, err := other.srv.Core.Blobs.Head(context.Background(), a.ID, ms[0].BlobKey)
			if err == nil && meta.Mailbox == dst.ID && meta.MailboxName == to {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("object metadata never followed the move to %s: %+v %v", to, meta, err)
			}
		}
	}
	moved("INBOX", "Trash")

	// the other node takes over when the leader stops
	leader.stop()
	for deadline := time.Now().Add(30 * time.Second); !isLeader(other); time.Sleep(200 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the remaining node never took over")
		}
	}
	moved("Trash", "Junk")
}
