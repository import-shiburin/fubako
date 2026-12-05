// Package lmtp accepts deliveries from the MTA and files them with sieve.
package lmtp

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/emersion/go-smtp"
	"github.com/foxcpp/go-sieve/interp"

	"github.com/import-shiburin/fubako/internal/core"
	"github.com/import-shiburin/fubako/internal/directory"
	"github.com/import-shiburin/fubako/internal/msg"
	"github.com/import-shiburin/fubako/internal/sieve"
	"github.com/import-shiburin/fubako/internal/store"
)

type Server struct {
	Core     *core.Core
	Sieve    *sieve.Engine
	Hostname string
	// RedirectSMTP is where sieve redirects are submitted; "" disables them.
	RedirectSMTP string

	scripts sync.Map // account ID -> *compiled
}

type compiled struct {
	src    string
	script *interp.Script
}

func (s *Server) SMTP() *smtp.Server {
	srv := smtp.NewServer(s)
	srv.LMTP = true
	srv.Domain = s.Hostname
	srv.MaxMessageBytes = s.Core.MaxSize
	srv.MaxRecipients = 1000
	srv.ReadTimeout = 10 * time.Minute
	srv.WriteTimeout = time.Minute
	srv.EnableSMTPUTF8 = true
	return srv
}

func (s *Server) NewSession(c *smtp.Conn) (smtp.Session, error) { return &session{s: s, conn: c}, nil }

type recipient struct {
	addr string
	acct *directory.Account
}

type session struct {
	s     *Server
	conn  *smtp.Conn
	from  string
	rcpts []recipient
}

func (ss *session) Reset()        { ss.from, ss.rcpts = "", nil }
func (ss *session) Logout() error { return nil }

func (ss *session) Mail(from string, _ *smtp.MailOptions) error {
	ss.from = from
	return nil
}

func (ss *session) Rcpt(to string, _ *smtp.RcptOptions) error {
	a := ss.s.Core.Dir.ByAddress(to)
	if a == nil {
		return &smtp.SMTPError{Code: 550, EnhancedCode: smtp.EnhancedCode{5, 1, 1}, Message: "No such user here"}
	}
	if err := ss.s.Core.Ensure(context.Background(), a); err != nil {
		slog.Error("lmtp: account", "account", a.Name, "err", err)
		return tempfail
	}
	ss.rcpts = append(ss.rcpts, recipient{addr: to, acct: a})
	return nil
}

var tempfail = &smtp.SMTPError{Code: 451, EnhancedCode: smtp.EnhancedCode{4, 3, 0}, Message: "Temporary failure, try again later"}

func (ss *session) Data(io.Reader) error {
	return errors.New("lmtp: Data called on an LMTP session")
}

func (ss *session) LMTPData(r io.Reader, status smtp.StatusCollector) error {
	raw, err := msg.ReadNormalized(r, ss.s.Core.MaxSize)
	if errors.Is(err, msg.ErrTooBig) {
		for _, rc := range ss.rcpts {
			status.SetStatus(rc.addr, &smtp.SMTPError{Code: 552, EnhancedCode: smtp.EnhancedCode{5, 2, 3}, Message: "Message too big"})
		}
		return nil
	}
	if err != nil {
		return err
	}
	base, err := core.Prepare(raw)
	if err != nil {
		slog.Error("lmtp: parsing message", "err", err)
		return tempfail
	}
	for _, rc := range ss.rcpts {
		status.SetStatus(rc.addr, ss.deliver(rc, base))
	}
	return nil
}

func (ss *session) deliver(rc recipient, base *core.Prepared) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	// Dovecot's LMTP adds these too; Delivered-To and Received name the recipient.
	prefix := fmt.Sprintf("Return-Path: <%s>\r\nDelivered-To: %s\r\n", ss.from, rc.addr) + ss.received(rc.addr)
	p := *base
	p.Raw = append([]byte(prefix), base.Raw...)
	p.Header = append([]byte(prefix), base.Header...)

	script, err := ss.s.userScript(ctx, rc.acct)
	if err != nil {
		slog.Error("lmtp: loading sieve script", "account", rc.acct.Name, "err", err)
		return tempfail
	}
	res := ss.s.Sieve.Run(ctx, script, sieve.Envelope{From: ss.from, To: rc.addr}, p.Raw, p.Header)
	if res.Reject != "" {
		return &smtp.SMTPError{Code: 550, EnhancedCode: smtp.EnhancedCode{5, 7, 1}, Message: oneLine(res.Reject)}
	}
	var places []core.Placement
	seen := map[string]bool{}
	for _, d := range res.Deliveries {
		m, err := ss.s.Core.DeliveryMailbox(ctx, rc.acct, d.Mailbox)
		if errors.Is(err, store.ErrInvalidName) || err == nil && m.Virtual != "" {
			// RFC 5228 §2.10.6: an action that can't be done falls back to implicit keep
			slog.Warn("lmtp: sieve target can't hold mail, keeping in INBOX", "account", rc.acct.Name, "mailbox", d.Mailbox)
			m, err = ss.s.Core.DeliveryMailbox(ctx, rc.acct, store.Inbox)
		}
		if err != nil {
			slog.Error("lmtp: delivery failed", "account", rc.acct.Name, "mailbox", d.Mailbox, "err", err)
			return tempfail
		}
		if !seen[m.ID] {
			seen[m.ID] = true
			places = append(places, core.Placement{Mailbox: m, Flags: d.Flags})
		}
	}
	// all or nothing, so the MTA's retry after a failure duplicates nothing
	if len(places) > 0 {
		if _, err := ss.s.Core.Save(ctx, rc.acct, places, &p, time.Now()); err != nil {
			slog.Error("lmtp: delivery failed", "account", rc.acct.Name, "err", err)
			return tempfail
		}
	}
	for _, to := range res.Redirects {
		if err := ss.s.redirect(ctx, ss.from, to, p.Raw); err != nil {
			slog.Error("lmtp: redirect failed", "account", rc.acct.Name, "to", to, "err", err)
			if len(places) == 0 {
				// nothing was kept, so a retry duplicates nothing
				return tempfail
			}
		}
	}
	return nil
}

func oneLine(s string) string { return strings.Join(strings.Fields(s), " ") }

// received is the trace field of the delivery to rcpt (RFC 5321 §4.4, "with
// LMTP" from RFC 3848).
func (ss *session) received(rcpt string) string {
	from := ss.conn.Hostname()
	if host, _, err := net.SplitHostPort(ss.conn.Conn().RemoteAddr().String()); err == nil {
		if strings.Contains(host, ":") {
			host = "IPv6:" + host
		}
		from += " ([" + host + "])"
	}
	return fmt.Sprintf("Received: from %s\r\n\tby %s with LMTP\r\n\tfor <%s>; %s\r\n", from, ss.s.Hostname, rcpt, time.Now().Format(time.RFC1123Z))
}

func (s *Server) userScript(ctx context.Context, a *directory.Account) (*interp.Script, error) {
	sc, err := s.Core.Store(a).ActiveScript(ctx, a.ID)
	if err != nil || sc == nil {
		return nil, err
	}
	if c, ok := s.scripts.Load(a.ID); ok && c.(*compiled).src == string(sc.Content) {
		return c.(*compiled).script, nil
	}
	script, err := s.Sieve.Compile(sc.Content)
	if err != nil {
		// stored scripts were checked on upload; one failing now is skipped, not fatal
		slog.Warn("lmtp: active sieve script does not compile, ignoring it", "account", a.Name, "script", sc.Name, "err", err)
		return nil, nil
	}
	s.scripts.Store(a.ID, &compiled{src: string(sc.Content), script: script})
	return script, nil
}

func (s *Server) redirect(ctx context.Context, from, to string, raw []byte) error {
	if s.RedirectSMTP == "" {
		return errors.New("no redirect relay configured")
	}
	c, err := smtp.Dial(s.RedirectSMTP)
	if err != nil {
		return err
	}
	defer c.Close()
	if deadline, ok := ctx.Deadline(); ok {
		c.CommandTimeout, c.SubmissionTimeout = time.Until(deadline), time.Until(deadline)
	}
	if err := c.Hello(s.Hostname); err != nil {
		return err
	}
	if err := c.Mail(from, nil); err != nil {
		return err
	}
	if err := c.Rcpt(to, nil); err != nil {
		return err
	}
	w, err := c.Data()
	if err != nil {
		return err
	}
	if _, err := io.Copy(w, bytes.NewReader(raw)); err != nil {
		w.Close()
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	return c.Quit()
}
