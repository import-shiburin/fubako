// Package sieve runs a global script and the user's active script against an
// incoming message and turns the result into deliveries.
package sieve

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/textproto"
	"os"
	"strings"

	gosieve "github.com/foxcpp/go-sieve"
	"github.com/foxcpp/go-sieve/interp"
	"github.com/foxcpp/go-sieve/lexer"

	"github.com/import-shiburin/fubako/internal/msg"
)

type Engine struct {
	before   *interp.Script
	redirect bool
}

// New loads the global script (none if beforePath is ""). redirect says
// whether redirect actions have somewhere to go.
func New(beforePath string, redirect bool) (*Engine, error) {
	e := &Engine{redirect: redirect}
	if beforePath != "" {
		src, err := os.ReadFile(beforePath)
		if err != nil {
			return nil, err
		}
		if e.before, err = e.Compile(src); err != nil {
			return nil, fmt.Errorf("sieve %s: %w", beforePath, err)
		}
	}
	return e, nil
}

// Compile checks a script and prepares it to run.
func (e *Engine) Compile(src []byte) (*interp.Script, error) {
	if !e.redirect && usesRedirect(src) {
		return nil, fmt.Errorf("redirect is not available on this server")
	}
	return gosieve.Load(bytes.NewReader(src), gosieve.DefaultOptions())
}

func usesRedirect(src []byte) bool {
	toks, err := lexer.Lex(bytes.NewReader(src), &lexer.Options{MaxTokens: 5000})
	if err != nil {
		return false // Load reports the error
	}
	for _, t := range toks {
		if id, ok := t.(lexer.Identifier); ok && strings.EqualFold(id.Text, "redirect") {
			return true
		}
	}
	return false
}

type Envelope struct {
	From string
	To   string
}

type Delivery struct {
	Mailbox string
	Flags   []string
}

// Result says what to do with a message. No deliveries, redirects or reject
// means discard.
type Result struct {
	Deliveries []Delivery
	Redirects  []string
	Reject     string
}

// Run executes the global script, then the user's (nil for none) unless the
// global one already cancelled the implicit keep. A failing script falls back
// to keeping the message, as RFC 5228 §2.10.6 requires.
func (e *Engine) Run(ctx context.Context, user *interp.Script, env Envelope, raw, header []byte) *Result {
	m := message(raw, header)
	ev := interp.EnvelopeStatic{From: env.From, To: env.To}
	var actions []interp.AppliedAction
	var flags []string
	run := func(s *interp.Script) error {
		d := interp.NewRuntimeData(s, policy{e.redirect}, ev, m)
		d.OnAction = func(_ context.Context, a interp.AppliedAction, _ *interp.RuntimeData) error {
			actions = append(actions, a)
			return nil
		}
		err := s.Execute(ctx, d)
		flags = d.Flags
		return err
	}
	if e.before != nil {
		if err := run(e.before); err != nil {
			slog.Warn("sieve: global script failed, keeping", "err", err)
			return &Result{Deliveries: []Delivery{{Mailbox: "INBOX"}}}
		}
	}
	if user != nil && keepsImplicitly(actions) {
		before := len(actions)
		if err := run(user); err != nil {
			slog.Warn("sieve: user script failed, keeping", "err", err)
			actions = actions[:before]
			return result(actions, nil, true)
		}
	}
	return result(actions, flags, keepsImplicitly(actions))
}

func keepsImplicitly(actions []interp.AppliedAction) bool {
	for _, a := range actions {
		switch a := a.(type) {
		case interp.ActionKeep, interp.ActionDiscard, interp.ActionReject, interp.ActionEReject:
			return false
		case interp.ActionFileInto:
			if !a.Copy {
				return false
			}
		case interp.ActionRedirect:
			if !a.Copy {
				return false
			}
		}
	}
	return true
}

func result(actions []interp.AppliedAction, flags []string, implicitKeep bool) *Result {
	r := &Result{}
	seen := map[string]bool{}
	deliver := func(mailbox string, f []string) {
		if strings.EqualFold(mailbox, "INBOX") {
			mailbox = "INBOX"
		}
		if seen[mailbox] {
			return
		}
		seen[mailbox] = true
		r.Deliveries = append(r.Deliveries, Delivery{Mailbox: mailbox, Flags: f})
	}
	for _, a := range actions {
		switch a := a.(type) {
		case interp.ActionKeep:
			deliver("INBOX", a.Flags)
		case interp.ActionFileInto:
			deliver(a.Mailbox, a.Flags)
		case interp.ActionRedirect:
			r.Redirects = append(r.Redirects, a.Address)
		case interp.ActionReject:
			r.Reject = reason(a.Reason)
		case interp.ActionEReject:
			r.Reject = reason(a.Reason)
		}
	}
	if r.Reject != "" {
		return &Result{Reject: r.Reject}
	}
	if implicitKeep {
		deliver("INBOX", flags)
	}
	return r
}

// reason keeps a reject with an empty reason (an unset variable) a reject
// rather than a silent discard (RFC 5429 §2.2: reject refuses delivery).
func reason(s string) string {
	if strings.TrimSpace(s) == "" {
		return "Message rejected"
	}
	return s
}

type policy struct{ redirect bool }

func (p policy) RedirectAllowed(context.Context, *interp.RuntimeData, string) (bool, error) {
	return p.redirect, nil
}

// message decodes header values, since sieve compares them as Unicode
// (RFC 5228 §2.7.2).
func message(raw, header []byte) interp.MessageStatic {
	h := textproto.MIMEHeader{}
	parsed := msg.ParseHeader(header)
	fields := parsed.Fields()
	for fields.Next() {
		h.Add(fields.Key(), msg.DecodeWords(fields.Value()))
	}
	return interp.MessageStatic{Size: len(raw), Header: h, RawMessage: raw}
}
