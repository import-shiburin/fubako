// Package imapd serves the store over IMAP with go-imap's server.
package imapd

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapserver"

	"github.com/import-shiburin/fubako/internal/core"
	"github.com/import-shiburin/fubako/internal/directory"
	"github.com/import-shiburin/fubako/internal/store"
)

type Server struct {
	Core     *core.Core
	Throttle *directory.Throttle
	Sep      string
	TLS      *tls.Config
}

func (s *Server) New() *imapserver.Server {
	return imapserver.New(&imapserver.Options{
		NewSession: func(c *imapserver.Conn) (imapserver.Session, *imapserver.GreetingData, error) {
			return &session{s: s, conn: c}, nil, nil
		},
		Caps: imap.CapSet{imap.CapIMAP4rev1: {}, imap.CapIMAP4rev2: {},
			imap.CapSpecialUse: {}, imap.CapCreateSpecialUse: {}, imap.CapBinary: {}},
		TLSConfig: s.TLS,
		Logger:    logger{},
	})
}

type logger struct{}

func (logger) Printf(format string, args ...any) { slog.Warn("imap: " + fmt.Sprintf(format, args...)) }

type session struct {
	s    *Server
	conn *imapserver.Conn
	// mu is held by every command and by each poll of IDLE: go-imap starts the
	// next command without waiting for IDLE's goroutine when a client ends
	// IDLE with something other than DONE (imapserver/idle.go).
	mu   sync.Mutex
	acct *directory.Account
	st   *store.Store
	sel  *selected
	// searchRes holds the UIDs saved by SEARCH RETURN (SAVE), for "$".
	searchRes []uint32
}

var (
	_ imapserver.SessionIMAP4rev2      = (*session)(nil)
	_ imapserver.SessionAppendLimit    = (*session)(nil)
	_ imapserver.SessionUnauthenticate = (*session)(nil)
)

func ctx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 2*time.Minute)
}

func (ss *session) remote() string {
	host, _, err := net.SplitHostPort(ss.conn.NetConn().RemoteAddr().String())
	if err != nil {
		return ss.conn.NetConn().RemoteAddr().String()
	}
	return host
}

func (ss *session) Close() error {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	ss.unselect()
	return nil
}

func (ss *session) Login(username, password string) error {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	ip := ss.remote()
	if wait := ss.s.Throttle.Blocked(ip); wait > 0 {
		slog.Info("imap: login refused while throttled", "user", username, "remote", ip, "wait", wait.Round(time.Second))
		return imapserver.ErrAuthFailed
	}
	a := ss.s.Core.Dir.Authenticate(username, password)
	if a == nil {
		ss.s.Throttle.Fail(ip)
		slog.Info("imap: authentication failed", "user", username, "remote", ip)
		return imapserver.ErrAuthFailed
	}
	ss.s.Throttle.Succeed(ip)
	c, cancel := ctx()
	defer cancel()
	if err := ss.s.Core.Ensure(c, a); err != nil {
		return internal(err)
	}
	ss.acct, ss.st = a, ss.s.Core.Store(a)
	return nil
}

func (ss *session) Unauthenticate() error {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	ss.unselect()
	ss.acct, ss.st, ss.searchRes = nil, nil, nil
	return nil
}

func (ss *session) AppendLimit() uint32 { return uint32(min(ss.s.Core.MaxSize, 1<<32-1)) }

func (ss *session) Namespace() (*imap.NamespaceData, error) {
	return &imap.NamespaceData{Personal: []imap.NamespaceDescriptor{{Prefix: "", Delim: rune(ss.s.Sep[0])}}}, nil
}

func internal(err error) error {
	slog.Error("imap: internal error", "err", err)
	return &imap.Error{Type: imap.StatusResponseTypeNo, Code: imap.ResponseCodeServerBug, Text: "Internal error, try again later"}
}

func no(code imap.ResponseCode, text string) error {
	return &imap.Error{Type: imap.StatusResponseTypeNo, Code: code, Text: text}
}

func storeErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, store.ErrNotFound):
		return no(imap.ResponseCodeNonExistent, "No such mailbox")
	case errors.Is(err, store.ErrExists):
		return no(imap.ResponseCodeAlreadyExists, "Mailbox already exists")
	case errors.Is(err, store.ErrVirtual):
		return no(imap.ResponseCodeCannot, "Not possible in a virtual mailbox")
	case errors.Is(err, store.ErrInboxProtect):
		return no(imap.ResponseCodeCannot, "INBOX cannot be deleted")
	case errors.Is(err, store.ErrHasChildren):
		return no(imap.ResponseCodeHasChildren, "Delete the child mailboxes first")
	case errors.Is(err, store.ErrInvalidName):
		return no(imap.ResponseCodeCannot, err.Error())
	}
	return internal(err)
}
