// Package managesieve implements the ManageSieve protocol (RFC 5804) over the
// store's per-account scripts.
package managesieve

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/import-shiburin/fubako/internal/core"
	"github.com/import-shiburin/fubako/internal/directory"
	"github.com/import-shiburin/fubako/internal/listener"
	"github.com/import-shiburin/fubako/internal/sieve"
	"github.com/import-shiburin/fubako/internal/store"
)

type Server struct {
	Core     *core.Core
	Sieve    *sieve.Engine
	Throttle *directory.Throttle
	TLS      *tls.Config
	MaxSize  int64
	// Extensions is advertised in the SIEVE capability.
	Extensions []string
}

func (s *Server) Serve(ln net.Listener) error { return listener.Serve(ln, s.handle) }

type conn struct {
	s    *Server
	nc   net.Conn
	r    *bufio.Reader
	w    *bufio.Writer
	tls  bool
	acct *directory.Account
}

const idleTimeout = 30 * time.Minute

func (s *Server) handle(nc net.Conn) {
	defer nc.Close()
	_, isTLS := nc.(*tls.Conn)
	c := &conn{s: s, nc: nc, r: bufio.NewReader(nc), w: bufio.NewWriter(nc), tls: isTLS}
	c.capabilities()
	c.ok("", "fubako ManageSieve ready")
	for {
		nc.SetReadDeadline(time.Now().Add(idleTimeout))
		args, err := c.readCommand()
		if errors.Is(err, errTooLong) {
			c.bye("Command too long")
			return
		}
		if err != nil {
			var pe protocolError
			if errors.As(err, &pe) {
				c.no("", string(pe))
				continue
			}
			return
		}
		if len(args) == 0 {
			continue
		}
		if !c.dispatch(strings.ToUpper(args[0]), args[1:]) {
			return
		}
	}
}

type protocolError string

func (e protocolError) Error() string { return string(e) }

// errTooLong ends the connection: the rest of such a command can't be told
// apart from the next one.
var errTooLong = errors.New("command too long")

// readCommand reads one command: atoms, quoted strings and literals, in all
// 64 KiB before authentication and MaxSize more after it.
func (c *conn) readCommand() ([]string, error) {
	limit := 64 << 10
	if c.acct != nil {
		limit += int(c.s.MaxSize)
	}
	var args []string
	for {
		line, err := c.readLine(&limit)
		if err != nil {
			return nil, err
		}
		line = strings.TrimRight(line, "\r\n")
		literal := -1
		for len(line) > 0 {
			switch {
			case line[0] == ' ':
				line = line[1:]
			case line[0] == '"':
				s, rest, err := unquote(line)
				if err != nil {
					return nil, err
				}
				args, line = append(args, s), rest
			case line[0] == '{':
				end := strings.IndexByte(line, '}')
				if end < 0 || end != len(line)-1 {
					return nil, protocolError("malformed literal")
				}
				n, err := strconv.Atoi(strings.TrimSuffix(line[1:end], "+"))
				if err != nil || n < 0 {
					return nil, protocolError("malformed literal")
				}
				if n > limit {
					return nil, errTooLong
				}
				literal, line = n, ""
			default:
				end := strings.IndexByte(line, ' ')
				if end < 0 {
					end = len(line)
				}
				args, line = append(args, line[:end]), line[end:]
			}
		}
		if literal < 0 {
			return args, nil
		}
		limit -= literal
		buf := make([]byte, literal)
		if _, err := io.ReadFull(c.r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf))
		// the command continues on the rest of the line after the literal
	}
}

// readLine reads through the next LF, at most *limit bytes, and takes what it
// read off *limit.
func (c *conn) readLine(limit *int) (string, error) {
	var line []byte
	for {
		chunk, err := c.r.ReadSlice('\n')
		if len(line)+len(chunk) > *limit {
			return "", errTooLong
		}
		line = append(line, chunk...)
		if err == bufio.ErrBufferFull {
			continue
		}
		if err != nil {
			return "", err
		}
		*limit -= len(line)
		return string(line), nil
	}
}

func unquote(s string) (string, string, error) {
	var b strings.Builder
	for i := 1; i < len(s); i++ {
		switch s[i] {
		case '\\':
			if i+1 >= len(s) {
				return "", "", protocolError("malformed string")
			}
			i++
			b.WriteByte(s[i])
		case '"':
			return b.String(), s[i+1:], nil
		default:
			b.WriteByte(s[i])
		}
	}
	return "", "", protocolError("unterminated string")
}

func quote(s string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(s) + `"`
}

func (c *conn) send(format string, args ...any) {
	fmt.Fprintf(c.w, format+"\r\n", args...)
	c.w.Flush()
}

func (c *conn) ok(code, text string) { c.status("OK", code, text) }
func (c *conn) no(code, text string) { c.status("NO", code, text) }
func (c *conn) bye(text string)      { c.send("BYE %s", quote(text)) }

func (c *conn) status(kind, code, text string) {
	if code != "" {
		c.send("%s (%s) %s", kind, code, quote(text))
		return
	}
	c.send("%s %s", kind, quote(text))
}

func (c *conn) capabilities() {
	c.send(`"IMPLEMENTATION" "fubako"`)
	if c.tls {
		c.send(`"SASL" "PLAIN"`)
	} else {
		c.send(`"SASL" ""`)
		if c.s.TLS != nil {
			c.send(`"STARTTLS"`)
		}
	}
	c.send(`"SIEVE" %s`, quote(strings.Join(c.s.Extensions, " ")))
	c.send(`"VERSION" "1.0"`)
	if c.acct != nil {
		c.send(`"OWNER" %s`, quote(c.acct.Name))
	}
}

func (c *conn) remote() string {
	host, _, err := net.SplitHostPort(c.nc.RemoteAddr().String())
	if err != nil {
		return c.nc.RemoteAddr().String()
	}
	return host
}

// dispatch runs a command and reports whether the connection stays open.
func (c *conn) dispatch(cmd string, args []string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	switch cmd {
	case "LOGOUT":
		c.ok("", "Bye")
		return false
	case "CAPABILITY":
		c.capabilities()
		c.ok("", "Capability completed")
	case "NOOP":
		if len(args) > 0 {
			c.ok("TAG "+quote(args[0]), "Done")
		} else {
			c.ok("", "Done")
		}
	case "STARTTLS":
		if c.tls || c.s.TLS == nil {
			c.no("", "TLS is not available")
			return true
		}
		c.ok("", "Begin TLS negotiation")
		tc := tls.Server(c.nc, c.s.TLS)
		if err := tc.HandshakeContext(ctx); err != nil {
			return false
		}
		c.nc, c.tls = tc, true
		c.r, c.w = bufio.NewReader(tc), bufio.NewWriter(tc)
		// RFC 5804 §2.2: capabilities follow a successful STARTTLS
		c.capabilities()
		c.ok("", "TLS negotiation successful")
	case "AUTHENTICATE":
		return c.authenticate(ctx, args)
	case "UNAUTHENTICATE":
		if c.acct == nil {
			c.no("", "Not authenticated")
			return true
		}
		c.acct = nil
		c.ok("", "Unauthenticated")
	default:
		if c.acct == nil {
			c.no("", "Authenticate first")
			return true
		}
		c.scriptCommand(ctx, cmd, args)
	}
	return true
}

func (c *conn) authenticate(ctx context.Context, args []string) bool {
	if c.acct != nil {
		c.no("", "Already authenticated")
		return true
	}
	if !c.tls {
		c.no("ENCRYPT-NEEDED", "Use STARTTLS first")
		return true
	}
	if len(args) == 0 || !strings.EqualFold(args[0], "PLAIN") {
		c.no("", "Only PLAIN is supported")
		return true
	}
	resp := ""
	if len(args) > 1 {
		resp = args[1]
	} else {
		c.send(`""`)
		line, err := c.readCommand()
		if errors.Is(err, errTooLong) {
			c.bye("Command too long")
			return false
		}
		if err != nil || len(line) != 1 {
			c.no("", "Authentication failed")
			return err == nil
		}
		resp = line[0]
	}
	if resp == "*" {
		c.no("", "Authentication cancelled")
		return true
	}
	ip := c.remote()
	if wait := c.s.Throttle.Blocked(ip); wait > 0 {
		c.no("", "Authentication failed")
		return true
	}
	raw, err := base64.StdEncoding.DecodeString(resp)
	parts := strings.Split(string(raw), "\x00")
	if err != nil || len(parts) != 3 || (parts[0] != "" && !strings.EqualFold(parts[0], parts[1])) {
		c.s.Throttle.Fail(ip)
		c.no("", "Authentication failed")
		return true
	}
	a := c.s.Core.Dir.Authenticate(parts[1], parts[2])
	if a == nil {
		c.s.Throttle.Fail(ip)
		slog.Info("managesieve: authentication failed", "user", parts[1], "remote", ip)
		c.no("", "Authentication failed")
		return true
	}
	c.s.Throttle.Succeed(ip)
	if err := c.s.Core.Ensure(ctx, a); err != nil {
		slog.Error("managesieve: account", "account", a.Name, "err", err)
		c.no("TRYLATER", "Temporary failure")
		return true
	}
	c.acct = a
	c.ok("", "Authenticated")
	return true
}

// validName follows RFC 5804 §1.6, which requires room for 128 characters
// (512 bytes); "/" can't be in a script name because export-maildir writes
// scripts as files.
func validName(name string) bool {
	if name == "" || len(name) > 512 || !utf8.ValidString(name) {
		return false
	}
	for _, r := range name {
		if unicode.IsControl(r) || r == '\u2028' || r == '\u2029' || r == '/' {
			return false
		}
	}
	return true
}

func (c *conn) scriptCommand(ctx context.Context, cmd string, args []string) {
	st := c.s.Core.Store(c.acct)
	// need checks the argument count and that the first names arguments are
	// script names.
	need := func(n, names int) bool {
		if len(args) != n {
			c.no("", fmt.Sprintf("%s takes %d arguments", cmd, n))
			return false
		}
		for _, a := range args[:names] {
			if !validName(a) {
				c.no("", "Invalid script name")
				return false
			}
		}
		return true
	}
	fail := func(err error) {
		switch {
		case errors.Is(err, store.ErrNotFound):
			c.no("NONEXISTENT", "No such script")
		case errors.Is(err, store.ErrExists):
			c.no("ALREADYEXISTS", "A script with that name exists")
		case errors.Is(err, store.ErrActive):
			c.no("ACTIVE", "The script is active")
		default:
			slog.Error("managesieve: store", "account", c.acct.Name, "err", err)
			c.no("TRYLATER", "Temporary failure")
		}
	}
	switch cmd {
	case "LISTSCRIPTS":
		scripts, err := st.Scripts(ctx, c.acct.ID)
		if err != nil {
			fail(err)
			return
		}
		for _, sc := range scripts {
			if sc.Active {
				c.send("%s ACTIVE", quote(sc.Name))
			} else {
				c.send("%s", quote(sc.Name))
			}
		}
		c.ok("", "Listscripts completed")
	case "GETSCRIPT":
		if !need(1, 1) {
			return
		}
		sc, err := st.Script(ctx, c.acct.ID, args[0])
		if err != nil {
			fail(err)
			return
		}
		fmt.Fprintf(c.w, "{%d}\r\n%s\r\n", len(sc.Content), sc.Content)
		c.ok("", "Getscript completed")
	case "PUTSCRIPT", "CHECKSCRIPT":
		n := 2
		if cmd == "CHECKSCRIPT" {
			n = 1
		}
		if !need(n, n-1) {
			return
		}
		src := args[n-1]
		if int64(len(src)) > c.s.MaxSize {
			c.no("QUOTA/MAXSIZE", "Script too big")
			return
		}
		if _, err := c.s.Sieve.Compile([]byte(src)); err != nil {
			c.no("", err.Error())
			return
		}
		if cmd == "PUTSCRIPT" {
			if err := st.PutScript(ctx, c.acct.ID, args[0], []byte(src)); err != nil {
				fail(err)
				return
			}
		}
		c.ok("", "Script is valid")
	case "SETACTIVE":
		// "" deactivates every script
		if !need(1, 0) || (args[0] != "" && !need(1, 1)) {
			return
		}
		if err := st.SetActive(ctx, c.acct.ID, args[0]); err != nil {
			fail(err)
			return
		}
		c.ok("", "Setactive completed")
	case "DELETESCRIPT":
		if !need(1, 1) {
			return
		}
		if err := st.DeleteScript(ctx, c.acct.ID, args[0]); err != nil {
			fail(err)
			return
		}
		c.ok("", "Deletescript completed")
	case "RENAMESCRIPT":
		if !need(2, 2) {
			return
		}
		if err := st.RenameScript(ctx, c.acct.ID, args[0], args[1]); err != nil {
			fail(err)
			return
		}
		c.ok("", "Renamescript completed")
	case "HAVESPACE":
		if !need(2, 1) {
			return
		}
		size, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil {
			c.no("", "Bad size")
			return
		}
		if size > c.s.MaxSize {
			c.no("QUOTA/MAXSIZE", "Script too big")
			return
		}
		c.ok("", "Putscript would succeed")
	default:
		c.no("", "Unknown command")
	}
}
