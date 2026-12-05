// Package socketmap answers Postfix table lookups (socketmap_table(5)) from
// the account directory:
//
//	domain  domain -> OK when an account has an address there
//	mailbox address -> the owning account's login
//	sender  address -> the logins allowed to send as it
package socketmap

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/import-shiburin/fubako/internal/directory"
	"github.com/import-shiburin/fubako/internal/listener"
)

type Server struct {
	Dir *directory.Directory
}

func (s *Server) Serve(ln net.Listener) error { return listener.Serve(ln, s.handle) }

// maxRequest bounds a netstring from the MTA; Postfix keys are addresses.
const maxRequest = 100_000

func (s *Server) handle(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	for {
		c.SetDeadline(time.Now().Add(10 * time.Minute))
		req, err := readNetstring(r)
		if err != nil {
			return
		}
		if _, err := c.Write(netstring(s.lookup(req))); err != nil {
			return
		}
	}
}

func (s *Server) lookup(req string) string {
	name, key, ok := strings.Cut(req, " ")
	if !ok {
		return "PERM malformed request"
	}
	switch name {
	case "domain":
		if s.Dir.HasDomain(key) {
			return "OK " + strings.ToLower(key)
		}
	case "mailbox":
		if a := s.Dir.ByAddress(key); a != nil {
			return "OK " + a.Name
		}
	case "sender":
		if logins := s.Dir.Senders(key); len(logins) > 0 {
			return "OK " + strings.Join(logins, ",")
		}
	default:
		return "PERM unknown map " + name
	}
	return "NOTFOUND "
}

func readNetstring(r *bufio.Reader) (string, error) {
	lenStr, err := r.ReadString(':')
	if err != nil {
		return "", err
	}
	n, err := strconv.Atoi(strings.TrimSuffix(lenStr, ":"))
	if err != nil || n < 0 || n > maxRequest {
		return "", fmt.Errorf("socketmap: bad netstring length %q", lenStr)
	}
	buf := make([]byte, n+1)
	if _, err := io.ReadFull(r, buf); err != nil {
		return "", err
	}
	if buf[n] != ',' {
		return "", fmt.Errorf("socketmap: netstring without trailing comma")
	}
	return string(buf[:n]), nil
}

func netstring(s string) []byte { return []byte(strconv.Itoa(len(s)) + ":" + s + ",") }
