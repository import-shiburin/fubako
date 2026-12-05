// Package authd answers SASL authentication for the MTA over the Dovecot
// authentication protocol, the one Postfix speaks with smtpd_sasl_type =
// dovecot (doc.dovecot.org, developers/design/auth_protocol).
package authd

import (
	"bufio"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/import-shiburin/fubako/internal/directory"
	"github.com/import-shiburin/fubako/internal/listener"
)

type Server struct {
	Dir      *directory.Directory
	Throttle *directory.Throttle

	cuid atomic.Uint64
}

func (s *Server) Serve(ln net.Listener) error { return listener.Serve(ln, s.handle) }

type pending struct {
	mech, service, rip string
	user               string // LOGIN: username once given
}

func (s *Server) handle(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	w := bufio.NewWriter(c)
	cookie := make([]byte, 16)
	rand.Read(cookie)
	fmt.Fprintf(w, "VERSION\t1\t2\nMECH\tPLAIN\tplaintext\nMECH\tLOGIN\tplaintext\nSPID\t%d\nCUID\t%d\nCOOKIE\t%s\nDONE\n",
		os.Getpid(), s.cuid.Add(1), hex.EncodeToString(cookie))
	w.Flush()
	reqs := map[string]*pending{}
	for {
		c.SetReadDeadline(time.Now().Add(30 * time.Minute))
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		f := strings.Split(strings.TrimRight(line, "\r\n"), "\t")
		switch f[0] {
		case "VERSION":
			if len(f) < 2 || f[1] != "1" {
				return
			}
		case "CPID":
		case "AUTH":
			if len(f) < 3 {
				return
			}
			p := &pending{mech: strings.ToUpper(f[2])}
			var resp *string
			for _, kv := range f[3:] {
				k, v, _ := strings.Cut(kv, "=")
				switch k {
				case "service":
					p.service = v
				case "rip":
					p.rip = v
				case "resp":
					resp = &v
				}
			}
			reqs[f[1]] = p
			s.step(w, reqs, f[1], resp)
		case "CONT":
			if len(f) < 2 {
				return
			}
			resp := ""
			if len(f) > 2 {
				resp = f[2]
			}
			s.step(w, reqs, f[1], &resp)
		default:
			return
		}
		w.Flush()
	}
}

// step advances one authentication request with the client's latest response.
func (s *Server) step(w *bufio.Writer, reqs map[string]*pending, id string, resp *string) {
	p := reqs[id]
	if p == nil {
		fmt.Fprintf(w, "FAIL\t%s\treason=unknown request\n", id)
		return
	}
	fail := func() {
		delete(reqs, id)
		fmt.Fprintf(w, "FAIL\t%s\n", id)
	}
	var data []byte
	if resp != nil {
		var err error
		if data, err = base64.StdEncoding.DecodeString(*resp); err != nil {
			fail()
			return
		}
	}
	switch p.mech {
	case "PLAIN":
		if resp == nil {
			fmt.Fprintf(w, "CONT\t%s\t\n", id)
			return
		}
		parts := strings.Split(string(data), "\x00")
		if len(parts) != 3 || (parts[0] != "" && !strings.EqualFold(parts[0], parts[1])) {
			fail()
			return
		}
		s.finish(w, reqs, id, parts[1], parts[2])
	case "LOGIN":
		switch {
		case resp == nil || (p.user == "" && len(data) == 0):
			fmt.Fprintf(w, "CONT\t%s\t%s\n", id, base64.StdEncoding.EncodeToString([]byte("Username:")))
		case p.user == "":
			p.user = string(data)
			fmt.Fprintf(w, "CONT\t%s\t%s\n", id, base64.StdEncoding.EncodeToString([]byte("Password:")))
		default:
			s.finish(w, reqs, id, p.user, string(data))
		}
	default:
		fail()
	}
}

func (s *Server) finish(w *bufio.Writer, reqs map[string]*pending, id, user, password string) {
	p := reqs[id]
	delete(reqs, id)
	if s.Throttle.Blocked(p.rip) > 0 {
		fmt.Fprintf(w, "FAIL\t%s\tuser=%s\ttemp\n", id, clean(user))
		return
	}
	a := s.Dir.Authenticate(user, password)
	if a == nil {
		s.Throttle.Fail(p.rip)
		slog.Info("auth: authentication failed", "service", p.service, "user", user, "remote", p.rip)
		fmt.Fprintf(w, "FAIL\t%s\tuser=%s\n", id, clean(user))
		return
	}
	s.Throttle.Succeed(p.rip)
	fmt.Fprintf(w, "OK\t%s\tuser=%s\n", id, a.Name)
}

// clean keeps a client-supplied value from breaking the line protocol.
func clean(s string) string { return strings.NewReplacer("\t", " ", "\n", " ", "\r", " ").Replace(s) }
