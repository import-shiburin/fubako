package managesieve

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"testing"

	"github.com/import-shiburin/fubako/internal/directory"
)

func TestCommandsAreBounded(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go (&Server{Throttle: directory.NewThrottle(), MaxSize: 1 << 20}).Serve(ln)

	for name, send := range map[string]string{
		"line without LF":     strings.Repeat("A", 100<<10),
		"literal before auth": "PUTSCRIPT \"x\" {1048576+}\r\n",
	} {
		c, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		r := bufio.NewReader(c)
		for {
			l, err := r.ReadString('\n')
			if err != nil {
				t.Fatalf("%s: greeting: %v", name, err)
			}
			if strings.HasPrefix(l, "OK") {
				break
			}
		}
		fmt.Fprint(c, send)
		l, _ := r.ReadString('\n')
		if !strings.HasPrefix(l, "BYE") {
			t.Errorf("%s: got %q, want BYE", name, l)
		}
		if _, err := r.ReadString('\n'); err == nil {
			t.Errorf("%s: connection stays open", name)
		}
		c.Close()
	}
}

func TestScriptNames(t *testing.T) {
	for name, ok := range map[string]bool{
		strings.Repeat("字", 128): true, // 384 bytes
		strings.Repeat("a", 512): true,
		strings.Repeat("a", 513): false,
		"line\u2028separator":    false,
		"bad\xffutf8":            false,
		"tab\tname":              false,
		"a/b":                    false,
	} {
		if validName(name) != ok {
			t.Errorf("validName(%.20q) = %v", name, !ok)
		}
	}
}
