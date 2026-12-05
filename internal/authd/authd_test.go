package authd

import (
	"bufio"
	"encoding/base64"
	"fmt"
	"net"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/import-shiburin/fubako/internal/config"
	"github.com/import-shiburin/fubako/internal/directory"
)

func TestLoginMechanism(t *testing.T) {
	cfg := &config.Config{Accounts: []config.Account{{
		ID: uuid.NewString(), Name: "me@example.org", Password: directory.HashPassword("pw"), Shard: "main",
	}}}
	dir, err := directory.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go (&Server{Dir: dir, Throttle: directory.NewThrottle()}).Serve(ln)

	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	r := bufio.NewReader(c)
	fmt.Fprintf(c, "VERSION\t1\t1\nCPID\t1\n")
	var mechs []string
	for {
		l, err := r.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasPrefix(l, "MECH\t") {
			mechs = append(mechs, strings.Split(l, "\t")[1])
		}
		if l == "DONE\n" {
			break
		}
	}
	if strings.Join(mechs, ",") != "PLAIN,LOGIN" {
		t.Fatalf("mechanisms %v", mechs)
	}
	b64 := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	step := func(send, want string) {
		t.Helper()
		fmt.Fprint(c, send)
		l, err := r.ReadString('\n')
		if err != nil || !strings.HasPrefix(l, want) {
			t.Fatalf("sent %q: got %q %v, want %q", send, l, err, want)
		}
	}
	step("AUTH\t7\tLOGIN\tservice=smtp\trip=192.0.2.9\n", "CONT\t7\t"+b64("Username:"))
	step("CONT\t7\t"+b64("me@example.org")+"\n", "CONT\t7\t"+b64("Password:"))
	step("CONT\t7\t"+b64("pw")+"\n", "OK\t7\tuser=me@example.org")
	// PLAIN without an initial response asks for one
	step("AUTH\t8\tPLAIN\tservice=smtp\trip=192.0.2.9\n", "CONT\t8\t")
	step("CONT\t8\t"+b64("\x00me@example.org\x00nope")+"\n", "FAIL\t8")
}
