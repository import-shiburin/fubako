package listener

import (
	"bufio"
	"net"
	"testing"
)

func TestPanicClosesOnlyItsConnection(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go Serve(ln, func(c net.Conn) {
		line, _ := bufio.NewReader(c).ReadString('\n')
		if line == "panic\n" {
			panic("handler bug")
		}
		c.Write([]byte("ok\n"))
	})
	for _, send := range []string{"panic\n", "hello\n"} {
		c, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		c.Write([]byte(send))
		got, _ := bufio.NewReader(c).ReadString('\n')
		c.Close()
		if want := map[string]string{"panic\n": "", "hello\n": "ok\n"}[send]; got != want {
			t.Fatalf("sent %q, got %q", send, got)
		}
	}
}
