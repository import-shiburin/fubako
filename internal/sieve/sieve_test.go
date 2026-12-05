package sieve

import (
	"context"
	"testing"
)

func TestEmptyRejectStillRejects(t *testing.T) {
	e, err := New("", false)
	if err != nil {
		t.Fatal(err)
	}
	s, err := e.Compile([]byte(`require "reject"; reject "";`))
	if err != nil {
		t.Fatal(err)
	}
	header := []byte("Subject: x\r\n\r\n")
	res := e.Run(context.Background(), s, Envelope{From: "a@example.net", To: "b@example.org"}, append(header, "body\r\n"...), header)
	if res.Reject == "" || len(res.Deliveries) != 0 {
		t.Fatalf("result %+v", res)
	}
}
