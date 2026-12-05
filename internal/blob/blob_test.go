package blob

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/import-shiburin/fubako/internal/store"
	"github.com/import-shiburin/fubako/internal/testenv"
)

func TestMain(m *testing.M) { testenv.Main(m) }

func open(t *testing.T, cacheSize int64) *Store {
	t.Helper()
	testenv.S3Env(t)
	endpoint, bucket := testenv.S3(t)
	s, err := Open(context.Background(), Options{
		Bucket: bucket, Prefix: "fubako", Region: testenv.S3Region, Endpoint: endpoint, PathStyle: true,
		CacheDir: t.TempDir(), CacheSize: cacheSize,
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestRoundTrip(t *testing.T) {
	ctx := context.Background()
	s := open(t, 1<<20)
	meta := store.ObjectMeta{Mailbox: "m1", MailboxName: "受信トレイ/2026 ✓", InternalDate: time.Unix(1700000000, 0)}
	if err := s.Put(ctx, "acct", "id1", []byte("Subject: hi\r\n\r\nbody\r\n"), meta); err != nil {
		t.Fatal(err)
	}
	got, err := s.Head(ctx, "acct", "id1")
	if err != nil || got != meta {
		t.Fatalf("head %+v %v, want %+v", got, err, meta)
	}

	moved := store.ObjectMeta{Mailbox: "m2", MailboxName: "Archive", InternalDate: meta.InternalDate}
	if err := s.SetMeta(ctx, "acct", "id1", moved); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Head(ctx, "acct", "id1"); got != moved {
		t.Fatalf("after SetMeta %+v", got)
	}
	if err := s.Copy(ctx, "acct", "id1", "id2", meta); err != nil {
		t.Fatal(err)
	}

	// a cold cache reads through S3
	s.cache.remove("id2")
	b, err := s.Read(ctx, "acct", "id2")
	if err != nil || string(b) != "Subject: hi\r\n\r\nbody\r\n" {
		t.Fatalf("read %q %v", b, err)
	}

	var ids []string
	if err := s.List(ctx, "acct", func(o Object) error { ids = append(ids, o.ID); return nil }); err != nil {
		t.Fatal(err)
	}
	if len(ids) != 2 {
		t.Fatalf("list %v", ids)
	}
	accts, err := s.Accounts(ctx)
	if err != nil || len(accts) != 1 || accts[0] != "acct" {
		t.Fatalf("accounts %v %v", accts, err)
	}

	if err := s.Delete(ctx, "acct", "id2"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Open(ctx, "acct", "id2"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("open deleted: %v", err)
	}
	if _, err := s.Snapshot(ctx, "acct"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing snapshot: %v", err)
	}
}

func TestCacheEviction(t *testing.T) {
	ctx := context.Background()
	s := open(t, 100)
	for _, id := range []string{"a", "b", "c"} {
		if err := s.Put(ctx, "acct", id, make([]byte, 60), store.ObjectMeta{InternalDate: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	if s.cache.size > 100 {
		t.Fatalf("cache holds %d bytes over its 100 byte limit", s.cache.size)
	}
	f, err := s.Open(ctx, "acct", "a")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if b, _ := io.ReadAll(f); len(b) != 60 {
		t.Fatalf("evicted object read back %d bytes", len(b))
	}
}
