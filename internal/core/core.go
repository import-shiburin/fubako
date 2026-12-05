// Package core implements the account operations the protocol servers share:
// storing, copying and learning from messages, and the background work that
// keeps the object store, snapshots and expiry in step with the database.
package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/import-shiburin/fubako/internal/blob"
	"github.com/import-shiburin/fubako/internal/directory"
	"github.com/import-shiburin/fubako/internal/msg"
	"github.com/import-shiburin/fubako/internal/rspamd"
	"github.com/import-shiburin/fubako/internal/snapshot"
	"github.com/import-shiburin/fubako/internal/store"
)

// Expiry expunges a mailbox's messages some time after they were saved there.
type Expiry struct {
	Mailbox string
	After   time.Duration
}

type Core struct {
	Dir      *directory.Directory
	Shards   map[string]*store.Store
	Blobs    *blob.Store
	Learner  *rspamd.Learner // nil disables learning
	Defaults []store.DefaultMailbox
	Expiry   []Expiry
	MaxSize  int64
	Now      func() time.Time // nil: time.Now

	ensured sync.Map
}

func (c *Core) Store(a *directory.Account) *store.Store { return c.Shards[a.Shard] }

func (c *Core) clock() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

// Ensure prepares an account's mailboxes once per process.
func (c *Core) Ensure(ctx context.Context, a *directory.Account) error {
	if _, ok := c.ensured.Load(a.ID); ok {
		return nil
	}
	if err := c.Store(a).EnsureAccount(ctx, a.ID, c.Defaults); err != nil {
		return fmt.Errorf("account %s: %w", a.Name, err)
	}
	c.ensured.Store(a.ID, true)
	return nil
}

// Prepared is a message parsed once for every place it is saved.
type Prepared struct {
	Raw           []byte
	Header        []byte
	BodyStructure []byte
	Text          string
}

const searchTextLimit = 256 << 10

// Prepare parses a message whose line endings are already CRLF.
func Prepare(raw []byte) (*Prepared, error) {
	bs, err := msg.MarshalBodyStructure(msg.BodyStructure(raw))
	if err != nil {
		return nil, err
	}
	return &Prepared{Raw: raw, Header: msg.Header(raw), BodyStructure: bs, Text: msg.SearchText(raw, searchTextLimit)}, nil
}

func NewBlobID() string { return uuid.Must(uuid.NewV7()).String() }

// Placement is a mailbox a message is saved into, with its flags.
type Placement struct {
	Mailbox *store.Mailbox
	Flags   []string
}

// Saved is where a message was saved.
type Saved struct {
	UID, UIDValidity uint32
	BlobKey          string
}

// Save stores a message in every placement, all in one transaction. The
// objects are written before the commit, so a message the caller is told
// about is always durable.
func (c *Core) Save(ctx context.Context, a *directory.Account, places []Placement, p *Prepared, date time.Time) ([]Saved, error) {
	ps := make([]store.Placement, len(places))
	var ids []string
	for i, pl := range places {
		id := NewBlobID()
		if err := c.Blobs.Put(ctx, a.ID, id, p.Raw, store.ObjectMeta{Mailbox: pl.Mailbox.ID, MailboxName: pl.Mailbox.Name, InternalDate: date}); err != nil {
			c.Discard(a, ids, err)
			return nil, err
		}
		ids = append(ids, id)
		ps[i] = store.Placement{MailboxID: pl.Mailbox.ID, Message: store.NewMessage{
			BlobKey: id, Flags: pl.Flags, InternalDate: date, Size: int64(len(p.Raw)),
			Header: p.Header, BodyStructure: p.BodyStructure, Text: p.Text,
		}}
	}
	placed, err := c.Store(a).InsertEach(ctx, a.ID, ps)
	if err != nil {
		c.Discard(a, ids, err)
		return nil, err
	}
	out := make([]Saved, len(placed))
	for i, pl := range placed {
		out[i] = Saved{UID: pl.UID, UIDValidity: pl.UIDValidity, BlobKey: ids[i]}
	}
	return out, nil
}

// Discard deletes objects written for a save that failed with err, unless the
// commit may have happened: those are left for the sweep.
func (c *Core) Discard(a *directory.Account, ids []string, err error) {
	if errors.Is(err, store.ErrCommitUncertain) {
		slog.Warn("core: commit outcome unknown; keeping the objects for the sweep", "account", a.Name, "ids", ids)
		return
	}
	for _, id := range ids {
		if derr := c.Blobs.Delete(context.Background(), a.ID, id); derr != nil {
			slog.Error("core: orphaned object after failed insert; the sweep will reattach it", "account", a.Name, "id", id, "err", derr)
		}
	}
}

// CheckRecorded fails for an account whose objects are in the object store
// while the database never held its rows. That database was lost or swapped:
// serving it would overwrite the account's snapshot and reattach its objects
// without flags.
func (c *Core) CheckRecorded(ctx context.Context, a *directory.Account) error {
	fresh, err := c.Store(a).Fresh(ctx, a.ID)
	if err != nil || !fresh {
		return err
	}
	has, err := c.Blobs.HasObjects(ctx, a.ID)
	if err != nil {
		return err
	}
	if has {
		return fmt.Errorf("account %s has objects but no rows in the database; run fubako rebuild", a.Name)
	}
	return nil
}

// DeliveryMailbox returns the named mailbox, creating and subscribing it if it
// doesn't exist, like Dovecot's lda_mailbox_autocreate and
// lda_mailbox_autosubscribe: a client that lists only subscriptions still
// shows what lands there.
func (c *Core) DeliveryMailbox(ctx context.Context, a *directory.Account, name string) (*store.Mailbox, error) {
	st := c.Store(a)
	m, err := st.MailboxByName(ctx, a.ID, name)
	if errors.Is(err, store.ErrNotFound) {
		if err := st.CreateMailbox(ctx, a.ID, name, "", true); err != nil && !errors.Is(err, store.ErrExists) {
			return nil, err
		}
		m, err = st.MailboxByName(ctx, a.ID, name)
	}
	return m, err
}

// Copy copies messages with server-side object copies and returns the source
// and new UIDs in matching order.
func (c *Core) Copy(ctx context.Context, a *directory.Account, src *store.Mailbox, uids []uint32, dst *store.Mailbox) ([]uint32, []uint32, uint32, error) {
	if dst.Virtual != "" {
		return nil, nil, 0, store.ErrVirtual
	}
	st := c.Store(a)
	ms, err := st.Messages(ctx, a.ID, src, uids, store.FetchWhat{Header: true, BodyStructure: true})
	if err != nil || len(ms) == 0 {
		return nil, nil, 0, err
	}
	news := make([]store.NewMessage, len(ms))
	from := make([]uint32, len(ms))
	var made []string
	for i, m := range ms {
		id := NewBlobID()
		if err := c.Blobs.Copy(ctx, a.ID, m.BlobKey, id, store.ObjectMeta{Mailbox: dst.ID, MailboxName: dst.Name, InternalDate: m.InternalDate}); err != nil {
			c.Discard(a, made, err)
			return nil, nil, 0, err
		}
		made = append(made, id)
		from[i] = m.UID
		news[i] = store.NewMessage{
			BlobKey: id, Flags: m.Flags, InternalDate: m.InternalDate, Size: m.Size,
			Header: m.Header, BodyStructure: m.BodyStructure, CopyTextFrom: m.BlobKey,
		}
	}
	to, validity, err := st.Insert(ctx, a.ID, dst.ID, news)
	if err != nil {
		c.Discard(a, made, err)
		return nil, nil, 0, err
	}
	c.Learn(a, src, dst, made)
	return from, to, validity, nil
}

// Move moves messages, keeping their objects, and returns the source and new
// UIDs in matching order.
func (c *Core) Move(ctx context.Context, a *directory.Account, src *store.Mailbox, uids []uint32, dst *store.Mailbox) ([]uint32, []uint32, uint32, error) {
	st := c.Store(a)
	var keys []string
	if c.Learner != nil {
		ms, err := st.Messages(ctx, a.ID, src, uids, store.FetchWhat{})
		if err != nil {
			return nil, nil, 0, err
		}
		for _, m := range ms {
			keys = append(keys, m.BlobKey)
		}
	}
	from, to, validity, err := st.Move(ctx, a.ID, src.ID, uids, dst.ID)
	if err == nil {
		c.Learn(a, src, dst, keys)
	}
	return from, to, validity, err
}

// Learn teaches rspamd after messages arrive in dst, from src (nil for APPEND):
// spam when they enter Junk, ham when they leave it for anywhere but Trash.
func (c *Core) Learn(a *directory.Account, src, dst *store.Mailbox, keys []string) {
	if c.Learner == nil || len(keys) == 0 {
		return
	}
	fromJunk := src != nil && src.SpecialUse == `\Junk`
	var kind rspamd.Kind
	switch {
	case dst.SpecialUse == `\Junk` && !fromJunk:
		kind = rspamd.Spam
	case fromJunk && dst.SpecialUse != `\Junk` && dst.SpecialUse != `\Trash`:
		kind = rspamd.Ham
	default:
		return
	}
	for _, k := range keys {
		c.Learner.Learn(kind, func(ctx context.Context) ([]byte, error) { return c.Blobs.Read(ctx, a.ID, k) })
	}
}

// Run does the background work until ctx ends, and returns once it stopped.
func (c *Core) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, st := range c.Shards {
		tried := make(chan struct{})
		wg.Add(1)
		go func() {
			defer wg.Done()
			st.Lead(ctx, tried)
		}()
		// so that the first round of work below knows whether it's ours
		<-tried
	}
	tick := func(every time.Duration, fn func(context.Context)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			t := time.NewTicker(every)
			defer t.Stop()
			for {
				fn(ctx)
				select {
				case <-ctx.Done():
					return
				case <-t.C:
				}
			}
		}()
	}
	tick(2*time.Second, c.drainOutbox)
	tick(5*time.Second, c.writeSnapshots)
	tick(time.Hour, c.expire)
	tick(24*time.Hour, c.sweep)
	<-ctx.Done()
	wg.Wait()
}

func (c *Core) drainOutbox(ctx context.Context) {
	for name, st := range c.Shards {
		if !st.Leader() {
			continue
		}
		items, err := st.DueOutbox(ctx, 200)
		if err != nil {
			slog.Error("core: outbox", "shard", name, "err", err)
			continue
		}
		for _, it := range items {
			if ctx.Err() != nil {
				return
			}
			if err := c.applyOutbox(ctx, it); err != nil {
				delay := min(time.Duration(1<<min(it.Attempts, 12))*time.Second, time.Hour)
				slog.Warn("core: object update failed, retrying", "op", it.Op, "id", it.BlobKey, "attempt", it.Attempts+1, "in", delay, "err", err)
				if err := st.OutboxRetry(ctx, it.ID, delay); err != nil {
					slog.Error("core: outbox", "err", err)
				}
				continue
			}
			if err := st.OutboxDone(ctx, it.ID); err != nil {
				slog.Error("core: outbox", "err", err)
			}
		}
	}
}

func (c *Core) applyOutbox(ctx context.Context, it store.OutboxItem) error {
	if it.Delete() {
		return c.Blobs.Delete(ctx, it.Account, it.BlobKey)
	}
	return c.Blobs.SetMeta(ctx, it.Account, it.BlobKey, *it.Meta)
}

// Snapshots follow folder and script changes after settle, and flag changes
// at most every interval.
const (
	snapshotSettle   = 5 * time.Second
	snapshotInterval = 15 * time.Minute
)

func (c *Core) writeSnapshots(ctx context.Context) {
	for name, st := range c.Shards {
		if !st.Leader() {
			continue
		}
		due, err := st.SnapshotDue(ctx, snapshotSettle, snapshotInterval)
		if err != nil {
			slog.Error("core: snapshot", "shard", name, "err", err)
			continue
		}
		for _, acct := range due {
			if ctx.Err() != nil {
				return
			}
			if err := c.WriteSnapshot(ctx, st, acct); err != nil {
				slog.Error("core: snapshot", "account", acct, "err", err)
			}
		}
	}
}

func (c *Core) WriteSnapshot(ctx context.Context, st *store.Store, acct string) error {
	at := c.clock()
	w := snapshot.NewWriter(acct, at)
	err := st.Dump(ctx, acct,
		func(m *store.Mailbox) error {
			return w.Add(snapshot.Line{Type: "mailbox", ID: m.ID, Name: m.Name, UIDValidity: m.UIDValidity, UIDNext: m.UIDNext,
				SpecialUse: m.SpecialUse, Virtual: m.Virtual != ""})
		},
		func(name string) error {
			return w.Add(snapshot.Line{Type: "subscription", Name: name})
		},
		func(m store.DumpMessage) error {
			return w.Add(snapshot.Line{Type: "message", Mailbox: m.Mailbox, UID: m.UID, Key: m.BlobKey, Flags: m.Flags, InternalDate: m.InternalDate.Unix()})
		},
		func(s store.Script) error {
			return w.Add(snapshot.Line{Type: "script", Name: s.Name, Content: string(s.Content), Active: s.Active})
		})
	if err != nil {
		return err
	}
	data, err := w.Bytes()
	if err != nil {
		return err
	}
	if err := c.Blobs.PutSnapshot(ctx, acct, data); err != nil {
		return err
	}
	return st.MarkSnapshot(ctx, acct, at)
}

func (c *Core) expire(ctx context.Context) {
	if len(c.Expiry) == 0 {
		return
	}
	for _, a := range c.Dir.Accounts() {
		if ctx.Err() != nil {
			return
		}
		st := c.Store(a)
		if !st.Leader() {
			continue
		}
		for _, e := range c.Expiry {
			m, err := st.MailboxByName(ctx, a.ID, e.Mailbox)
			if errors.Is(err, store.ErrNotFound) {
				continue
			}
			if err == nil {
				_, err = st.ExpireBefore(ctx, a.ID, m.ID, c.clock().Add(-e.After))
			}
			if err != nil {
				slog.Error("core: expire", "account", a.Name, "mailbox", e.Mailbox, "err", err)
			}
		}
	}
	for name, st := range c.Shards {
		if !st.Leader() {
			continue
		}
		if err := st.PruneExpunged(ctx, 30*24*time.Hour); err != nil {
			slog.Error("core: prune tombstones", "shard", name, "err", err)
		}
	}
}

// An object no row refers to is younger than this while its save is in flight.
const orphanAge = time.Hour

// sweep reattaches objects that no row refers to: the database lost their
// rows (a restore, or a crash between the upload and the commit).
func (c *Core) sweep(ctx context.Context) {
	for _, a := range c.Dir.Accounts() {
		if ctx.Err() != nil {
			return
		}
		if !c.Store(a).Leader() {
			continue
		}
		if err := c.Reattach(ctx, a); err != nil {
			slog.Error("core: sweep", "account", a.Name, "err", err)
		}
	}
}

func (c *Core) Reattach(ctx context.Context, a *directory.Account) error {
	st := c.Store(a)
	refs, err := st.ReferencedBlobs(ctx, a.ID)
	if err != nil {
		return err
	}
	var orphans []string
	err = c.Blobs.List(ctx, a.ID, func(o blob.Object) error {
		if !refs[o.ID] && c.clock().Sub(o.Modified) > orphanAge {
			orphans = append(orphans, o.ID)
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, id := range orphans {
		meta, err := c.Blobs.Head(ctx, a.ID, id)
		if err != nil {
			return err
		}
		m, err := st.MailboxByID(ctx, a.ID, meta.Mailbox)
		if errors.Is(err, store.ErrNotFound) {
			m, err = c.DeliveryMailbox(ctx, a, meta.MailboxName)
		}
		if err != nil {
			return err
		}
		raw, err := c.Blobs.Read(ctx, a.ID, id)
		if err != nil {
			return err
		}
		p, err := Prepare(raw)
		if err != nil {
			return fmt.Errorf("object %s: %w", id, err)
		}
		uids, _, err := st.Insert(ctx, a.ID, m.ID, []store.NewMessage{{
			BlobKey: id, InternalDate: meta.InternalDate, Size: int64(len(raw)),
			Header: p.Header, BodyStructure: p.BodyStructure, Text: p.Text,
		}})
		if err != nil {
			return err
		}
		slog.Warn("core: reattached an object no row referred to", "account", a.Name, "id", id, "mailbox", m.Name, "uid", uids[0])
	}
	return nil
}
