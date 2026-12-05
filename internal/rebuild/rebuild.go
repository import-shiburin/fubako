// Package rebuild recreates an account's database rows from the object
// store: placement from each object's metadata, and flags, folder names,
// subscriptions and sieve scripts from the account's snapshot when there is one.
package rebuild

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/import-shiburin/fubako/internal/blob"
	"github.com/import-shiburin/fubako/internal/core"
	"github.com/import-shiburin/fubako/internal/directory"
	"github.com/import-shiburin/fubako/internal/snapshot"
	"github.com/import-shiburin/fubako/internal/store"
)

const workers = 16

type box struct {
	id, name, specialUse string
	uidValidity          uint32
	objects              []int
}

// Account rebuilds a, which must not have messages: rebuild restores a lost
// database, it doesn't merge. UIDVALIDITY moves forward on every mailbox, so
// clients resynchronize once instead of trusting UIDs that may have changed.
func Account(ctx context.Context, c *core.Core, a *directory.Account, useSnapshot bool) error {
	st := c.Store(a)
	boxes, err := st.Mailboxes(ctx, a.ID)
	if err != nil {
		return err
	}
	for _, m := range boxes {
		if m.Virtual == "" && m.UIDNext != 1 {
			return fmt.Errorf("account %s already has messages in %s; rebuild only fills an empty account", a.Name, m.Name)
		}
	}

	var snap *snapshot.Snapshot
	if useSnapshot {
		data, err := c.Blobs.Snapshot(ctx, a.ID)
		switch {
		case errors.Is(err, blob.ErrNotFound):
			slog.Warn("rebuild: no snapshot; flags, scripts and folder names come from objects alone", "account", a.Name)
		case err != nil:
			return err
		default:
			if snap, err = snapshot.Read(data); err != nil {
				return err
			}
		}
	}

	var ids []string
	if err := c.Blobs.List(ctx, a.ID, func(o blob.Object) error { ids = append(ids, o.ID); return nil }); err != nil {
		return err
	}
	// UUIDv7 keys sort by creation time
	sort.Strings(ids)
	metas := make([]store.ObjectMeta, len(ids))
	if err := parallel(len(ids), func(i int) (err error) {
		metas[i], err = c.Blobs.Head(ctx, a.ID, ids[i])
		return err
	}); err != nil {
		return err
	}
	// UIDs follow arrival: the internal date, then creation order. Imports
	// upload in parallel, so creation order alone is arbitrary.
	order := make([]int, len(ids))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(x, y int) bool { return metas[order[x]].InternalDate.Before(metas[order[y]].InternalDate) })

	byID := map[string]*box{}
	if snap != nil {
		for _, l := range snap.Mailboxes {
			if !l.Virtual {
				byID[l.ID] = &box{id: l.ID, name: l.Name, specialUse: l.SpecialUse, uidValidity: l.UIDValidity}
			}
		}
	}
	for _, i := range order {
		m := metas[i]
		b := byID[m.Mailbox]
		if b == nil {
			b = &box{id: m.Mailbox}
			byID[m.Mailbox] = b
		}
		if b.uidValidity == 0 {
			// not in the snapshot: the newest object knows the latest name
			b.name = m.MailboxName
		}
		b.objects = append(b.objects, i)
	}
	targets := make([]*box, 0, len(byID))
	names := map[string]bool{}
	for _, b := range byID {
		targets = append(targets, b)
	}
	sort.Slice(targets, func(i, j int) bool { return targets[i].name < targets[j].name })
	for _, b := range targets {
		if names[b.name] {
			b.name = fmt.Sprintf("%s (recovered %s)", b.name, b.id[:8])
		}
		names[b.name] = true
	}

	flags := map[string][]string{}
	if snap != nil {
		for _, l := range snap.Messages {
			flags[l.Key] = l.Flags
		}
	}

	// the snapshot's subscriptions replace the default folders' ones
	var subs []string
	if snap != nil {
		subs = snap.Subscriptions
	} else if subs, err = st.Subscriptions(ctx, a.ID); err != nil {
		return err
	}

	now := uint32(time.Now().Unix())
	total := 0
	for _, b := range targets {
		m, err := st.ImportMailbox(ctx, a.ID, store.Mailbox{
			ID: b.id, Name: b.name, UIDValidity: max(now, b.uidValidity+1), SpecialUse: b.specialUse,
		})
		if err != nil {
			return err
		}
		// not in the snapshot: subscribed, so that clients listing only
		// subscriptions show the recovered mail
		if b.uidValidity == 0 {
			subs = append(subs, b.name)
		}
		for start := 0; start < len(b.objects); start += 200 {
			chunk := b.objects[start:min(start+200, len(b.objects))]
			news := make([]store.NewMessage, len(chunk))
			if err := parallel(len(chunk), func(k int) error {
				i := chunk[k]
				raw, err := c.Blobs.Read(ctx, a.ID, ids[i])
				if err != nil {
					return err
				}
				p, err := core.Prepare(raw)
				if err != nil {
					return fmt.Errorf("object %s: %w", ids[i], err)
				}
				news[k] = store.NewMessage{
					UID: uint32(start + k + 1), BlobKey: ids[i], Flags: flags[ids[i]], InternalDate: metas[i].InternalDate,
					Size: int64(len(raw)), Header: p.Header, BodyStructure: p.BodyStructure, Text: p.Text,
				}
				return nil
			}); err != nil {
				return err
			}
			if _, _, err := st.Insert(ctx, a.ID, m.ID, news); err != nil {
				return err
			}
		}
		total += len(b.objects)
		slog.Info("rebuild: mailbox", "account", a.Name, "mailbox", b.name, "messages", len(b.objects), "uidvalidity", m.UIDValidity)
	}
	if err := st.ReplaceSubscriptions(ctx, a.ID, subs); err != nil {
		return err
	}

	if snap != nil {
		for _, s := range snap.Scripts {
			if err := st.PutScript(ctx, a.ID, s.Name, []byte(s.Content)); err != nil {
				return err
			}
			if s.Active {
				if err := st.SetActive(ctx, a.ID, s.Name); err != nil {
					return err
				}
			}
		}
	}
	// without one, an account with no messages would look lost to CheckRecorded
	if err := c.WriteSnapshot(ctx, st, a.ID); err != nil {
		return err
	}
	slog.Info("rebuild: done", "account", a.Name, "mailboxes", len(targets), "messages", total, "snapshot", snap != nil)
	return nil
}

func parallel(n int, fn func(int) error) error {
	errs := make([]error, n)
	work := make(chan int)
	var wg sync.WaitGroup
	for w := 0; w < min(workers, n); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range work {
				errs[i] = fn(i)
			}
		}()
	}
	for i := 0; i < n; i++ {
		work <- i
	}
	close(work)
	wg.Wait()
	return errors.Join(errs...)
}
