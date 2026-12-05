// Package rspamd teaches rspamd from what users move into and out of Junk.
package rspamd

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"
)

type Kind string

const (
	Spam Kind = "spam"
	Ham  Kind = "ham"
)

// Learner posts messages to the rspamd controller in the background.
type Learner struct {
	controller string
	password   string
	client     *http.Client
	queue      chan job
}

type job struct {
	kind Kind
	load func(context.Context) ([]byte, error)
}

func New(controller, password string) *Learner {
	l := &Learner{
		controller: controller,
		password:   password,
		client:     &http.Client{Timeout: time.Minute},
		queue:      make(chan job, 256),
	}
	go l.run()
	return l
}

// Learn queues a message; load reads it when the job runs. Learning is best
// effort, so a full queue drops the job.
func (l *Learner) Learn(kind Kind, load func(context.Context) ([]byte, error)) {
	select {
	case l.queue <- job{kind: kind, load: load}:
	default:
		slog.Warn("rspamd: learn queue full, dropping", "kind", kind)
	}
}

func (l *Learner) run() {
	for j := range l.queue {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		if err := l.post(ctx, j); err != nil {
			slog.Warn("rspamd: learn failed", "kind", j.kind, "err", err)
		}
		cancel()
	}
}

func (l *Learner) post(ctx context.Context, j job) error {
	data, err := j.load(ctx)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, l.controller+"/learn"+string(j.kind), bytes.NewReader(data))
	if err != nil {
		return err
	}
	if l.password != "" {
		req.Header.Set("Password", l.password)
	}
	resp, err := l.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	// 208: rspamd already learned this message
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAlreadyReported {
		return fmt.Errorf("controller answered %s: %s", resp.Status, bytes.TrimSpace(body))
	}
	return nil
}
