// Package snapshot reads and writes an account's recovery snapshot: one
// gzipped JSON object per line holding its folders, subscriptions, message
// placement and flags, and sieve scripts.
package snapshot

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"time"
)

const Version = 1

type Line struct {
	Type string `json:"type"` // header, mailbox, subscription, message, script

	// header
	Version int       `json:"version,omitempty"`
	Account string    `json:"account,omitempty"`
	TakenAt time.Time `json:"taken_at,omitzero"`

	// mailbox
	ID          string `json:"id,omitempty"`
	Name        string `json:"name,omitempty"`
	UIDValidity uint32 `json:"uid_validity,omitempty"`
	UIDNext     uint32 `json:"uid_next,omitempty"`
	SpecialUse  string `json:"special_use,omitempty"`
	Virtual     bool   `json:"virtual,omitempty"`

	// message
	Mailbox      string   `json:"mailbox,omitempty"`
	UID          uint32   `json:"uid,omitempty"`
	Key          string   `json:"key,omitempty"`
	Flags        []string `json:"flags,omitempty"`
	InternalDate int64    `json:"internal_date,omitempty"`

	// script
	Content string `json:"content,omitempty"`
	Active  bool   `json:"active,omitempty"`
}

type Writer struct {
	buf bytes.Buffer
	gz  *gzip.Writer
	enc *json.Encoder
}

func NewWriter(account string, takenAt time.Time) *Writer {
	w := &Writer{}
	w.gz = gzip.NewWriter(&w.buf)
	w.enc = json.NewEncoder(w.gz)
	w.Add(Line{Type: "header", Version: Version, Account: account, TakenAt: takenAt.UTC()})
	return w
}

func (w *Writer) Add(l Line) error { return w.enc.Encode(l) }

func (w *Writer) Bytes() ([]byte, error) {
	if err := w.gz.Close(); err != nil {
		return nil, err
	}
	return w.buf.Bytes(), nil
}

type Snapshot struct {
	Account       string
	TakenAt       time.Time
	Mailboxes     []Line
	Subscriptions []string
	Messages      []Line
	Scripts       []Line
}

func Read(data []byte) (*Snapshot, error) {
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("snapshot: %w", err)
	}
	dec := json.NewDecoder(bufio.NewReader(gz))
	var s Snapshot
	for n := 0; ; n++ {
		var l Line
		if err := dec.Decode(&l); err == io.EOF {
			break
		} else if err != nil {
			return nil, fmt.Errorf("snapshot line %d: %w", n+1, err)
		}
		switch l.Type {
		case "header":
			if l.Version != Version {
				return nil, fmt.Errorf("snapshot: unknown version %d", l.Version)
			}
			s.Account, s.TakenAt = l.Account, l.TakenAt
		case "mailbox":
			s.Mailboxes = append(s.Mailboxes, l)
		case "subscription":
			s.Subscriptions = append(s.Subscriptions, l.Name)
		case "message":
			s.Messages = append(s.Messages, l)
		case "script":
			s.Scripts = append(s.Scripts, l)
		default:
			return nil, fmt.Errorf("snapshot line %d: unknown type %q", n+1, l.Type)
		}
	}
	if s.Account == "" {
		return nil, fmt.Errorf("snapshot: no header")
	}
	return &s, nil
}
