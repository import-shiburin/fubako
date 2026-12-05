package msg

import (
	"encoding/json"
	"time"
	"unicode/utf8"

	"github.com/emersion/go-imap/v2"
)

// part is the stored form of an imap.BodyStructure.
type part struct {
	// multipart
	Children []*part `json:"c,omitempty"`

	Type        text            `json:"t,omitempty"`
	Subtype     text            `json:"s"`
	Params      map[string]text `json:"p,omitempty"`
	ID          text            `json:"id,omitempty"`
	Description text            `json:"d,omitempty"`
	Encoding    text            `json:"e,omitempty"`
	Size        uint32          `json:"z,omitempty"`
	Lines       *int64          `json:"l,omitempty"`

	Envelope *envelope `json:"env,omitempty"`
	Message  *part     `json:"m,omitempty"`

	Disposition *disp  `json:"disp,omitempty"`
	Language    []text `json:"lang,omitempty"`
	Location    text   `json:"loc,omitempty"`
}

// envelope, address and disp mirror go-imap's types field by field.
type envelope struct {
	Date                               time.Time
	Subject                            text
	From, Sender, ReplyTo, To, Cc, Bcc []address
	InReplyTo                          []text
	MessageID                          text
}

type address struct{ Name, Mailbox, Host text }

type disp struct {
	Value  text
	Params map[string]text
}

// text is a stored string. JSON strings hold only UTF-8, so one that isn't
// (raw 8-bit header bytes in a legacy charset) is stored as {"b": base64}.
type text string

type rawText struct {
	B []byte `json:"b"`
}

func (t text) MarshalJSON() ([]byte, error) {
	if utf8.ValidString(string(t)) {
		return json.Marshal(string(t))
	}
	return json.Marshal(rawText{[]byte(t)})
}

func (t *text) UnmarshalJSON(b []byte) error {
	if len(b) > 0 && b[0] == '{' {
		var r rawText
		err := json.Unmarshal(b, &r)
		*t = text(r.B)
		return err
	}
	var s string
	err := json.Unmarshal(b, &s)
	*t = text(s)
	return err
}

func MarshalBodyStructure(bs imap.BodyStructure) ([]byte, error) {
	return json.Marshal(toPart(bs))
}

func UnmarshalBodyStructure(b []byte) (imap.BodyStructure, error) {
	var p part
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, err
	}
	return fromPart(&p), nil
}

func toPart(bs imap.BodyStructure) *part {
	switch bs := bs.(type) {
	case *imap.BodyStructureMultiPart:
		p := &part{Subtype: text(bs.Subtype)}
		for _, c := range bs.Children {
			p.Children = append(p.Children, toPart(c))
		}
		if ext := bs.Extended; ext != nil {
			p.Params, p.Disposition, p.Language, p.Location = toTexts(ext.Params), toDisposition(ext.Disposition), convert(ext.Language, toText), text(ext.Location)
		}
		return p
	case *imap.BodyStructureSinglePart:
		p := &part{
			Type: text(bs.Type), Subtype: text(bs.Subtype), Params: toTexts(bs.Params), ID: text(bs.ID),
			Description: text(bs.Description), Encoding: text(bs.Encoding), Size: bs.Size,
		}
		if bs.Text != nil {
			n := bs.Text.NumLines
			p.Lines = &n
		}
		if m := bs.MessageRFC822; m != nil {
			n := m.NumLines
			p.Lines = &n
			p.Envelope = toEnvelope(m.Envelope)
			p.Message = toPart(m.BodyStructure)
		}
		if ext := bs.Extended; ext != nil {
			p.Disposition, p.Language, p.Location = toDisposition(ext.Disposition), convert(ext.Language, toText), text(ext.Location)
		}
		return p
	}
	panic("msg: unknown body structure type")
}

func fromPart(p *part) imap.BodyStructure {
	if p.Type == "" {
		bs := &imap.BodyStructureMultiPart{
			Subtype: string(p.Subtype),
			Extended: &imap.BodyStructureMultiPartExt{
				Params: fromTexts(p.Params), Disposition: p.Disposition.imap(), Language: convert(p.Language, fromText), Location: string(p.Location),
			},
		}
		for _, c := range p.Children {
			bs.Children = append(bs.Children, fromPart(c))
		}
		return bs
	}
	bs := &imap.BodyStructureSinglePart{
		Type: string(p.Type), Subtype: string(p.Subtype), Params: fromTexts(p.Params), ID: string(p.ID),
		Description: string(p.Description), Encoding: string(p.Encoding), Size: p.Size,
		Extended: &imap.BodyStructureSinglePartExt{
			Disposition: p.Disposition.imap(), Language: convert(p.Language, fromText), Location: string(p.Location),
		},
	}
	switch {
	case p.Message != nil:
		bs.MessageRFC822 = &imap.BodyStructureMessageRFC822{
			Envelope: p.Envelope.imap(), BodyStructure: fromPart(p.Message), NumLines: deref(p.Lines),
		}
	case p.Lines != nil:
		bs.Text = &imap.BodyStructureText{NumLines: *p.Lines}
	}
	return bs
}

func toEnvelope(e *imap.Envelope) *envelope {
	if e == nil {
		return nil
	}
	return &envelope{
		Date: e.Date, Subject: text(e.Subject),
		From: convert(e.From, toAddress), Sender: convert(e.Sender, toAddress), ReplyTo: convert(e.ReplyTo, toAddress),
		To: convert(e.To, toAddress), Cc: convert(e.Cc, toAddress), Bcc: convert(e.Bcc, toAddress),
		InReplyTo: convert(e.InReplyTo, toText), MessageID: text(e.MessageID),
	}
}

func (e *envelope) imap() *imap.Envelope {
	if e == nil {
		return nil
	}
	return &imap.Envelope{
		Date: e.Date, Subject: string(e.Subject),
		From: convert(e.From, fromAddress), Sender: convert(e.Sender, fromAddress), ReplyTo: convert(e.ReplyTo, fromAddress),
		To: convert(e.To, fromAddress), Cc: convert(e.Cc, fromAddress), Bcc: convert(e.Bcc, fromAddress),
		InReplyTo: convert(e.InReplyTo, fromText), MessageID: string(e.MessageID),
	}
}

func toAddress(a imap.Address) address {
	return address{Name: text(a.Name), Mailbox: text(a.Mailbox), Host: text(a.Host)}
}

func fromAddress(a address) imap.Address {
	return imap.Address{Name: string(a.Name), Mailbox: string(a.Mailbox), Host: string(a.Host)}
}

func toDisposition(d *imap.BodyStructureDisposition) *disp {
	if d == nil {
		return nil
	}
	return &disp{Value: text(d.Value), Params: toTexts(d.Params)}
}

func (d *disp) imap() *imap.BodyStructureDisposition {
	if d == nil {
		return nil
	}
	return &imap.BodyStructureDisposition{Value: string(d.Value), Params: fromTexts(d.Params)}
}

func toText(s string) text   { return text(s) }
func fromText(t text) string { return string(t) }

// convert maps a slice, keeping nil apart from empty as encoding/json does.
func convert[A, B any](l []A, f func(A) B) []B {
	if l == nil {
		return nil
	}
	out := make([]B, len(l))
	for i, v := range l {
		out[i] = f(v)
	}
	return out
}

func toTexts(m map[string]string) map[string]text {
	if m == nil {
		return nil
	}
	out := make(map[string]text, len(m))
	for k, v := range m {
		out[k] = text(v)
	}
	return out
}

func fromTexts(m map[string]text) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = string(v)
	}
	return out
}

func deref(n *int64) int64 {
	if n == nil {
		return 0
	}
	return *n
}
