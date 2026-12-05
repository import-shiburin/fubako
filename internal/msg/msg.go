// Package msg normalizes incoming messages and derives what IMAP serves
// without reading the message body again: header, envelope, body structure and
// search text.
package msg

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"mime"
	"strings"

	"github.com/emersion/go-imap/v2"
	gomessage "github.com/emersion/go-message"
	"github.com/emersion/go-message/charset"
	"github.com/emersion/go-message/mail"
	"github.com/emersion/go-message/textproto"
	"golang.org/x/net/html"
)

var ErrTooBig = fmt.Errorf("message exceeds the size limit")

// ReadNormalized reads a message and converts its line endings to CRLF, the
// form IMAP serves and RFC822.SIZE counts.
func ReadNormalized(r io.Reader, limit int64) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > limit {
		return nil, ErrTooBig
	}
	out := Normalize(raw)
	if int64(len(out)) > limit {
		return nil, ErrTooBig
	}
	return out, nil
}

// Normalize gives every bare LF its CR. A lone CR stays, as in Dovecot's
// istream-crlf, so sizes and bodies match what Dovecot served.
func Normalize(raw []byte) []byte {
	lf := bytes.Count(raw, []byte("\n"))
	crlf := bytes.Count(raw, []byte("\r\n"))
	if lf == crlf {
		return raw
	}
	out := make([]byte, 0, len(raw)+lf-crlf)
	for i, c := range raw {
		if c == '\n' && (i == 0 || raw[i-1] != '\r') {
			out = append(out, '\r')
		}
		out = append(out, c)
	}
	return out
}

// Header returns the header block including its terminating empty line.
func Header(raw []byte) []byte {
	if bytes.HasPrefix(raw, []byte("\r\n")) {
		return raw[:2]
	}
	if i := bytes.Index(raw, []byte("\r\n\r\n")); i >= 0 {
		return raw[:i+4]
	}
	return raw
}

// ParseHeader parses a header block. Lines that are neither a field nor a
// continuation are skipped: Dovecot reads past them, go-message stops.
func ParseHeader(header []byte) textproto.Header {
	clean := make([]byte, 0, len(header))
	field := false
	for _, line := range bytes.SplitAfter(header, []byte("\n")) {
		switch {
		case len(line) > 0 && (line[0] == ' ' || line[0] == '\t'):
			if !field {
				continue
			}
		case bytes.IndexByte(line, ':') > 0:
			field = true
		case len(bytes.TrimRight(line, "\r\n")) > 0:
			continue
		}
		clean = append(clean, line...)
	}
	h, _ := textproto.ReadHeader(bufio.NewReader(bytes.NewReader(clean)))
	return h
}

// Envelope builds the IMAP ENVELOPE. Subjects and display names stay in their
// raw header form, encoded words included, as RFC 9051 §7.5.2 requires.
func Envelope(h textproto.Header) *imap.Envelope {
	mh := mail.Header{Header: gomessage.Header{Header: h}}
	date, _ := mh.Date()
	if _, err := date.MarshalJSON(); err != nil {
		// zone offsets of 24h or more parse but can't be stored
		date = date.UTC()
	}
	env := &imap.Envelope{
		Date:      date,
		Subject:   forHumans(rawValue(h, "Subject")),
		From:      addressList(h, "From"),
		Sender:    addressList(h, "Sender"),
		ReplyTo:   addressList(h, "Reply-To"),
		To:        addressList(h, "To"),
		Cc:        addressList(h, "Cc"),
		Bcc:       addressList(h, "Bcc"),
		MessageID: unbracket(rawValue(h, "Message-Id")),
	}
	// go-imap writes "<" + id + ">", so a raw "<a> <b>" survives as one entry
	if irt := unbracket(rawValue(h, "In-Reply-To")); irt != "" {
		env.InReplyTo = []string{irt}
	}
	// RFC 9051 §7.5.2: missing Sender and Reply-To default to From.
	if len(env.Sender) == 0 {
		env.Sender = env.From
	}
	if len(env.ReplyTo) == 0 {
		env.ReplyTo = env.From
	}
	return env
}

// forHumans collapses whitespace runs to one space and trims the ends, as
// Dovecot writes ENVELOPE subjects and names (imap_append_string_for_humans).
func forHumans(s string) string {
	return strings.Join(strings.FieldsFunc(s, func(r rune) bool {
		return r == ' ' || r == '\t' || r == '\r' || r == '\n'
	}), " ")
}

func unbracket(v string) string {
	v = strings.TrimSpace(v)
	if len(v) >= 2 && v[0] == '<' && v[len(v)-1] == '>' {
		return v[1 : len(v)-1]
	}
	return v
}

// rawValue returns the first field named key, unfolded but not decoded.
func rawValue(h textproto.Header, key string) string {
	f := h.FieldsByKey(key)
	if !f.Next() {
		return ""
	}
	return unfold(f)
}

// unfold drops a field's line breaks and keeps the whitespace after them
// (RFC 5322 §2.2.3), as Dovecot does.
func unfold(f textproto.HeaderFields) string {
	raw, err := f.Raw()
	if err != nil {
		return ""
	}
	_, v, _ := bytes.Cut(raw, []byte(":"))
	var b strings.Builder
	for _, c := range v {
		if c != '\r' && c != '\n' {
			b.WriteByte(c)
		}
	}
	return strings.TrimSpace(b.String())
}

// addressList follows RFC 9051 §7.5.2: a group appears as a start marker
// holding its name and an empty end marker. Like Dovecot, it joins repeated
// fields and fills a missing local part or domain with MISSING_MAILBOX or
// MISSING_DOMAIN.
func addressList(h textproto.Header, key string) []imap.Address {
	var out []imap.Address
	for f := h.FieldsByKey(key); f.Next(); {
		for _, it := range splitAddresses(unfold(f)) {
			switch {
			case it.groupStart:
				out = append(out, imap.Address{Mailbox: it.text})
				continue
			case it.groupEnd:
				out = append(out, imap.Address{})
				continue
			}
			name, addr := splitAddress(it.text)
			mailbox, host := unquote(addr), ""
			if at := strings.LastIndexByte(addr, '@'); at >= 0 {
				mailbox, host = unquote(addr[:at]), addr[at+1:]
			}
			if mailbox == "" {
				mailbox = "MISSING_MAILBOX"
			}
			if host == "" {
				host = "MISSING_DOMAIN"
			}
			out = append(out, imap.Address{Name: forHumans(name), Mailbox: mailbox, Host: host})
		}
	}
	return out
}

type addressItem struct {
	text                 string
	groupStart, groupEnd bool
}

// splitAddresses splits an address list at top-level commas, outside quotes,
// angle brackets and comments, and marks where groups start and end.
func splitAddresses(v string) []addressItem {
	var items []addressItem
	var cur strings.Builder
	flush := func() {
		if t := strings.TrimSpace(cur.String()); t != "" {
			items = append(items, addressItem{text: t})
		}
		cur.Reset()
	}
	depth, angle, quoted := 0, false, false
	for i := 0; i < len(v); i++ {
		c := v[i]
		switch {
		case quoted:
			if c == '\\' && i+1 < len(v) {
				cur.WriteByte(c)
				i++
				c = v[i]
			} else if c == '"' {
				quoted = false
			}
		case c == '"':
			quoted = true
		case c == '(':
			depth++
		case c == ')' && depth > 0:
			depth--
		case c == '<' && depth == 0:
			angle = true
		case c == '>' && depth == 0:
			angle = false
		case c == ',' && depth == 0 && !angle:
			flush()
			continue
		case c == ':' && depth == 0 && !angle:
			items = append(items, addressItem{text: strings.Trim(strings.TrimSpace(cur.String()), `"`), groupStart: true})
			cur.Reset()
			continue
		case c == ';' && depth == 0 && !angle:
			flush()
			items = append(items, addressItem{groupEnd: true})
			continue
		}
		cur.WriteByte(c)
	}
	flush()
	return items
}

// unquote gives a quoted-string's content (RFC 5322 §3.2.4).
func unquote(s string) string {
	if len(s) < 2 || s[0] != '"' || s[len(s)-1] != '"' {
		return s
	}
	var b strings.Builder
	for i := 1; i < len(s)-1; i++ {
		if s[i] == '\\' && i+1 < len(s)-1 {
			i++
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func splitAddress(s string) (name, addr string) {
	s = strings.TrimSpace(s)
	if lt := strings.LastIndexByte(s, '<'); lt >= 0 {
		if gt := strings.IndexByte(s[lt:], '>'); gt > 0 {
			name = unquote(strings.TrimSpace(s[:lt]))
			addr = strings.TrimSpace(s[lt+1 : lt+gt])
			return name, addr
		}
	}
	// addr-spec, possibly followed by a comment holding the name
	if open := strings.IndexByte(s, '('); open >= 0 {
		if end := strings.LastIndexByte(s, ')'); end > open {
			name = strings.TrimSpace(s[open+1 : end])
		}
		s = strings.TrimSpace(s[:open])
	}
	return name, s
}

// MIME structure beyond these is not split further, as in Dovecot's message
// parser (CVE-2020-12100).
const (
	maxDepth = 100
	maxParts = 10000
)

// entity is a node of a message's MIME tree. BodyStructure, Section,
// BinarySection and SearchText all walk this one tree, so they agree on parts.
type entity struct {
	h            textproto.Header
	header, body []byte
	mediaType    string
	params       map[string]string
	invalidType  bool
	parts        []*entity // of a multipart
	inner        *entity   // the message in a message/rfc822 or message/global
}

func parse(raw []byte) *entity {
	n := 0
	return parseEntity(raw, "text/plain", 0, &n)
}

func parseEntity(raw []byte, defaultType string, depth int, n *int) *entity {
	*n++
	header := Header(raw)
	h := ParseHeader(header)
	mt, params, invalid := contentType(h, defaultType)
	e := &entity{h: h, header: header, body: raw[len(header):], mediaType: mt, params: params, invalidType: invalid}
	multipart := strings.HasPrefix(mt, "multipart/")
	message := mt == "message/rfc822" || mt == "message/global"
	if (multipart && params["boundary"] == "") || ((multipart || message) && depth == maxDepth) {
		e.mediaType, e.params = "text/plain", map[string]string{"charset": "us-ascii"}
		return e
	}
	switch {
	case multipart:
		child := "text/plain"
		if mt == "multipart/digest" {
			child = "message/rfc822"
		}
		for _, p := range splitParts(e.body, params["boundary"]) {
			if *n >= maxParts {
				break
			}
			e.parts = append(e.parts, parseEntity(p, child, depth+1, n))
		}
	case message:
		e.inner = parseEntity(e.body, "text/plain", depth+1, n)
	}
	return e
}

// BodyStructure parses the MIME tree of a CRLF message.
func BodyStructure(raw []byte) imap.BodyStructure { return parse(raw).structure() }

// splitParts splits a multipart body at its delimiter lines (RFC 2046
// §5.1.1), whose leading CRLF belongs to the delimiter. Without a close
// delimiter the last part runs to the end.
func splitParts(body []byte, boundary string) [][]byte {
	delim := []byte("--" + boundary)
	var parts [][]byte
	start := -1
	for pos := 0; pos < len(body); {
		line, next := body[pos:], len(body)
		if i := bytes.Index(line, []byte("\r\n")); i >= 0 {
			line, next = line[:i], pos+i+2
		}
		if rest, ok := bytes.CutPrefix(line, delim); ok {
			closing := bytes.HasPrefix(rest, []byte("--"))
			if closing {
				rest = rest[2:]
			}
			if len(bytes.Trim(rest, " \t")) == 0 {
				if start >= 0 {
					parts = append(parts, body[start:max(start, pos-2)])
				}
				if closing {
					return parts
				}
				start = next
			}
		}
		pos = next
	}
	if start >= 0 {
		parts = append(parts, body[start:])
	}
	return parts
}

func (e *entity) structure() imap.BodyStructure {
	h, body, params := e.h, e.body, e.params
	primary, sub, _ := strings.Cut(e.mediaType, "/")

	if primary == "multipart" {
		bs := &imap.BodyStructureMultiPart{Subtype: sub}
		for _, c := range e.parts {
			bs.Children = append(bs.Children, c.structure())
		}
		if len(bs.Children) == 0 {
			// RFC 9051 requires at least one part; Dovecot serves an empty text part.
			bs.Children = append(bs.Children, &imap.BodyStructureSinglePart{
				Type: "text", Subtype: "plain", Params: map[string]string{"charset": "us-ascii"},
				Encoding: "7bit", Text: &imap.BodyStructureText{},
				Extended: &imap.BodyStructureSinglePartExt{},
			})
		}
		bs.Extended = &imap.BodyStructureMultiPartExt{
			Params:      params,
			Disposition: disposition(h),
			Language:    language(h),
			Location:    rawValue(h, "Content-Location"),
		}
		return bs
	}

	if primary == "text" && params["charset"] == "" {
		// RFC 2046 §4.1.2's default, spelled out as Dovecot does
		if params == nil {
			params = map[string]string{}
		}
		params["charset"] = "us-ascii"
	}
	// kept as written, like Dovecot does
	encoding := rawValue(h, "Content-Transfer-Encoding")
	if encoding == "" {
		encoding = "7bit"
	}
	bs := &imap.BodyStructureSinglePart{
		Type:        primary,
		Subtype:     sub,
		Params:      params,
		ID:          rawValue(h, "Content-Id"),
		Description: rawValue(h, "Content-Description"),
		Encoding:    encoding,
		Size:        uint32(len(body)),
		Extended: &imap.BodyStructureSinglePartExt{
			Disposition: disposition(h),
			Language:    language(h),
			Location:    rawValue(h, "Content-Location"),
		},
	}
	lines := int64(bytes.Count(body, []byte("\n")))
	switch {
	case primary == "text":
		bs.Text = &imap.BodyStructureText{NumLines: lines}
	case e.inner != nil:
		bs.MessageRFC822 = &imap.BodyStructureMessageRFC822{
			Envelope:      Envelope(e.inner.h),
			BodyStructure: e.inner.structure(),
			NumLines:      lines,
		}
	}
	return bs
}

// contentType reports invalid when the header is there but has no media type
// to parse; RFC 2045 §5.2 then says text/plain.
func contentType(h textproto.Header, defaultType string) (mt string, params map[string]string, invalid bool) {
	v := rawValue(h, "Content-Type")
	if v == "" {
		if defaultType == "text/plain" {
			return defaultType, map[string]string{"charset": "us-ascii"}, false
		}
		return defaultType, nil, false
	}
	mt, params, err := mime.ParseMediaType(v)
	if err != nil || !strings.Contains(mt, "/") {
		if mt != "" && strings.Contains(mt, "/") {
			return strings.ToLower(mt), params, false
		}
		return "text/plain", map[string]string{"charset": "us-ascii"}, true
	}
	return strings.ToLower(mt), params, false
}

func disposition(h textproto.Header) *imap.BodyStructureDisposition {
	v := rawValue(h, "Content-Disposition")
	if v == "" {
		return nil
	}
	disp, params, err := mime.ParseMediaType(v)
	if err != nil && disp == "" {
		return nil
	}
	return &imap.BodyStructureDisposition{Value: disp, Params: params}
}

func language(h textproto.Header) []string {
	v := rawValue(h, "Content-Language")
	if v == "" {
		return nil
	}
	l := strings.Split(v, ",")
	for i := range l {
		l[i] = strings.TrimSpace(l[i])
	}
	return l
}

// find follows a section's part numbers (RFC 9051 §6.4.5), nil if there is
// no such part.
func (e *entity) find(path []int) *entity {
	for i, n := range path {
		if i > 0 && e.inner != nil {
			e = e.inner
		}
		if !strings.HasPrefix(e.mediaType, "multipart/") {
			if n != 1 {
				return nil
			}
			continue
		}
		if n < 1 || n > len(e.parts) {
			return nil
		}
		e = e.parts[n-1]
	}
	return e
}

// Section extracts a FETCH BODY section from a CRLF message, nil if the
// part doesn't exist.
func Section(raw []byte, s *imap.FetchItemBodySection) []byte {
	e := parse(raw).find(s.Part)
	if e == nil {
		return nil
	}
	if len(s.Part) > 0 && (s.Specifier == imap.PartSpecifierHeader || s.Specifier == imap.PartSpecifierText) && e.inner != nil {
		e = e.inner
	}
	var out []byte
	switch s.Specifier {
	case imap.PartSpecifierNone:
		out = e.body
		if len(s.Part) == 0 {
			out = raw
		}
	case imap.PartSpecifierText:
		out = e.body
	default:
		out = headerSubset(e.header, s.HeaderFields, s.HeaderFieldsNot)
	}
	return partial(out, s.Partial)
}

// headerSubset keeps the fields named in only, or all but those named in not.
// The blank line stays if the header has one (RFC 9051 §6.4.5).
func headerSubset(header []byte, only, not []string) []byte {
	if len(only) == 0 && len(not) == 0 {
		return header
	}
	named := func(name string, list []string) bool {
		for _, n := range list {
			if strings.EqualFold(n, name) {
				return true
			}
		}
		return false
	}
	var out []byte
	keep := false
	for _, line := range bytes.SplitAfter(header, []byte("\r\n")) {
		if bytes.Equal(line, []byte("\r\n")) {
			return append(out, line...)
		}
		if len(line) > 0 && line[0] != ' ' && line[0] != '\t' {
			name, _, ok := bytes.Cut(line, []byte(":"))
			n := strings.TrimSpace(string(name))
			keep = ok && (len(only) > 0 && named(n, only) || len(only) == 0 && !named(n, not))
		}
		if keep {
			out = append(out, line...)
		}
	}
	return out
}

// ErrUnknownCTE is a content transfer encoding BINARY can't remove.
var ErrUnknownCTE = errors.New("unknown content transfer encoding")

// BinarySection decodes a FETCH BINARY section (RFC 3516 §4.3): the part's
// body without its content transfer encoding, after the header for the whole
// message. Nil if the part doesn't exist.
func BinarySection(raw []byte, path []int, p *imap.SectionPartial) ([]byte, error) {
	e := parse(raw).find(path)
	if e == nil {
		return nil, nil
	}
	body := e.body
	// RFC 2045 §6.4: a multipart's encoding can only be an identity
	if !strings.HasPrefix(e.mediaType, "multipart/") {
		// without a Content-Type go-message removes only the transfer
		// encoding, not the charset too
		h := e.h.Copy()
		h.Del("Content-Type")
		ent, err := gomessage.New(gomessage.Header{Header: h}, bytes.NewReader(e.body))
		if gomessage.IsUnknownEncoding(err) {
			return nil, ErrUnknownCTE
		}
		// broken base64 or quoted-printable gives what decodes
		body, _ = io.ReadAll(ent.Body)
	}
	if len(path) == 0 {
		body = append(append([]byte{}, e.header...), body...)
	}
	return partial(body, p), nil
}

// ValidEnvelope replaces invalid UTF-8 in env with U+FFFD. Sessions that
// enabled IMAP4rev2 or UTF8=ACCEPT need it: go-imap then sends 8-bit strings
// quoted, where RFC 9051 §9 (QUOTED-CHAR) allows only valid UTF-8.
func ValidEnvelope(env *imap.Envelope) {
	if env == nil {
		return
	}
	validString(&env.Subject)
	validString(&env.MessageID)
	validList(env.InReplyTo)
	for _, l := range [][]imap.Address{env.From, env.Sender, env.ReplyTo, env.To, env.Cc, env.Bcc} {
		for i := range l {
			validString(&l[i].Name)
			validString(&l[i].Mailbox)
			validString(&l[i].Host)
		}
	}
}

// ValidBodyStructure is ValidEnvelope for a body structure.
func ValidBodyStructure(bs imap.BodyStructure) {
	switch bs := bs.(type) {
	case *imap.BodyStructureMultiPart:
		for _, c := range bs.Children {
			ValidBodyStructure(c)
		}
		validString(&bs.Subtype)
		if e := bs.Extended; e != nil {
			validMap(e.Params)
			validDisposition(e.Disposition)
			validList(e.Language)
			validString(&e.Location)
		}
	case *imap.BodyStructureSinglePart:
		validString(&bs.Type)
		validString(&bs.Subtype)
		validMap(bs.Params)
		validString(&bs.ID)
		validString(&bs.Description)
		validString(&bs.Encoding)
		if m := bs.MessageRFC822; m != nil {
			ValidEnvelope(m.Envelope)
			ValidBodyStructure(m.BodyStructure)
		}
		if e := bs.Extended; e != nil {
			validDisposition(e.Disposition)
			validList(e.Language)
			validString(&e.Location)
		}
	}
}

func validString(s *string) { *s = strings.ToValidUTF8(*s, "\uFFFD") }

func validList(l []string) {
	for i := range l {
		validString(&l[i])
	}
}

// parameter names are tokens, always ASCII
func validMap(m map[string]string) {
	for k, v := range m {
		validString(&v)
		m[k] = v
	}
}

func validDisposition(d *imap.BodyStructureDisposition) {
	if d != nil {
		validString(&d.Value)
		validMap(d.Params)
	}
}

func partial(b []byte, p *imap.SectionPartial) []byte {
	if p == nil {
		return b
	}
	if p.Offset > int64(len(b)) {
		return nil
	}
	size := int64(len(b)) - p.Offset
	if p.Size >= 0 && p.Size < size {
		size = p.Size
	}
	return b[p.Offset : p.Offset+size]
}

// Fold gives stored search text and search terms one form: lowercase, every
// whitespace run a single space.
func Fold(s string) string {
	return strings.Join(strings.Fields(strings.ToLower(s)), " ")
}

// SearchText returns the folded text of the message's text parts, HTML
// without its markup, capped at limit bytes, for SEARCH BODY and TEXT.
func SearchText(raw []byte, limit int) string {
	var b strings.Builder
	var walk func(e *entity)
	walk = func(e *entity) {
		if b.Len() >= limit {
			return
		}
		for _, c := range e.parts {
			walk(c)
		}
		// an invalid Content-Type is text/plain only by default; in mail it
		// labels attachments
		if !strings.HasPrefix(e.mediaType, "text/") || e.invalidType {
			return
		}
		// an unknown encoding or charset leaves the body as it is
		ent, _ := gomessage.New(gomessage.Header{Header: e.h}, bytes.NewReader(e.body))
		data, _ := io.ReadAll(io.LimitReader(ent.Body, int64(limit)))
		text := string(data)
		if e.mediaType == "text/html" {
			text = htmlText(text)
		}
		if text = Fold(text); text != "" {
			if b.Len() > 0 {
				b.WriteByte(' ')
			}
			b.WriteString(text)
		}
	}
	walk(parse(raw))
	s := b.String()
	if len(s) > limit {
		s = s[:limit]
	}
	// PostgreSQL text can't hold NUL (SQLSTATE 22021)
	return strings.ToValidUTF8(strings.ReplaceAll(s, "\x00", ""), "")
}

// htmlText is an HTML document's text, without the contents of its style and
// script elements.
func htmlText(s string) string {
	z := html.NewTokenizer(strings.NewReader(s))
	var b strings.Builder
	skip := 0
	for {
		tt := z.Next()
		switch tt {
		case html.ErrorToken:
			return b.String()
		case html.TextToken:
			if skip == 0 {
				b.Write(z.Text())
				b.WriteByte(' ')
			}
		case html.StartTagToken, html.EndTagToken:
			if name, _ := z.TagName(); string(name) == "style" || string(name) == "script" {
				if tt == html.StartTagToken {
					skip++
				} else if skip > 0 {
					skip--
				}
			}
		}
	}
}

var wordDecoder = &mime.WordDecoder{CharsetReader: charset.Reader}

// DecodeWords decodes RFC 2047 encoded words, leaving undecodable ones as is.
func DecodeWords(s string) string {
	if d, err := wordDecoder.DecodeHeader(s); err == nil {
		return d
	}
	return s
}
