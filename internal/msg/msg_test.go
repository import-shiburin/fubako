package msg

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/emersion/go-imap/v2"
)

func TestEnvelopeLikeDovecot(t *testing.T) {
	raw := Normalize([]byte("Subject: =?utf-8?B?5L2g?=\r\n\t=?utf-8?B?5aW9?=\r\n" +
		"From: smartd on host <root>\r\n" +
		"To: undisclosed-recipients:;\r\n" +
		"Cc: Team: a@example.org, \"B, b\" <b@example.org>;, c@example.org\r\n" +
		"Message-ID: <id@example.org>\r\n" +
		"In-Reply-To: <x@example.org> <y@example.org>\r\n\r\nbody\r\n"))
	env := Envelope(ParseHeader(Header(raw)))
	if env.Subject != "=?utf-8?B?5L2g?= =?utf-8?B?5aW9?=" {
		t.Errorf("folded subject %q", env.Subject)
	}
	if want := []imap.Address{{Name: "smartd on host", Mailbox: "root", Host: "MISSING_DOMAIN"}}; !reflect.DeepEqual(env.From, want) {
		t.Errorf("from %+v", env.From)
	}
	if want := []imap.Address{{Mailbox: "undisclosed-recipients"}, {}}; !reflect.DeepEqual(env.To, want) {
		t.Errorf("empty group %+v", env.To)
	}
	want := []imap.Address{
		{Mailbox: "Team"}, {Mailbox: "a", Host: "example.org"}, {Name: "B, b", Mailbox: "b", Host: "example.org"}, {},
		{Mailbox: "c", Host: "example.org"},
	}
	if !reflect.DeepEqual(env.Cc, want) {
		t.Errorf("group with members %+v", env.Cc)
	}
	// go-imap adds the angle brackets
	if env.MessageID != "id@example.org" || !reflect.DeepEqual(env.InReplyTo, []string{"x@example.org> <y@example.org"}) {
		t.Errorf("ids %q %q", env.MessageID, env.InReplyTo)
	}
}

func TestEnvelopeWhitespaceLikeDovecot(t *testing.T) {
	env := Envelope(ParseHeader(Header(Normalize([]byte("Subject: a | \n  b\tc  \nFrom: \"Name\t\" <n@example.org>\n\nx\n")))))
	if env.Subject != "a | b c" || env.From[0].Name != "Name" {
		t.Errorf("subject %q, name %q", env.Subject, env.From[0].Name)
	}
}

func TestQuotedLocalPartLikeDovecot(t *testing.T) {
	env := Envelope(ParseHeader(Header(Normalize([]byte("To: \"me\"@example.org, \"a@b\"@example.org\n\nx\n")))))
	if want := []imap.Address{{Mailbox: "me", Host: "example.org"}, {Mailbox: "a@b", Host: "example.org"}}; !reflect.DeepEqual(env.To, want) {
		t.Errorf("to %+v", env.To)
	}
}

func TestAddressFixupsLikeDovecot(t *testing.T) {
	env := Envelope(ParseHeader(Header(Normalize([]byte("To: a@example.org\nTo: b@example.org\nCc: <>\n\nx\n")))))
	if len(env.To) != 2 || !reflect.DeepEqual(env.Cc, []imap.Address{{Mailbox: "MISSING_MAILBOX", Host: "MISSING_DOMAIN"}}) {
		t.Errorf("to %+v, cc %+v", env.To, env.Cc)
	}
}

func TestMalformedHeaderLineLikeDovecot(t *testing.T) {
	raw := Normalize([]byte("Content-Type: multipart/mixed; boundary=b\n\n--b\n" +
		"Content-Type: application/pdf; name=\"=?utf-8?B?YQ==?=\n\t=?utf-8?B?Yg==?=\"\n.pdf\nContent-Disposition: attachment\n\nx\n" +
		"--b\n\ny\n--b--\n"))
	bs := BodyStructure(raw).(*imap.BodyStructureMultiPart)
	if len(bs.Children) != 2 {
		t.Fatalf("%d parts", len(bs.Children))
	}
	first := bs.Children[0].(*imap.BodyStructureSinglePart)
	if d := first.Extended.Disposition; d == nil || d.Value != "attachment" {
		t.Errorf("field after the bad line: %+v", d)
	}
	if first.Params["name"] != "=?utf-8?B?YQ==?=\t=?utf-8?B?Yg==?=" {
		t.Errorf("folded name %q", first.Params["name"])
	}
}

func TestSection(t *testing.T) {
	raw := Normalize([]byte("Subject: s\nContent-Type: multipart/mixed; boundary=b\n\n--b\n" +
		"Content-Type: text/plain\n.bad\n\none\n--b\nContent-Type: message/rfc822\n\n" +
		"Subject: inner\nContent-Type: multipart/alternative; boundary=c\n\n--c\n\ntwo\n--c--\n--b--\n"))
	headerOnly := Normalize([]byte("Subject: no body\nTo: a@example.org\n"))
	for _, c := range []struct {
		raw  []byte
		s    imap.FetchItemBodySection
		want string
	}{
		{raw, imap.FetchItemBodySection{Part: []int{1}}, "one"},
		{raw, imap.FetchItemBodySection{Part: []int{1}, Specifier: imap.PartSpecifierMIME}, "Content-Type: text/plain\r\n.bad\r\n\r\n"},
		{raw, imap.FetchItemBodySection{Part: []int{2, 1}}, "two"},
		{raw, imap.FetchItemBodySection{Part: []int{2}, Specifier: imap.PartSpecifierHeader, HeaderFields: []string{"subject"}}, "Subject: inner\r\n\r\n"},
		{raw, imap.FetchItemBodySection{Part: []int{3}}, ""},
		{headerOnly, imap.FetchItemBodySection{}, string(headerOnly)},
		{headerOnly, imap.FetchItemBodySection{Specifier: imap.PartSpecifierHeader, HeaderFieldsNot: []string{"To"}}, "Subject: no body\r\n"},
	} {
		if got := string(Section(c.raw, &c.s)); got != c.want {
			t.Errorf("%+v: %q, want %q", c.s, got, c.want)
		}
	}
}

func TestStoredBodyStructure(t *testing.T) {
	for _, c := range []struct{ name, stored string }{
		{"請求書.pdf", `"請求書.pdf"`},
		{"\x90\xbf\x8b\x81\x8f\x91.pdf", `{"b":"kL+LgY+RLnBkZg=="}`}, // the same name in Shift_JIS
	} {
		raw := Normalize([]byte("Content-Type: multipart/mixed; boundary=b\n\n--b\nContent-Type: text/plain; charset=utf-8\n\nsee attachment\n--b\n" +
			"Content-Type: application/pdf; name=\"" + c.name + "\"\nContent-Disposition: attachment; filename=\"" + c.name + "\"\n" +
			"Content-Transfer-Encoding: base64\n\nJVBERi0xLjQK\n--b--\n"))
		bs := BodyStructure(raw)
		stored, err := MarshalBodyStructure(bs)
		if err != nil {
			t.Fatal(err)
		}
		want := `{"c":[{"t":"text","s":"plain","p":{"charset":"utf-8"},"e":"7bit","z":14,"l":0},{"t":"application","s":"pdf","p":{"name":` + c.stored +
			`},"e":"base64","z":12,"disp":{"Value":"attachment","Params":{"filename":` + c.stored + `}}}],"s":"mixed","p":{"boundary":"b"}}`
		if string(stored) != want {
			t.Errorf("stored\n %s\nwant\n %s", stored, want)
		}
		back, err := UnmarshalBodyStructure(stored)
		if err != nil || !reflect.DeepEqual(back, bs) {
			t.Fatalf("round trip: %v", err)
		}
		ValidBodyStructure(back)
		if name := back.(*imap.BodyStructureMultiPart).Children[1].(*imap.BodyStructureSinglePart).Params["name"]; !utf8.ValidString(name) {
			t.Errorf("not valid UTF-8 for a UTF-8 session: %q", name)
		}
	}
}

func TestSearchText(t *testing.T) {
	raw := Normalize([]byte("Content-Type: multipart/alternative; boundary=b\n\n--b\nContent-Type: text/plain\n\nSee  the\n\n  Invoice\n" +
		"--b\nContent-Type: text/html\n\n<html><head><style>p { color: red }</style><script>var x = 1</script></head>" +
		"<body><!-- hidden --><p>AT&amp;T&nbsp;bill</p></body></html>\n--b--\n"))
	if got := SearchText(raw, 1<<10); got != "see the invoice at&t bill" {
		t.Errorf("search text %q", got)
	}
	attached := Normalize([]byte("Content-Type: multipart/mixed; boundary=b\n\n--b\n\nbody\n" +
		"--b\nContent-Type: Application/Octet-Stream\t name=\"x.bin\"\nContent-Transfer-Encoding: base64\n\naGlkZGVu\n--b--\n"))
	if got := SearchText(attached, 1<<10); got != "body" {
		t.Errorf("part with an invalid Content-Type indexed: %q", got)
	}
	if got := Fold(" The\tINVOICE "); got != "the invoice" {
		t.Errorf("folded term %q", got)
	}
}

func TestNormalizeLikeDovecot(t *testing.T) {
	if got := string(Normalize([]byte("a\nb\rc\r\n\r\r\nd\n"))); got != "a\r\nb\rc\r\n\r\r\nd\r\n" {
		t.Errorf("%q", got)
	}
}

func TestBodyStructureLikeDovecot(t *testing.T) {
	raw := Normalize([]byte("Content-Type: multipart/mixed; boundary=b\r\n\r\n--b\r\n" +
		"Content-Type: text/rfc822-headers\r\nContent-Transfer-Encoding: Quoted-Printable\r\n\r\nx\r\n" +
		"--b\r\n\r\nimplicit text/plain\r\n--b--\r\n"))
	bs := BodyStructure(raw).(*imap.BodyStructureMultiPart)
	first := bs.Children[0].(*imap.BodyStructureSinglePart)
	if first.Encoding != "Quoted-Printable" || first.Params["charset"] != "us-ascii" {
		t.Errorf("first part %+v", first)
	}
	second := bs.Children[1].(*imap.BodyStructureSinglePart)
	if second.MediaType() != "text/plain" || second.Encoding != "7bit" || second.Params["charset"] != "us-ascii" {
		t.Errorf("default part %+v", second)
	}
	stored, err := MarshalBodyStructure(bs)
	if err != nil {
		t.Fatal(err)
	}
	back, err := UnmarshalBodyStructure(stored)
	if err != nil || !reflect.DeepEqual(back, imap.BodyStructure(bs)) {
		t.Errorf("stored form round trip: %v", err)
	}
}

func depth(bs imap.BodyStructure) int {
	switch bs := bs.(type) {
	case *imap.BodyStructureMultiPart:
		d := 0
		for _, c := range bs.Children {
			d = max(d, depth(c))
		}
		return d + 1
	case *imap.BodyStructureSinglePart:
		if bs.MessageRFC822 != nil {
			return depth(bs.MessageRFC822.BodyStructure) + 1
		}
	}
	return 1
}

func count(bs imap.BodyStructure) int {
	if mp, ok := bs.(*imap.BodyStructureMultiPart); ok {
		n := 1
		for _, c := range mp.Children {
			n += count(c)
		}
		return n
	}
	return 1
}

func TestMIMELimits(t *testing.T) {
	var deep strings.Builder
	for i := 0; i < 2*maxDepth; i++ {
		fmt.Fprintf(&deep, "Content-Type: multipart/mixed; boundary=b%d\r\n\r\n--b%d\r\n", i, i)
	}
	deep.WriteString("Content-Type: text/plain\r\n\r\ninnermost\r\n")
	for i := 2*maxDepth - 1; i >= 0; i-- {
		fmt.Fprintf(&deep, "\r\n--b%d--\r\n", i)
	}
	raw := []byte(deep.String())
	bs := BodyStructure(raw)
	if d := depth(bs); d != maxDepth+1 {
		t.Errorf("depth %d, want %d", d, maxDepth+1)
	}
	if _, err := MarshalBodyStructure(bs); err != nil {
		t.Fatal(err)
	}
	path := make([]int, maxDepth)
	for i := range path {
		path[i] = 1
	}
	// the part at the limit holds the rest unsplit, as BODYSTRUCTURE says
	if got := Section(raw, &imap.FetchItemBodySection{Part: path}); !strings.Contains(string(got), "innermost") || !strings.Contains(string(got), "--b150") {
		t.Errorf("section at the limit: %.80q", got)
	}
	if got := SearchText(raw, 1<<20); !strings.Contains(got, "innermost") {
		t.Errorf("text at the limit not searchable")
	}

	var many strings.Builder
	many.WriteString("Content-Type: multipart/mixed; boundary=b\r\n\r\n")
	for i := 0; i < 2*maxParts; i++ {
		many.WriteString("--b\r\n\r\nx\r\n")
	}
	many.WriteString("--b--\r\n")
	if n := count(BodyStructure([]byte(many.String()))); n != maxParts {
		t.Errorf("%d parts, want %d", n, maxParts)
	}
}

func TestEnvelopeDateOutOfRange(t *testing.T) {
	raw := Normalize([]byte("Content-Type: message/rfc822\n\nDate: Mon, 1 Jan 2024 10:00:00 +2400\nSubject: inner\n\nx\n"))
	bs := BodyStructure(raw)
	if _, err := MarshalBodyStructure(bs); err != nil {
		t.Fatal(err)
	}
	if d := bs.(*imap.BodyStructureSinglePart).MessageRFC822.Envelope.Date; d.Location() != time.UTC || d.Hour() != 10 || d.Day() != 31 {
		t.Errorf("date %v, want the same instant in UTC", d)
	}
}

func TestBinarySection(t *testing.T) {
	euckr := "\xbe\xc8\xb3\xe7" // 안녕
	raw := Normalize([]byte("Content-Type: multipart/mixed; boundary=b\n\n--b\n" +
		"Content-Type: text/plain; charset=euc-kr\nContent-Transfer-Encoding: base64\n\nvsiz5w==\n" +
		"--b\nContent-Type: application/octet-stream\nContent-Transfer-Encoding: x-uuencode\n\nbegin 644 x\n" +
		"--b\nContent-Type: text/plain\nContent-Transfer-Encoding: quoted-printable\n\na=3Db\n--b--\n"))
	// RFC 3516 §4.3: only the transfer encoding goes, the charset stays
	if got, err := BinarySection(raw, []int{1}, nil); err != nil || string(got) != euckr {
		t.Errorf("BINARY[1] = %q %v, want the EUC-KR bytes", got, err)
	}
	if _, err := BinarySection(raw, []int{2}, nil); !errors.Is(err, ErrUnknownCTE) {
		t.Errorf("BINARY[2] with an unknown encoding: %v", err)
	}
	if got, err := BinarySection(raw, []int{3}, nil); err != nil || string(got) != "a=b" {
		t.Errorf("BINARY[3] = %q %v", got, err)
	}
	if got, _ := BinarySection(raw, []int{4}, nil); got != nil {
		t.Errorf("BINARY[4] of a missing part = %q", got)
	}
}

func TestSearchTextDropsNUL(t *testing.T) {
	if got := SearchText(Normalize([]byte("Content-Type: text/plain\n\nabc\x00def\n")), 1<<10); got != "abcdef" {
		t.Errorf("search text %q", got)
	}
}
