// Package directory resolves logins and addresses to accounts.
package directory

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"

	"golang.org/x/crypto/argon2"
	"golang.org/x/crypto/bcrypt"

	"github.com/import-shiburin/fubako/internal/config"
)

type Account struct {
	ID        string
	Name      string
	Shard     string
	Addresses []string
	SendAsAny bool

	hashes []string
}

type Directory struct {
	delimiter string
	accounts  []*Account
	byName    map[string]*Account
	byAddr    map[string]*Account
	domains   map[string]bool
}

func New(c *config.Config) (*Directory, error) {
	d := &Directory{
		delimiter: c.RecipientDelimiter,
		byName:    map[string]*Account{},
		byAddr:    map[string]*Account{},
		domains:   map[string]bool{},
	}
	for _, ca := range c.Accounts {
		a := &Account{
			ID:        ca.ID,
			Name:      ca.Name,
			Shard:     ca.Shard,
			Addresses: ca.Addresses,
			SendAsAny: ca.SendAsAny,
			hashes:    append([]string{ca.Password}, ca.AppPasswords...),
		}
		for _, h := range a.hashes {
			if err := checkHashFormat(h); err != nil {
				return nil, fmt.Errorf("account %s: %w", a.Name, err)
			}
		}
		d.accounts = append(d.accounts, a)
		d.byName[a.Name] = a
		for _, addr := range a.Addresses {
			d.byAddr[addr] = a
			d.domains[addr[strings.LastIndexByte(addr, '@')+1:]] = true
		}
	}
	return d, nil
}

func (d *Directory) Accounts() []*Account { return d.accounts }

func (d *Directory) ByName(name string) *Account { return d.byName[strings.ToLower(name)] }

func (d *Directory) ByID(id string) *Account {
	for _, a := range d.accounts {
		if a.ID == id {
			return a
		}
	}
	return nil
}

// ByAddress resolves a recipient address, ignoring any subaddress after the
// recipient delimiter.
func (d *Directory) ByAddress(addr string) *Account {
	addr = d.Canonical(addr)
	if addr == "" {
		return nil
	}
	return d.byAddr[addr]
}

// Canonical lowercases addr and strips its subaddress, or returns "" if addr
// has no domain.
func (d *Directory) Canonical(addr string) string {
	addr = strings.ToLower(strings.Trim(addr, "<>"))
	at := strings.LastIndexByte(addr, '@')
	if at <= 0 {
		return ""
	}
	local, domain := addr[:at], addr[at+1:]
	if d.delimiter != "" {
		if i := strings.Index(local, d.delimiter); i > 0 {
			local = local[:i]
		}
	}
	return local + "@" + domain
}

func (d *Directory) HasDomain(domain string) bool { return d.domains[strings.ToLower(domain)] }

// Senders lists the logins allowed to submit mail from addr.
func (d *Directory) Senders(addr string) []string {
	var out []string
	if owner := d.ByAddress(addr); owner != nil {
		out = append(out, owner.Name)
	}
	for _, a := range d.accounts {
		if a.SendAsAny && (len(out) == 0 || out[0] != a.Name) {
			out = append(out, a.Name)
		}
	}
	return out
}

// Authenticate checks password against the account's password and app passwords.
func (d *Directory) Authenticate(name, password string) *Account {
	a := d.ByName(name)
	if a == nil {
		// Same cost as a real check, so response time doesn't reveal valid logins.
		verify(dummyHash, password)
		return nil
	}
	for _, h := range a.hashes {
		if verify(h, password) {
			return a
		}
	}
	return nil
}

var dummyHash = HashPassword("not-a-real-password")

const (
	argonTime    = 3
	argonMemory  = 64 * 1024 // KiB
	argonThreads = 4
	argonKeyLen  = 32
)

// HashPassword returns an argon2id hash in PHC string format.
func HashPassword(password string) string {
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		panic(err)
	}
	key := argon2.IDKey([]byte(password), salt, argonTime, argonMemory, argonThreads, argonKeyLen)
	b64 := base64.RawStdEncoding
	return fmt.Sprintf("$argon2id$v=%d$m=%d,t=%d,p=%d$%s$%s",
		argon2.Version, argonMemory, argonTime, argonThreads, b64.EncodeToString(salt), b64.EncodeToString(key))
}

func checkHashFormat(h string) error {
	switch {
	case strings.HasPrefix(h, "$argon2id$"):
		_, _, _, err := parseArgon2id(h)
		return err
	case strings.HasPrefix(h, "$2a$"), strings.HasPrefix(h, "$2b$"), strings.HasPrefix(h, "$2y$"):
		if _, err := bcrypt.Cost([]byte(h)); err != nil {
			return fmt.Errorf("bad bcrypt hash: %w", err)
		}
		return nil
	}
	return fmt.Errorf("password hashes must be argon2id or bcrypt")
}

// verifySlots bounds concurrent password checks: each argon2id check holds
// its m KiB, at most argonMemory.
var verifySlots = make(chan struct{}, 4)

func verify(h, password string) bool {
	verifySlots <- struct{}{}
	defer func() { <-verifySlots }()
	if strings.HasPrefix(h, "$argon2id$") {
		params, salt, key, err := parseArgon2id(h)
		if err != nil {
			return false
		}
		got := argon2.IDKey([]byte(password), salt, params[1], params[0], uint8(params[2]), uint32(len(key)))
		return subtle.ConstantTimeCompare(got, key) == 1
	}
	return bcrypt.CompareHashAndPassword([]byte(h), []byte(password)) == nil
}

// parseArgon2id returns m, t, p, the salt and the key.
func parseArgon2id(h string) ([3]uint32, []byte, []byte, error) {
	var params [3]uint32
	parts := strings.Split(h, "$")
	if len(parts) != 6 || parts[2] != "v=19" {
		return params, nil, nil, fmt.Errorf("bad argon2id hash")
	}
	for i, kv := range strings.Split(parts[3], ",") {
		if i > 2 {
			return params, nil, nil, fmt.Errorf("bad argon2id parameters")
		}
		k, v, ok := strings.Cut(kv, "=")
		if !ok || k != [3]string{"m", "t", "p"}[i] {
			return params, nil, nil, fmt.Errorf("bad argon2id parameters")
		}
		n, err := strconv.ParseUint(v, 10, 32)
		if err != nil {
			return params, nil, nil, fmt.Errorf("bad argon2id parameters")
		}
		params[i] = uint32(n)
	}
	// argon2 panics below t=1 or p=1; m above the default would break verifySlots' bound
	if params[0] > argonMemory || params[1] < 1 || params[2] < 1 || params[2] > 255 {
		return params, nil, nil, fmt.Errorf("argon2id parameters out of range (m ≤ %d, t ≥ 1, 1 ≤ p ≤ 255)", argonMemory)
	}
	salt, err1 := base64.RawStdEncoding.DecodeString(parts[4])
	key, err2 := base64.RawStdEncoding.DecodeString(parts[5])
	if err1 != nil || err2 != nil || len(key) == 0 {
		return params, nil, nil, fmt.Errorf("bad argon2id hash")
	}
	return params, salt, key, nil
}
