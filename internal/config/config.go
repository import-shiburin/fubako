// Package config loads fubako's TOML configuration file.
package config

import (
	"fmt"
	"os"
	"strings"

	"github.com/BurntSushi/toml"
	"github.com/google/uuid"
)

type Config struct {
	Hostname           string `toml:"hostname"`
	HierarchySeparator string `toml:"hierarchy_separator"`
	RecipientDelimiter string `toml:"recipient_delimiter"`

	TLS     TLS     `toml:"tls"`
	Listen  Listen  `toml:"listen"`
	Storage Storage `toml:"storage"`
	Limits  Limits  `toml:"limits"`
	Sieve   Sieve   `toml:"sieve"`
	Rspamd  Rspamd  `toml:"rspamd"`

	Shards     []Shard      `toml:"shard"`
	Accounts   []Account    `toml:"account"`
	SpecialUse []SpecialUse `toml:"special_use"`
	Virtual    []Virtual    `toml:"virtual"`
}

type TLS struct {
	Cert string `toml:"cert"`
	Key  string `toml:"key"`
}

// Listen holds listener addresses; an empty address disables that listener.
type Listen struct {
	IMAP        string `toml:"imap"`
	IMAPS       string `toml:"imaps"`
	LMTP        string `toml:"lmtp"`
	ManageSieve string `toml:"managesieve"`
	Auth        string `toml:"auth"`
	Socketmap   string `toml:"socketmap"`
	// ProxyTrusted lists the addresses and CIDR ranges of proxies in front of
	// imap, imaps and managesieve; when set, those listeners take connections
	// only from them, each starting with a PROXY protocol header.
	ProxyTrusted []string `toml:"proxy_trusted"`
}

type Storage struct {
	CacheDir  string `toml:"cache_dir"`
	CacheSize int64  `toml:"cache_size"`
	S3        S3     `toml:"s3"`
}

// S3 credentials come from the AWS default chain (environment, web identity, ...).
type S3 struct {
	Bucket    string `toml:"bucket"`
	Prefix    string `toml:"prefix"`
	Region    string `toml:"region"`
	Endpoint  string `toml:"endpoint"`
	PathStyle bool   `toml:"path_style"`
}

type Shard struct {
	Name   string `toml:"name"`
	Driver string `toml:"driver"`
	// Path is the database file for the sqlite driver.
	Path string `toml:"path"`
	// Replicate streams the sqlite database to the S3 bucket with Litestream.
	Replicate bool `toml:"replicate"`
	// DSNEnv names the environment variable holding the postgres DSN.
	DSNEnv string `toml:"dsn_env"`
}

type Account struct {
	ID           string   `toml:"id"`
	Name         string   `toml:"name"`
	Shard        string   `toml:"shard"`
	Password     string   `toml:"password"`
	AppPasswords []string `toml:"app_passwords"`
	Addresses    []string `toml:"addresses"`
	// SendAsAny lets the account submit mail with any sender address.
	SendAsAny bool `toml:"send_as_any"`
}

// SpecialUse folders are created in every account with their RFC 6154 attribute.
type SpecialUse struct {
	Name string `toml:"name"`
	Use  string `toml:"use"`
	// ExpireDays expunges messages this many days after they were saved here.
	ExpireDays int `toml:"expire_days"`
}

// Virtual describes a mailbox computed from the account's other mailboxes.
type Virtual struct {
	Name       string `toml:"name"`
	SpecialUse string `toml:"special_use"`
	// Match is "all" or "flagged".
	Match   string   `toml:"match"`
	Exclude []string `toml:"exclude"`
}

type Limits struct {
	MaxMessageSize int64 `toml:"max_message_size"`
}

type Sieve struct {
	// Before is a sieve script run ahead of the user's active script.
	Before string `toml:"before"`
	// RedirectSMTP is the host:port redirect actions are submitted to; empty
	// rejects scripts that use redirect.
	RedirectSMTP  string `toml:"redirect_smtp"`
	MaxScriptSize int64  `toml:"max_script_size"`
}

type Rspamd struct {
	// Controller is the rspamd controller URL; empty disables learning.
	Controller  string `toml:"controller"`
	PasswordEnv string `toml:"password_env"`
}

func Load(path string) (*Config, error) {
	var c Config
	md, err := toml.DecodeFile(path, &c)
	if err != nil {
		return nil, fmt.Errorf("config %s: %w", path, err)
	}
	if undecoded := md.Undecoded(); len(undecoded) > 0 {
		keys := make([]string, len(undecoded))
		for i, k := range undecoded {
			keys[i] = k.String()
		}
		return nil, fmt.Errorf("config %s: unknown keys: %s", path, strings.Join(keys, ", "))
	}
	if err := c.Validate(); err != nil {
		return nil, fmt.Errorf("config %s: %w", path, err)
	}
	return &c, nil
}

// Validate checks the configuration and fills in defaults.
func (c *Config) Validate() error {
	if c.Hostname == "" {
		return fmt.Errorf("hostname is required")
	}
	if c.HierarchySeparator == "" {
		c.HierarchySeparator = "/"
	}
	if len(c.HierarchySeparator) != 1 {
		return fmt.Errorf("hierarchy_separator must be one character")
	}
	if c.Limits.MaxMessageSize == 0 {
		c.Limits.MaxMessageSize = 50 << 20
	}
	if c.Sieve.MaxScriptSize == 0 {
		c.Sieve.MaxScriptSize = 1 << 20
	}
	if c.Storage.S3.Bucket == "" {
		return fmt.Errorf("storage.s3.bucket is required")
	}
	if c.Storage.CacheDir == "" {
		return fmt.Errorf("storage.cache_dir is required")
	}
	if (c.TLS.Cert == "") != (c.TLS.Key == "") {
		return fmt.Errorf("tls.cert and tls.key must be set together")
	}
	if c.TLS.Cert == "" && (c.Listen.IMAPS != "" || c.Listen.IMAP != "" || c.Listen.ManageSieve != "") {
		return fmt.Errorf("imap, imaps and managesieve listeners need tls.cert and tls.key")
	}
	if c.Rspamd.Controller != "" && c.Rspamd.PasswordEnv != "" && os.Getenv(c.Rspamd.PasswordEnv) == "" {
		return fmt.Errorf("rspamd.password_env %s is empty", c.Rspamd.PasswordEnv)
	}

	if len(c.Shards) == 0 {
		return fmt.Errorf("at least one [[shard]] is required")
	}
	shards := map[string]bool{}
	for _, s := range c.Shards {
		if s.Name == "" || shards[s.Name] {
			return fmt.Errorf("shard names must be unique and non-empty")
		}
		shards[s.Name] = true
		switch s.Driver {
		case "sqlite":
			if s.Path == "" {
				return fmt.Errorf("shard %s: path is required for sqlite", s.Name)
			}
		case "postgres":
			if s.DSNEnv == "" || os.Getenv(s.DSNEnv) == "" {
				return fmt.Errorf("shard %s: dsn_env must name a non-empty environment variable", s.Name)
			}
			if s.Replicate {
				return fmt.Errorf("shard %s: replicate is sqlite-only; postgres keeps its own backups", s.Name)
			}
		default:
			return fmt.Errorf("shard %s: unknown driver %q", s.Name, s.Driver)
		}
	}

	ids := map[string]bool{}
	names := map[string]bool{}
	addrs := map[string]string{}
	for i := range c.Accounts {
		a := &c.Accounts[i]
		if _, err := uuid.Parse(a.ID); err != nil {
			return fmt.Errorf("account %q: id must be a UUID", a.Name)
		}
		a.Name = strings.ToLower(a.Name)
		if a.Name == "" || names[a.Name] || ids[a.ID] {
			return fmt.Errorf("account %q: names and ids must be unique and non-empty", a.Name)
		}
		names[a.Name], ids[a.ID] = true, true
		if a.Shard == "" {
			if len(c.Shards) != 1 {
				return fmt.Errorf("account %s: shard is required when more than one shard is configured", a.Name)
			}
			a.Shard = c.Shards[0].Name
		}
		if !shards[a.Shard] {
			return fmt.Errorf("account %s: unknown shard %q", a.Name, a.Shard)
		}
		if a.Password == "" {
			return fmt.Errorf("account %s: password hash is required", a.Name)
		}
		for j, addr := range a.Addresses {
			addr = strings.ToLower(addr)
			if !strings.Contains(addr, "@") {
				return fmt.Errorf("account %s: address %q has no domain", a.Name, addr)
			}
			if owner, dup := addrs[addr]; dup {
				return fmt.Errorf("address %s belongs to both %s and %s", addr, owner, a.Name)
			}
			addrs[addr] = a.Name
			a.Addresses[j] = addr
		}
	}

	taken := map[string]bool{}
	for _, su := range c.SpecialUse {
		taken[su.Name] = true
	}
	for _, v := range c.Virtual {
		if v.Name == "" || (v.Match != "all" && v.Match != "flagged") {
			return fmt.Errorf("virtual %q: name is required and match must be \"all\" or \"flagged\"", v.Name)
		}
		if strings.EqualFold(v.Name, "INBOX") || taken[v.Name] {
			return fmt.Errorf("virtual %q: INBOX, [[special_use]] and other virtual mailboxes already have that name", v.Name)
		}
		taken[v.Name] = true
	}
	return nil
}
