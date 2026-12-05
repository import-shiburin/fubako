package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestExampleLoads(t *testing.T) {
	t.Setenv("FUBAKO_RSPAMD_PASSWORD", "x")
	c, err := Load(filepath.Join("..", "..", "fubako.example.toml"))
	if err != nil {
		t.Fatal(err)
	}
	if c.Accounts[0].Shard != "main" || len(c.Virtual) != 2 || c.SpecialUse[2].ExpireDays != 30 {
		t.Fatalf("%+v", c)
	}
}

func TestVirtualNamesMustBeFree(t *testing.T) {
	for name, ok := range map[string]bool{"Virtual/Flagged": true, "inbox": false, "Junk": false, "Virtual/All": false} {
		c := Config{
			Hostname: "x", Storage: Storage{CacheDir: "/c", S3: S3{Bucket: "b"}},
			Shards:     []Shard{{Name: "main", Driver: "sqlite", Path: "/db"}},
			SpecialUse: []SpecialUse{{Name: "Junk", Use: `\Junk`}},
			Virtual:    []Virtual{{Name: "Virtual/All", Match: "all"}, {Name: name, Match: "flagged"}},
		}
		if err := c.Validate(); (err == nil) != ok {
			t.Errorf("virtual mailbox named %q: %v", name, err)
		}
	}
}

func TestUnknownKeysFail(t *testing.T) {
	p := filepath.Join(t.TempDir(), "c.toml")
	os.WriteFile(p, []byte("hostname = \"x\"\nhostnmae = \"typo\"\n"), 0o600)
	if _, err := Load(p); err == nil || !strings.Contains(err.Error(), "hostnmae") {
		t.Fatalf("got %v", err)
	}
}
