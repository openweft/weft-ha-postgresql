package config

import (
	"path"
	"strings"
	"testing"

	"github.com/openweft/weft-ha-postgresql/internal/fuzzcorpus"
)

// Names that alias another name's keyspace once path.Join cleans them, or that
// leave the prefix, are refused; the names the README and ordinary deployments
// use stay valid.
func TestValidateClusterName(t *testing.T) {
	refused := []string{
		"", ".", "..", "a/../b", "b/", "./b", "/b", "a/b", "../b", "b/..", "a//b",
		"a b", "a\nb", "a\x00b", "a\tb", "café", "a\\b", "a:b", "a*b", "a%2Fb", "*",
		strings.Repeat("c", MaxClusterName+1), strings.Repeat("c", 5000),
	}
	for _, n := range refused {
		if err := ValidateClusterName(n); err == nil {
			t.Errorf("ValidateClusterName(%q) = nil, want a refusal", n)
		}
	}
	accepted := []string{
		"c", "b", "tenant-acme", "Tenant_Acme", "pg.prod.eu-west", "a..b", ".hidden", "..x", "x..", "0", "a.b-c_d", strings.Repeat("c", MaxClusterName),
	}
	for _, n := range accepted {
		if err := ValidateClusterName(n); err != nil {
			t.Errorf("ValidateClusterName(%q) = %v, want nil", n, err)
		}
	}
}

// A refusal echoes at most a short prefix of the name, so a name of any length
// cannot flood a log line or a terminal; the length bound is what makes the
// worst case small, and the preview what keeps even 253 bytes out of it.
func TestClusterNameRefusalEchoesAShortPrefix(t *testing.T) {
	for _, n := range []string{
		strings.Repeat("c", 5000),
		strings.Repeat("c", 200) + "/",
		strings.Repeat("c", MaxClusterName) + "/",
	} {
		err := ValidateClusterName(n)
		if err == nil {
			t.Fatalf("ValidateClusterName(%d bytes) = nil", len(n))
		}
		if len(err.Error()) > 200 {
			t.Errorf("the refusal of a %d-byte name is %d bytes long: %.80q...", len(n), len(err.Error()), err)
		}
	}
	if err := ValidateClusterName("a/b"); err == nil || !strings.Contains(err.Error(), `"a/b"`) {
		t.Errorf("a short name is not echoed whole: %v", err)
	}
}

// The bounds are held at their literal values, not only relative to the
// constants: a MaxClusterName of 252 or 254, or a preview of 39 or 41 bytes,
// fails here.
func TestClusterNameBoundsAreExact(t *testing.T) {
	if err := ValidateClusterName(strings.Repeat("c", 253)); err != nil {
		t.Errorf("a 253-byte name (a DNS name's limit) is refused: %v", err)
	}
	if err := ValidateClusterName(strings.Repeat("c", 254)); err == nil {
		t.Error("a 254-byte name is accepted")
	}
	// The preview is the first 40 bytes, quoted, then "...": the 41st byte
	// ('d') is never echoed, and a name of exactly 40 bytes is echoed whole.
	err := ValidateClusterName(strings.Repeat("c", 40) + "d/")
	if err == nil {
		t.Fatal("a name with a '/' is accepted")
	}
	// A 41-byte preview would put the 'd' before the closing quote.
	if want := `"` + strings.Repeat("c", 40) + `"...`; !strings.Contains(err.Error(), want) {
		t.Errorf("the refusal does not echo exactly 40 bytes then \"...\": %v", err)
	}
	whole := strings.Repeat("c", 39) + "/"
	if err := ValidateClusterName(whole); err == nil || !strings.Contains(err.Error(), `"`+whole+`"`) || strings.Contains(err.Error(), `"...`) {
		t.Errorf("a 40-byte name is not echoed whole without a cut: %v", err)
	}
}

// Validate applies the rule. This test holds Validate alone: that the flags
// reach Validate is held by the CLI test in cmd/weft-ha-postgresql.
func TestValidate_ClusterNameRule(t *testing.T) {
	c := validConfig()
	c.ClusterName = "a/../b"
	if err := c.Validate(); err == nil {
		t.Fatal("Validate accepted a/../b")
	}
}

func FuzzValidateClusterName(f *testing.F) {
	fuzzcorpus.Require(f, "")
	for _, s := range []string{"c", "tenant-acme", "a/../b", "b/", "./b", "..", ".", "", "a\x00b", "a..b"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		if ValidateClusterName(s) != nil {
			return
		}
		// Accepted: the name is one path segment that path.Join leaves alone.
		got := path.Join("/p", s, "leader")
		if got != "/p/"+s+"/leader" || strings.Contains(s, "/") || s == "" || s == "." || s == ".." || len(s) > MaxClusterName {
			t.Fatalf("ValidateClusterName(%q) accepted a name that path.Join turns into %q", s, got)
		}
	})
}

func validConfig() Config {
	return Config{
		NodeName:        "pg-dc1-0",
		ClusterName:     "tenant-acme",
		DC:              "dc1",
		EtcdEndpoints:   []string{"https://etcd-dc1:2379"},
		PostgresConnURI: "postgres:///postgres",
		APIAddr:         ":8008",
		MetricsAddr:     ":9101",
		DataDir:         "/var/lib/postgresql/data",
	}
}

func TestValidate_OK(t *testing.T) {
	if err := validConfig().Validate(); err != nil {
		t.Fatalf("expected valid config, got error: %v", err)
	}
}

func TestValidate_Errors(t *testing.T) {
	cases := map[string]func(*Config){
		"missing node name":    func(c *Config) { c.NodeName = "" },
		"missing cluster":      func(c *Config) { c.ClusterName = "" },
		"missing dc":           func(c *Config) { c.DC = "" },
		"no etcd endpoints":    func(c *Config) { c.EtcdEndpoints = nil },
		"missing postgres":     func(c *Config) { c.PostgresConnURI = "" },
		"missing api addr":     func(c *Config) { c.APIAddr = "" },
		"missing metrics addr": func(c *Config) { c.MetricsAddr = "" },
		"missing data dir":     func(c *Config) { c.DataDir = "" },
		"newline in node name": func(c *Config) { c.NodeName = "pg\nx" },
		"NUL in node name":     func(c *Config) { c.NodeName = "pg\x00x" },
		"wildcard node name":   func(c *Config) { c.NodeName = "*" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			c := validConfig()
			mutate(&c)
			if err := c.Validate(); err == nil {
				t.Fatalf("expected error for %q, got nil", name)
			}
		})
	}
}
