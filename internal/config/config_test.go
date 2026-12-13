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
	}
	for _, n := range refused {
		if err := ValidateClusterName(n); err == nil {
			t.Errorf("ValidateClusterName(%q) = nil, want a refusal", n)
		}
	}
	accepted := []string{
		"c", "b", "tenant-acme", "Tenant_Acme", "pg.prod.eu-west", "a..b", ".hidden", "..x", "x..", "0", "a.b-c_d", strings.Repeat("c", 5000),
	}
	for _, n := range accepted {
		if err := ValidateClusterName(n); err != nil {
			t.Errorf("ValidateClusterName(%q) = %v, want nil", n, err)
		}
	}
}

// Validate applies the rule, so the refusal is reached from the flags.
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
		if got != "/p/"+s+"/leader" || strings.Contains(s, "/") || s == "" || s == "." || s == ".." {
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
