// Package config holds the static bootstrap configuration for a
// weft-ha-postgresql agent and its validation.
package config

import (
	"fmt"
	"time"
	"unicode"
)

// Config is the static bootstrap configuration for one agent instance. In
// production it is populated from CLI flags fed by weft-network (served into
// the micro-VM alongside the Postgres data directory).
type Config struct {
	// NodeName uniquely identifies this Postgres node within the cluster.
	NodeName string
	// ClusterName groups all nodes of one logical Postgres cluster; it is the
	// key prefix under which leadership and membership live in the DCS.
	ClusterName string
	// DC is the failure domain (datacenter / cell) this node lives in. Failover
	// decisions use it so the cluster keeps a quorum spread across >=3 DCs.
	DC string
	// EtcdEndpoints lists the etcd endpoints backing the DCS.
	EtcdEndpoints []string
	// PostgresConnURI is the local libpq connection string used to manage and
	// inspect the Postgres instance.
	PostgresConnURI string
	// APIAddr is the listen address for the role API the SQL router probes.
	APIAddr string
	// MetricsAddr is the listen address for the Prometheus /metrics endpoint.
	MetricsAddr string
	// WeftEndpoint is the weft-agent gRPC endpoint the fencer dials when
	// it needs to hard-stop a peer's micro-VM. host:port form. Empty
	// disables real fencing — degrades to NoopFencer (UNSAFE in
	// production ; only useful for unit tests).
	WeftEndpoint string
	// WeftTLSCA is the PEM-encoded CA bundle used to verify the
	// weft-agent's server cert. REQUIRED for production ; absence
	// requires the operator to explicitly pass --weft-insecure (the
	// SSH-tunnel / dev case). The fencer is the load-bearing safety
	// hinge — a MITM that swallows StopVM lets an old primary keep
	// taking writes while a new one is promoted = split-brain.
	WeftTLSCA string
	// WeftTLSCert + WeftTLSKey enable mTLS so the agent verifies the
	// fencer's identity too. Optional but recommended.
	WeftTLSCert string
	WeftTLSKey  string
	// WeftTLSServerName overrides the SNI / ServerName check ; default
	// is derived from the endpoint host. Useful when the cert was
	// issued for an internal name but the dial uses an IP.
	WeftTLSServerName string
	// WeftInsecure opts out of TLS — only legitimate when the fencer
	// dials over a privileged channel (SSH local-forward, WireGuard
	// mesh interface). Logs a loud warning on every dial.
	WeftInsecure bool
	// WeftProject is the weft project hosting the Postgres micro-VMs
	// (the per-plugin install project, e.g. "data"). Used by the gRPC
	// fencer to disambiguate same-named VMs across projects.
	WeftProject string
	// EtcdSessionTTLSec is the lease TTL in seconds. Becomes the lower
	// bound on failover latency : etcd will hold a fenced primary's
	// lease for at most this long before declaring it gone.
	EtcdSessionTTLSec int
	// FenceTimeout caps how long Fence waits for a confirmed-stopped
	// state before giving up. A timeout MUST block promotion ; never
	// invent "probably-stopped".
	FenceTimeout time.Duration
	// AllowAsyncFallback opts in to writing an empty
	// synchronous_standby_names when no off-DC standby is available. Default
	// false: the primary then BLOCKS commits (Patroni strict mode) so RPO 0
	// holds. Setting it true trades RPO 0 for write availability and logs an
	// ERROR each time the fallback is taken.
	AllowAsyncFallback bool
	// DataDir is the local Postgres data directory. It is where the lineage
	// file (weft.lineage) lives and what the offline bind decision reads
	// (pg_wal, *.history, postmaster.pid). Required: with Postgres down the path
	// cannot be asked of the server, and an offline decision would fail.
	DataDir string
	// LineageRecordAlert is the store record count above which the leader logs
	// an alert (0 = the built-in default).
	LineageRecordAlert int
}

// hasControl reports whether s contains an ASCII/Unicode control character.
func hasControl(s string) bool {
	for _, r := range s {
		if unicode.IsControl(r) {
			return true
		}
	}
	return false
}

// ValidateClusterName refuses a cluster name that cannot be one etcd key
// segment of its own. The name is joined into the key paths with path.Join,
// which cleans its result: "a/../b", "b/" and "./b" would all resolve to the
// keyspace of "b", and a name of ".." segments would climb above the
// configured prefix, so two clusters would share one election, one lineage
// store and one sync key. The rule is [A-Za-z0-9._-]+ and not "." or "..":
// no "/" and no control character can occur, so the name is exactly one path
// segment, which path.Join leaves unchanged, and two different accepted names
// never share a prefix. The name is at most MaxClusterName bytes (a DNS
// name's limit): it is in every etcd key, and above about 349000 bytes the
// leadership transaction's request no longer fits etcd's request limit, so a
// bound is what keeps that, and a refusal message that echoes the name, small.
func ValidateClusterName(name string) error {
	if name == "" {
		return fmt.Errorf("cluster-name must not be empty")
	}
	if len(name) > MaxClusterName {
		return fmt.Errorf("cluster-name is %d bytes; at most %d are allowed (it is in every etcd key): %s", len(name), MaxClusterName, preview(name))
	}
	if name == "." || name == ".." {
		return fmt.Errorf("cluster-name must not be %q (a path segment that path.Join resolves)", name)
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '.', c == '_', c == '-':
		default:
			return fmt.Errorf("cluster-name %s has the character %q at byte %d; only letters, digits, '.', '_' and '-' are allowed (it is one etcd key segment)", preview(name), c, i)
		}
	}
	return nil
}

// MaxClusterName is the longest cluster name, in bytes.
const MaxClusterName = 253

// previewBytes is how much of a refused name an error message echoes.
const previewBytes = 40

// preview quotes name for a message, cut to previewBytes with "..." marking the cut.
func preview(name string) string {
	if len(name) <= previewBytes {
		return fmt.Sprintf("%q", name)
	}
	return fmt.Sprintf("%q...", name[:previewBytes])
}

// Validate reports the first problem found with c, or nil if it is usable.
func (c Config) Validate() error {
	switch {
	case c.NodeName == "":
		return fmt.Errorf("node-name must not be empty")
	case hasControl(c.NodeName):
		return fmt.Errorf("node-name must not contain control characters")
	case c.NodeName == "*":
		return fmt.Errorf("node-name must not be \"*\" (wildcard in synchronous_standby_names)")
	case ValidateClusterName(c.ClusterName) != nil:
		return ValidateClusterName(c.ClusterName)
	case c.DC == "":
		return fmt.Errorf("dc (failure domain) must not be empty")
	case len(c.EtcdEndpoints) == 0:
		return fmt.Errorf("at least one etcd endpoint is required")
	case c.PostgresConnURI == "":
		return fmt.Errorf("postgres-uri must not be empty")
	case c.APIAddr == "":
		return fmt.Errorf("api-addr must not be empty")
	case c.MetricsAddr == "":
		return fmt.Errorf("metrics-addr must not be empty")
	case c.DataDir == "":
		return fmt.Errorf("data-dir must not be empty (the lineage file and the offline promotion decision need the path while Postgres is down)")
	default:
		return nil
	}
}
