package dcs

import (
	"strings"
	"testing"

	"github.com/openweft/weft-ha-postgresql/internal/config"
)

// Two different cluster names the config accepts never yield the same key, and
// each key holds its name as exactly one segment under the fixed prefix. The
// names are every string of up to four characters over an alphabet of the
// characters that matter to path.Join ('.', '/', '-') and two letters, so the
// aliases "a/../b" and "b", "b/" and "b", "./b" and "b" are all in the set; the
// ones the config refuses are skipped, which is what the test depends on.
func TestAcceptedClusterNamesNeverShareAKey(t *testing.T) {
	alphabet := []string{".", "/", "-", "a", "b"}
	names := []string{""}
	frontier := []string{""}
	for n := 0; n < 4; n++ {
		var next []string
		for _, p := range frontier {
			for _, c := range alphabet {
				next = append(next, p+c)
			}
		}
		names = append(names, next...)
		frontier = next
	}
	seen := map[string]string{}
	accepted := 0
	for _, name := range names {
		if config.ValidateClusterName(name) != nil {
			continue
		}
		accepted++
		d := &EtcdDCS{cluster: name}
		for _, k := range []string{d.electionPrefix(), d.membersPrefix(), d.syncKey(), d.lineagePrefix(), d.counterKey(), d.offKey(), d.recPrefix()} {
			if other, dup := seen[k]; dup && other != name {
				t.Fatalf("names %q and %q share the key %q", other, name, k)
			}
			seen[k] = name
			rest, ok := strings.CutPrefix(k, "/weft-ha-postgresql/")
			if !ok {
				t.Fatalf("name %q: key %q left the prefix", name, k)
			}
			seg, _, _ := strings.Cut(rest, "/")
			if seg != name {
				t.Fatalf("name %q: key %q holds the segment %q", name, k, seg)
			}
		}
	}
	if accepted < 100 {
		t.Fatalf("only %d names accepted: the set no longer exercises the rule", accepted)
	}
}
