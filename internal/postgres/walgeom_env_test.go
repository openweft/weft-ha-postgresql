package postgres

import (
	"context"
	"slices"
	"testing"
)

// The pg_controldata environment is exactly LC_ALL=C plus PATH, whatever locale
// the parent runs in: a translated label or CRC warning would be read as a
// missing line or a clean file.
func TestControlCommand_EnvironmentIsExactlyLCAllCAndPath(t *testing.T) {
	defer failOnPanic(t)
	t.Setenv("LC_ALL", "fr_FR.UTF-8")
	t.Setenv("LC_MESSAGES", "fr_FR.UTF-8")
	t.Setenv("LANG", "fr_FR.UTF-8")
	t.Setenv("LANGUAGE", "fr")
	t.Setenv("PATH", "/some/bin:/other/bin")
	want := []string{"LC_ALL=C", "PATH=/some/bin:/other/bin"}
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"data", []string{"--", "/dd"}},
		{"version", []string{"--version"}},
	} {
		cmd := controlCommand(context.Background(), "pg_controldata", tc.args...)
		if !slices.Equal(cmd.Env, want) {
			t.Errorf("%s: env %q, want exactly %q", tc.name, cmd.Env, want)
		}
		if !slices.Equal(cmd.Args[1:], tc.args) {
			t.Errorf("%s: args %q, want %q", tc.name, cmd.Args[1:], tc.args)
		}
	}
}
