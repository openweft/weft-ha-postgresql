package postgres

import "testing"

// The pgintegration lane runs PostgreSQL 16, whose pages carry 0xD113; the scan
// was written against 17's 0xD116 and read every real page as invalid.
func TestValidPageMagic_SupportedMajorsOnly(t *testing.T) {
	for _, tc := range []struct {
		m    uint16
		want bool
	}{
		{0xD113, true},
		{0xD116, true},
		{0xD110, false},
		{0xD118, false},
		{0, false},
	} {
		if got := validPageMagic(tc.m); got != tc.want {
			t.Errorf("validPageMagic(%#x) = %v, want %v", tc.m, got, tc.want)
		}
	}
}
