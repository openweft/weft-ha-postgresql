package postgres

import "testing"

// The table holds the verified majors only, 16 and 17, each with its magic.
func TestMagicOfVersionNum_VerifiedMajorsOnly(t *testing.T) {
	defer failOnPanic(t)
	for _, tc := range []struct {
		num  uint64
		want uint16
		ok   bool
	}{
		{160000, xlogPageMagic16, true},
		{160004, xlogPageMagic16, true},
		{169999, xlogPageMagic16, true},
		{170000, xlogPageMagic, true},
		{170013, xlogPageMagic, true},
		{150013, 0, false},
		{180000, 0, false},
		{159999, 0, false},
		{90624, 0, false},
		{0, 0, false},
	} {
		got, ok := magicOfVersionNum(tc.num)
		if got != tc.want || ok != tc.ok {
			t.Errorf("magicOfVersionNum(%d) = %#x, %v; want %#x, %v", tc.num, got, ok, tc.want, tc.ok)
		}
	}
}

// A page is judged against the ONE magic of the server's major: the other
// major's magic is invalid, so a 16 page on a 17 server (and the reverse) is not
// a page.
func TestParsePageHeader_OtherMajorsMagicIsInvalid(t *testing.T) {
	defer failOnPanic(t)
	for _, tc := range []struct{ server, page uint16 }{
		{xlogPageMagic, xlogPageMagic16},
		{xlogPageMagic16, xlogPageMagic},
	} {
		g := testGeom
		g.Magic = tc.server
		pg := g
		pg.Magic = tc.page
		b := newSeg(pg, 2, 3).bytes()[:g.Blk]
		if _, ok := parsePageHeader(b, exactTLI(2), 3*g.Seg, g, true); ok {
			t.Errorf("a %#x page on a %#x server accepted", tc.page, tc.server)
		}
		good := newSeg(g, 2, 3).bytes()[:g.Blk]
		if _, ok := parsePageHeader(good, exactTLI(2), 3*g.Seg, g, true); !ok {
			t.Errorf("a %#x page on a %#x server refused", tc.server, tc.server)
		}
	}
}

// A 17 server whose pg_wal holds a segment past S with a first page of 0xD113 (a
// 16 page) finds no valid WAL past S through the scan, and the geometry is what
// fixes the magic; with a 16 server the same file is WAL and refuses.
func TestScan_CraftedOtherMajorPageIsInvalid(t *testing.T) {
	defer failOnPanic(t)
	g17, g16 := testGeom, testGeom
	g17.Magic, g16.Magic = xlogPageMagic, xlogPageMagic16
	for _, tc := range []struct {
		name         string
		server, page walGeom
		holds        bool
	}{
		{"17 server, 0xD113 page", g17, g16, false},
		{"17 server, 0xD116 page", g17, g17, true},
		{"16 server, 0xD116 page", g16, g17, false},
		{"16 server, 0xD113 page", g16, g16, true},
	} {
		dir := t.TempDir()
		writeSeg(t, dir, walFileName(tlT, segS+1, tc.page.Seg), newSeg(tc.page, tlT, segS+1).bytes())
		holds, err := scanParentWAL(dir, tlT, nil, segS*tc.server.Seg+endOff, tc.server)
		if err != nil || holds != tc.holds {
			t.Errorf("%s: holds = %v, %v; want %v", tc.name, holds, err, tc.holds)
		}
	}
}

// Each per-rule case runs on both majors: the scan reads the pages of 16 and of
// 17 alike, each against its own magic.
func TestRules_BothMajors(t *testing.T) {
	defer failOnPanic(t)
	saved := testGeom
	defer func() { testGeom = saved }()
	for _, m := range []struct {
		name  string
		magic uint16
	}{{"16", xlogPageMagic16}, {"17", xlogPageMagic}} {
		testGeom.Magic = m.magic
		for _, c := range []struct {
			name string
			f    func(*testing.T)
		}{
			{"rule2", TestRule2_WalkOfTheSwitchSegment},
			{"rule2 no file", TestRule2_NoFileAtTheSwitchSegmentAdmits},
			{"rule2 continues parent", TestRule2_AFirstPageThatContinuesTheParent},
			{"rule1", TestRule1_TimelineFilesPastTheSwitchSegment},
			{"rule0a", TestRule0a_DescendantFilesPastTheSwitchSegment},
			{"rule0b", TestRule0b_DescendantFileAtTheSwitchSegment},
			{"rule0 lineage", TestRule0_PageTimelineOutsideTheLineage},
			{"no false alarm", TestScan_NoDescendantNoFalseAlarm},
			{"cannot read", TestScan_CannotRead},
			{"offlineage", TestRule0Prime_TimelinesOutsideTheLineage},
			{"offlineage admits", TestAdmits_OffLineageSiblingRefusedWithAlert},
		} {
			t.Run("PG"+m.name+"/"+c.name, c.f)
		}
	}
}

// A zero lineage (what the controller keeps when the geometry or the major cannot
// be read: TestReadLineage_UnknownMajorAlertsAndNeverScans) admits nothing.
func TestAdmits_ZeroLineageAdmitsNothing(t *testing.T) {
	defer failOnPanic(t)
	for _, tli := range []uint32{0, 1, 2, 3} {
		if (lineage{}).admits(tli) {
			t.Errorf("a zero lineage admitted timeline %d", tli)
		}
	}
}
