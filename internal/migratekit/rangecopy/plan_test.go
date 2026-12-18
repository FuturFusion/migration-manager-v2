package rangecopy

import (
	"errors"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPlanPageAndLimits(t *testing.T) {
	const q = 512

	pages := []struct {
		name     string
		page     Page
		cursor   int64
		capacity int64
		quantum  int64
		want     []Range
		changed  int64
		next     int64
		warnings int
		wantErr  string
	}{
		{
			name:     "unsorted adjacent duplicate and overlapping areas",
			page:     Page{Start: 0, Length: 16 * q, Areas: []Range{{8 * q, q}, {2 * q, q}, {3 * q, q}, {2 * q, q}, {8*q + 100, q}, {12*q + 1, 1}}},
			capacity: 32 * q,
			want:     []Range{{2 * q, 2 * q}, {8 * q, 2 * q}, {12 * q, q}},
			changed:  4*q + q + 1,
			next:     16 * q,
		},
		{
			// A later area inside an earlier, longer one must not shorten the merged range.
			name:     "area inside an earlier longer area",
			page:     Page{Start: 0, Length: 16 * q, Areas: []Range{{0, 10 * q}, {2 * q, q}}},
			capacity: 32 * q,
			want:     []Range{{0, 10 * q}},
			changed:  11 * q,
			next:     16 * q,
		},
		{
			name:     "empty advancing page",
			page:     Page{Start: 4 * q, Length: 4 * q},
			cursor:   4 * q,
			capacity: 8 * q,
			want:     []Range{},
			next:     8 * q,
		},
		{
			name:     "areas expand outward to a 4096 quantum and stop at the disk tail",
			page:     Page{Start: 0, Length: 8 * 4096, Areas: []Range{{4095, 2}, {8*4096 - 1, 1}}},
			capacity: 8 * 4096,
			quantum:  4096,
			want:     []Range{{0, 2 * 4096}, {7 * 4096, 4096}},
			changed:  3,
			next:     8 * 4096,
		},
		{
			// A page start below the cursor is clipped for the scan; its area below the cursor is copied again.
			name:     "page start below the cursor",
			page:     Page{Start: 6 * q, Length: 10 * q, Areas: []Range{{6 * q, q}, {9 * q, q}}},
			cursor:   8 * q,
			capacity: 32 * q,
			want:     []Range{{6 * q, q}, {9 * q, q}},
			changed:  2 * q,
			next:     16 * q,
			warnings: 1,
		},
		{
			name:     "area past the page end inside the disk",
			page:     Page{Start: 0, Length: 8 * q, Areas: []Range{{7 * q, 3 * q}}},
			capacity: 32 * q,
			want:     []Range{{7 * q, 3 * q}},
			changed:  3 * q,
			next:     8 * q,
			warnings: 1,
		},
		{
			// Two pages may report one range; nothing is subtracted, so the second page keeps all of 8-11.
			name:     "area wholly past the page end",
			page:     Page{Start: 0, Length: 8 * q, Areas: []Range{{10 * q, 2 * q}}},
			capacity: 32 * q,
			want:     []Range{{10 * q, 2 * q}},
			changed:  2 * q,
			next:     8 * q,
			warnings: 1,
		},
		{
			name:     "next page reports a part of an earlier area",
			page:     Page{Start: 8 * q, Length: 8 * q, Areas: []Range{{8 * q, 3 * q}}},
			cursor:   8 * q,
			capacity: 32 * q,
			want:     []Range{{8 * q, 3 * q}},
			changed:  3 * q,
			next:     16 * q,
		},
		{name: "gap after the cursor", page: Page{Start: 9 * q, Length: q}, cursor: 8 * q, capacity: 32 * q, wantErr: "after the requested offset"},
		{name: "page does not advance", page: Page{Start: 0, Length: 8 * q}, cursor: 8 * q, capacity: 32 * q, wantErr: "does not advance"},
		{name: "page without length", page: Page{Start: 0, Length: 0}, capacity: 32 * q, wantErr: "Invalid page"},
		{name: "page with a negative start", page: Page{Start: -q, Length: 8 * q}, capacity: 32 * q, wantErr: "Invalid page"},
		{name: "page past the capacity", page: Page{Start: 0, Length: 33 * q}, capacity: 32 * q, wantErr: "outside the capacity"},
		{name: "page length overflow", page: Page{Start: q, Length: math.MaxInt64}, cursor: q, capacity: 32 * q, wantErr: "outside the capacity"},
		{name: "area without length", page: Page{Start: 0, Length: 8 * q, Areas: []Range{{q, 0}}}, capacity: 32 * q, wantErr: "Invalid changed area"},
		{name: "area with a negative start", page: Page{Start: 0, Length: 8 * q, Areas: []Range{{-q, q}}}, capacity: 32 * q, wantErr: "Invalid changed area"},
		{name: "area past the capacity", page: Page{Start: 0, Length: 8 * q, Areas: []Range{{31 * q, 2 * q}}}, capacity: 32 * q, wantErr: "outside the capacity"},
		{name: "area length overflow", page: Page{Start: 0, Length: 8 * q, Areas: []Range{{q, math.MaxInt64}}}, capacity: 32 * q, wantErr: "outside the capacity"},
		{name: "capacity not a multiple of the quantum", page: Page{Start: 0, Length: q}, capacity: 32*q + 1, wantErr: "Invalid scan geometry"},
	}

	for _, tc := range pages {
		t.Run(tc.name, func(t *testing.T) {
			quantum := int64(q)
			if tc.quantum != 0 {
				quantum = tc.quantum
			}

			plan, err := PlanPage(tc.page, tc.cursor, tc.capacity, quantum)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.want, plan.Ranges)
			require.Equal(t, tc.changed, plan.ChangedBytes)
			require.Equal(t, tc.cursor, plan.ScanStart)
			require.Equal(t, tc.next, plan.Next)
			require.Len(t, plan.Warnings, tc.warnings)

			// No two writes of one batch overlap or touch, and every range is aligned.
			var planned, end int64
			for i, r := range plan.Ranges {
				require.True(t, i == 0 || r.Offset > end)
				require.Zero(t, r.Offset%quantum)
				require.Zero(t, r.Length%quantum)
				end = r.Offset + r.Length
				planned += r.Length
			}

			require.Equal(t, planned, plan.PlannedBytes)
		})
	}

	// The sum of the changed areas of one page must not overflow.
	huge := Page{Start: 0, Length: math.MaxInt64 - 1, Areas: []Range{{0, math.MaxInt64 - 1}, {0, math.MaxInt64 - 1}}}
	_, err := PlanPage(huge, 0, math.MaxInt64-1, 1)
	require.ErrorContains(t, err, "overflow")

	base := Geometry{Capacity: 1 << 30, ExportSize: 1 << 30, TargetSize: 1 << 30, LogicalBlock: 512, DIOOffsetAlign: 512, DIOMemAlign: 4, PageSize: 4096}
	limits := []struct {
		name    string
		change  func(*Geometry, *Settings)
		want    Limits
		wantErr string
	}{
		{name: "defaults", want: Limits{Quantum: 512, Request: 2 << 20, MemAlign: 512, Stride: 2 << 20, Inflight: 4, Slots: 5}},
		{
			name:   "4096 logical blocks without a reported direct I/O alignment",
			change: func(g *Geometry, _ *Settings) { g.LogicalBlock, g.DIOOffsetAlign, g.DIOMemAlign = 4096, 0, 4096 },
			want:   Limits{Quantum: 4096, Request: 2 << 20, MemAlign: 4096, Stride: 2 << 20, Inflight: 4, Slots: 5},
		},
		{
			name:   "server maximum below the preferred request size",
			change: func(g *Geometry, _ *Settings) { g.SourceMax = 1<<20 + 100 },
			want:   Limits{Quantum: 512, Request: 1 << 20, MemAlign: 512, Stride: 1 << 20, Inflight: 4, Slots: 5},
		},
		{
			name:   "server minimum joins the quantum",
			change: func(g *Geometry, _ *Settings) { g.SourceMin = 65536 },
			want:   Limits{Quantum: 65536, Request: 2 << 20, MemAlign: 512, Stride: 2 << 20, Inflight: 4, Slots: 5},
		},
		{
			name:   "quantum above the preferred size and within the ceiling",
			change: func(g *Geometry, _ *Settings) { g.DIOOffsetAlign = 8 << 20 },
			want:   Limits{Quantum: 8 << 20, Request: 8 << 20, MemAlign: 512, Stride: 8 << 20, Inflight: 4, Slots: 5},
		},
		{
			name: "request size is a multiple of an odd quantum and the stride is padded",
			change: func(g *Geometry, _ *Settings) {
				g.Capacity, g.ExportSize, g.SourceMin, g.DIOMemAlign = 1536000, 1536000, 3, 4096
			},
			want: Limits{Quantum: 1536, Request: 2096640, MemAlign: 4096, Stride: 2 << 20, Inflight: 4, Slots: 5},
		},
		{
			name:   "lab depth is reduced to the pool ceiling",
			change: func(_ *Geometry, s *Settings) { s.Inflight, s.Request = 16, 16<<20 },
			want:   Limits{Quantum: 512, Request: 16 << 20, MemAlign: 512, Stride: 16 << 20, Inflight: 7, Slots: 8},
		},
		{
			name:   "lab request size above the ceiling is cut to it",
			change: func(_ *Geometry, s *Settings) { s.Inflight, s.Request = 1, 64<<20 },
			want:   Limits{Quantum: 512, Request: 32 << 20, MemAlign: 512, Stride: 32 << 20, Inflight: 1, Slots: 2},
		},
		{name: "export size differs", change: func(g *Geometry, _ *Settings) { g.ExportSize-- }, wantErr: "differs from the source capacity"},
		{name: "export larger than the capacity", change: func(g *Geometry, _ *Settings) { g.ExportSize++ }, wantErr: "differs from the source capacity"},
		{name: "target too small", change: func(g *Geometry, _ *Settings) { g.TargetSize-- }, wantErr: "smaller than the source capacity"},
		{name: "quantum above the server maximum", change: func(g *Geometry, _ *Settings) { g.SourceMax = 256 }, wantErr: "does not fit the request ceiling"},
		{name: "alignment overflow", change: func(g *Geometry, _ *Settings) { g.SourceMin = math.MaxInt64 }, wantErr: "does not fit the request ceiling"},
		{name: "terminal chunk is not aligned", change: func(g *Geometry, _ *Settings) {
			g.Capacity, g.ExportSize, g.TargetSize, g.LogicalBlock = 1<<30+512, 1<<30+512, 1<<31, 4096
		}, wantErr: "not a multiple of the I/O quantum"},
		{name: "memory alignment above the page size", change: func(g *Geometry, _ *Settings) { g.DIOMemAlign = 8192 }, wantErr: "Buffer alignment"},
		{name: "stride above half the pool", change: func(g *Geometry, _ *Settings) { g.PageSize, g.DIOMemAlign = 1<<62, 1<<62 }, wantErr: "exceed the pool ceiling"},
		{name: "logical block size is no power of two", change: func(g *Geometry, _ *Settings) { g.LogicalBlock = 1000 }, wantErr: "Invalid I/O geometry"},
		{name: "depth out of range", change: func(_ *Geometry, s *Settings) { s.Inflight = 17 }, wantErr: "Invalid copy settings"},
	}

	for _, tc := range limits {
		t.Run(tc.name, func(t *testing.T) {
			g := base
			s := DefaultSettings()
			if tc.change != nil {
				tc.change(&g, &s)
			}

			got, err := Negotiate(g, s)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.want, got)
			require.LessOrEqual(t, got.PoolBytes(), int64(MaxPoolBytes))
			require.Zero(t, g.Capacity%got.Quantum)
			require.Zero(t, got.Request%got.Quantum)
		})
	}
}

func TestCheckExportSize(t *testing.T) {
	for _, capacity := range []int64{8192, 2<<40 + 512, 3<<40 + 512, 5_000_000_000_000 + 512} {
		require.NoError(t, CheckExportSize(capacity, capacity))
		for _, size := range []int64{capacity - 512, capacity + 512, capacity + 1<<32} {
			var mismatch *ExportSizeError
			require.ErrorAs(t, CheckExportSize(size, capacity), &mismatch)
			require.Equal(t, ExportSizeError{ExportSize: size, Capacity: capacity}, *mismatch)
		}
	}

	for _, capacity := range []int64{0, -512} {
		var invalid *ExportSizeError
		require.ErrorAs(t, CheckExportSize(capacity, capacity), &invalid)
		require.Equal(t, ExportSizeError{ExportSize: capacity, Capacity: capacity}, *invalid)
	}
}

func TestNegotiateExportSize(t *testing.T) {
	want := DefaultSettings()
	g := Geometry{Capacity: 8192, TargetSize: 8192, LogicalBlock: 512, PageSize: 4096}
	for _, tc := range []struct {
		size int64
		text string
	}{
		{7680, "Export size 7680 differs from the source capacity 8192"},
		{8704, "Export size 8704 differs from the source capacity 8192"},
	} {
		g.ExportSize = tc.size
		_, err := Negotiate(g, want)
		require.EqualError(t, err, tc.text)
		require.ErrorAs(t, err, new(*ExportSizeError))
	}

	g.Capacity = -512
	_, err := Negotiate(g, want)
	require.EqualError(t, err, "Invalid source capacity -512")
	require.ErrorAs(t, err, new(*ExportSizeError))

	// Invalid settings take precedence even when the source capacity is invalid.
	_, err = Negotiate(g, Settings{})
	require.ErrorContains(t, err, "Invalid copy settings")
	require.False(t, errors.As(err, new(*ExportSizeError)))

	g.Capacity, g.ExportSize = 8192, 8192
	g.TargetSize = 7680
	_, err = Negotiate(g, want)
	require.ErrorContains(t, err, "Target size")
	require.False(t, errors.As(err, new(*ExportSizeError)))

	g.TargetSize, g.DIOMemAlign = 8192, 8192
	_, err = Negotiate(g, want)
	require.ErrorContains(t, err, "Buffer alignment")
	require.False(t, errors.As(err, new(*ExportSizeError)))
}

func TestSettingsFromEnv(t *testing.T) {
	env := func(values map[string]string) func(string) string {
		return func(name string) string { return values[name] }
	}

	settings, warnings := SettingsFromEnv(env(nil))
	require.Equal(t, Settings{Inflight: 4, Request: 2 << 20}, settings)
	require.Empty(t, warnings)

	settings, warnings = SettingsFromEnv(env(map[string]string{EnvInflight: "16", EnvRequestMiB: "1"}))
	require.Equal(t, Settings{Inflight: 16, Request: 1 << 20}, settings)
	require.Empty(t, warnings)

	for _, bad := range []string{"0", "17", "-1", "4x", " 4", "1e1"} {
		settings, warnings = SettingsFromEnv(env(map[string]string{EnvInflight: bad, EnvRequestMiB: "33"}))
		require.Equal(t, DefaultSettings(), settings, bad)
		require.Len(t, warnings, 2, bad)
	}
}
