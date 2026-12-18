// Package rangecopy copies byte ranges from an asynchronous reader to a target with a bounded number of reads in flight.
package rangecopy

import (
	"errors"
	"fmt"
	"math"
	"slices"
)

const (
	// DefaultInflight is the start value of the reads in flight per disk.
	DefaultInflight = 4

	// MaxInflight is the largest accepted number of reads in flight.
	MaxInflight = 16

	// DefaultRequest is the preferred size of one read request. The nbdkit VDDK plugin manual keeps VDDK requests at
	// 2 MiB or less (blocksize filter maxdata=2M): very large requests, especially on parallel connections, can make
	// the NFC service of the ESXi host fail to allocate memory.
	DefaultRequest = 2 << 20

	// MaxRequest is the request ceiling when the server advertises no maximum.
	MaxRequest = 32 << 20

	// MaxPoolBytes is the ceiling of the slot pool of one disk, padding included.
	MaxPoolBytes = 128 << 20

	// minMemAlign is the smallest buffer address alignment that the pool uses.
	minMemAlign = 512
)

// Range is a byte range of a disk.
type Range struct {
	Offset int64
	Length int64
}

// Page is one answer of a changed-area scan: the scanned interval and the changed areas reported for it.
type Page struct {
	Start  int64
	Length int64
	Areas  []Range
}

// PagePlan is the validated and normalized copy plan of one page.
type PagePlan struct {
	// Ranges are sorted, aligned to the quantum and neither overlapping nor adjacent.
	Ranges []Range

	// ChangedBytes is the sum of the original area lengths.
	ChangedBytes int64

	// PlannedBytes is the sum of the lengths of Ranges.
	PlannedBytes int64

	// ScanStart and Next bound the part of the scan that this page advances.
	ScanStart int64
	Next      int64

	// Warnings name the accepted deviations of the page.
	Warnings []string
}

// PlanPage validates a page that was requested at cursor and returns its copy plan.
//
// It rejects a gap, a page that does not advance, a page or area outside the capacity, a non-positive length and
// an overflow. It accepts a page start below the cursor and an area outside the page interval: every byte inside
// the capacity comes from the same source, so an extra or repeated copy is correct and only costs bytes.
func PlanPage(page Page, cursor int64, capacity int64, quantum int64) (PagePlan, error) {
	if capacity <= 0 || quantum <= 0 || capacity%quantum != 0 {
		return PagePlan{}, fmt.Errorf("Invalid scan geometry: capacity %d, quantum %d", capacity, quantum)
	}

	if cursor < 0 || cursor >= capacity {
		return PagePlan{}, fmt.Errorf("Scan cursor %d is outside the capacity %d", cursor, capacity)
	}

	if page.Start < 0 || page.Length <= 0 {
		return PagePlan{}, fmt.Errorf("Invalid page: start %d, length %d", page.Start, page.Length)
	}

	if page.Start > cursor {
		return PagePlan{}, fmt.Errorf("Page starts at %d, after the requested offset %d", page.Start, cursor)
	}

	if page.Length > capacity-page.Start {
		return PagePlan{}, fmt.Errorf("Page at %d with length %d is outside the capacity %d", page.Start, page.Length, capacity)
	}

	end := page.Start + page.Length
	if end <= cursor {
		return PagePlan{}, fmt.Errorf("Page ends at %d and does not advance the requested offset %d", end, cursor)
	}

	plan := PagePlan{ScanStart: cursor, Next: end}
	if page.Start < cursor {
		plan.Warnings = append(plan.Warnings, fmt.Sprintf("page starts at %d, below the requested offset %d", page.Start, cursor))
	}

	outside := 0
	ranges := make([]Range, 0, len(page.Areas))
	for _, area := range page.Areas {
		if area.Offset < 0 || area.Length <= 0 {
			return PagePlan{}, fmt.Errorf("Invalid changed area: start %d, length %d", area.Offset, area.Length)
		}

		if area.Offset >= capacity || area.Length > capacity-area.Offset {
			return PagePlan{}, fmt.Errorf("Changed area at %d with length %d is outside the capacity %d", area.Offset, area.Length, capacity)
		}

		if area.Length > math.MaxInt64-plan.ChangedBytes {
			return PagePlan{}, errors.New("Changed areas of the page overflow the byte count")
		}

		plan.ChangedBytes += area.Length
		areaEnd := area.Offset + area.Length
		if area.Offset < page.Start || areaEnd > end {
			outside++
		}

		// Expand outward to the quantum; the capacity is a multiple of it, so the end stays inside the disk.
		start := area.Offset - area.Offset%quantum
		stop := areaEnd
		if stop%quantum != 0 {
			stop += quantum - stop%quantum
		}

		ranges = append(ranges, Range{Offset: start, Length: stop - start})
	}

	if outside > 0 {
		plan.Warnings = append(plan.Warnings, fmt.Sprintf("%d changed areas reach outside the page %d-%d", outside, page.Start, end))
	}

	plan.Ranges = mergeRanges(ranges)
	for _, r := range plan.Ranges {
		plan.PlannedBytes += r.Length
	}

	return plan, nil
}

// mergeRanges sorts the ranges and merges the overlapping and adjacent ones.
func mergeRanges(ranges []Range) []Range {
	slices.SortFunc(ranges, func(a, b Range) int {
		if a.Offset < b.Offset {
			return -1
		}

		if a.Offset > b.Offset {
			return 1
		}

		return 0
	})

	merged := ranges[:0]
	for _, r := range ranges {
		last := len(merged) - 1
		if last >= 0 && r.Offset <= merged[last].Offset+merged[last].Length {
			merged[last].Length = max(merged[last].Length, r.Offset+r.Length-merged[last].Offset)
			continue
		}

		merged = append(merged, r)
	}

	return merged
}

// Geometry is what the preflight measured on the opened source export and target descriptor.
type Geometry struct {
	// Capacity is the size of the source disk that the caller expects.
	Capacity int64

	// ExportSize is the size of the connected export.
	ExportSize int64

	// SourceMin and SourceMax are the block size constraints of the export; 0 means not advertised.
	SourceMin int64
	SourceMax int64

	// TargetSize and LogicalBlock describe the opened target device.
	TargetSize   int64
	LogicalBlock int64

	// DIOOffsetAlign and DIOMemAlign are the direct I/O alignments of the target; 0 means not reported.
	DIOOffsetAlign int64
	DIOMemAlign    int64

	// PageSize is the alignment of the pool base address.
	PageSize int64
}

// Limits are the negotiated I/O parameters of one disk copy.
type Limits struct {
	// Quantum divides every offset and length; Request is the size of a full request.
	Quantum int64
	Request int64

	// MemAlign is the address alignment of each slot; Stride is the distance between two slots.
	MemAlign int64
	Stride   int64

	// Inflight is the effective number of reads in flight; Slots is Inflight + 1.
	Inflight int
	Slots    int
}

// PoolBytes returns the size of the slot pool.
func (l Limits) PoolBytes() int64 {
	return l.Stride * int64(l.Slots)
}

// ExportSizeError reports an invalid source capacity or a different size on the connected export.
type ExportSizeError struct {
	ExportSize, Capacity int64
}

func (e *ExportSizeError) Error() string {
	if e.Capacity <= 0 {
		return fmt.Sprintf("Invalid source capacity %d", e.Capacity)
	}

	return fmt.Sprintf("Export size %d differs from the source capacity %d", e.ExportSize, e.Capacity)
}

// CheckExportSize requires the export to match the positive source capacity exactly.
func CheckExportSize(exportSize, capacity int64) error {
	if capacity <= 0 || exportSize != capacity {
		return &ExportSizeError{ExportSize: exportSize, Capacity: capacity}
	}

	return nil
}

// Negotiate derives the limits from the geometry and the wanted settings; it rejects what it cannot serve exactly.
func Negotiate(g Geometry, want Settings) (Limits, error) {
	if want.Inflight < 1 || want.Inflight > MaxInflight || want.Request < 1 {
		return Limits{}, fmt.Errorf("Invalid copy settings: %d reads in flight, request size %d", want.Inflight, want.Request)
	}

	err := CheckExportSize(g.ExportSize, g.Capacity)
	if err != nil {
		return Limits{}, err
	}

	if g.TargetSize < g.Capacity {
		return Limits{}, fmt.Errorf("Target size %d is smaller than the source capacity %d", g.TargetSize, g.Capacity)
	}

	if g.SourceMin < 0 || g.SourceMax < 0 || !powerOfTwo(g.LogicalBlock) || g.DIOOffsetAlign < 0 || g.DIOMemAlign < 0 || !powerOfTwo(g.PageSize) {
		return Limits{}, fmt.Errorf("Invalid I/O geometry: %+v", g)
	}

	ceiling := int64(MaxRequest)
	if g.SourceMax > 0 {
		ceiling = min(ceiling, g.SourceMax)
	}

	quantum := int64(1)
	for _, align := range []int64{g.SourceMin, g.LogicalBlock, g.DIOOffsetAlign} {
		if align == 0 {
			continue
		}

		// Both factors stay within the ceiling, so the multiplication cannot overflow.
		if align <= ceiling {
			quantum = quantum / gcd(quantum, align) * align
		}

		if align > ceiling || quantum > ceiling {
			return Limits{}, fmt.Errorf("I/O alignment %d does not fit the request ceiling %d", max(align, quantum), ceiling)
		}
	}

	if g.Capacity%quantum != 0 {
		return Limits{}, fmt.Errorf("Source capacity %d is not a multiple of the I/O quantum %d", g.Capacity, quantum)
	}

	// The largest multiple of the quantum within the wanted size, or one quantum when the quantum is larger.
	request := min(ceiling, want.Request) / quantum * quantum
	if request == 0 {
		request = quantum
	}

	memAlign := max(g.DIOMemAlign, minMemAlign)
	if !powerOfTwo(memAlign) || memAlign > g.PageSize {
		return Limits{}, fmt.Errorf("Buffer alignment %d is not supported with the page size %d", memAlign, g.PageSize)
	}

	// The request is at most 32 MiB and the alignment is a power of two within int64, so the stride fits; the
	// ceiling check divides, so it cannot overflow.
	stride := request
	if stride%memAlign != 0 {
		stride += memAlign - stride%memAlign
	}

	if stride > MaxPoolBytes/2 {
		return Limits{}, fmt.Errorf("Two buffers of %d bytes exceed the pool ceiling %d", stride, int64(MaxPoolBytes))
	}

	// Reduce the depth until the pool with its padding fits the ceiling.
	inflight := int(min(int64(want.Inflight), MaxPoolBytes/stride-1))

	return Limits{Quantum: quantum, Request: request, MemAlign: memAlign, Stride: stride, Inflight: inflight, Slots: inflight + 1}, nil
}

func powerOfTwo(v int64) bool {
	return v > 0 && v&(v-1) == 0
}

func gcd(a int64, b int64) int64 {
	for b != 0 {
		a, b = b, a%b
	}

	return a
}
