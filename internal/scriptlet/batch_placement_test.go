package scriptlet

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/lxc/incus/v7/shared/scriptlet"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

const longPlacement = `
def placement(instance, batch):
    for i in range(2147483647):
        pass
`

const validPlacement = `
def placement(instance, batch):
    set_target("tgt1")
`

func runPlacement(t *testing.T, ctx context.Context, src string) (*api.Placement, error) {
	t.Helper()

	loader := scriptlet.NewLoader()
	batch := api.Batch{BatchPut: api.BatchPut{Name: "test"}}
	err := BatchPlacementSet(loader, src, batch.Name)
	require.NoError(t, err)

	return BatchPlacementRun(ctx, loader, api.Instance{}, batch, nil)
}

func setPlacementLimits(t *testing.T, steps uint64, timeout time.Duration) {
	t.Helper()

	oldSteps, oldTimeout := placementMaxSteps, placementTimeout
	t.Cleanup(func() {
		placementMaxSteps, placementTimeout = oldSteps, oldTimeout
	})

	placementMaxSteps, placementTimeout = steps, timeout
}

func TestBatchPlacementRunStepLimit(t *testing.T) {
	p, err := runPlacement(t, context.Background(), `
def placement(instance, batch):
    set_target("tgt1")
    n = 0
    for i in range(2000000):
        n += 1
`)
	require.Nil(t, p)
	require.ErrorIs(t, err, ErrPlacementLimit)
	require.NotErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "Placement scriptlet exceeded 10000000 execution steps")
}

func TestBatchPlacementRunInitStepLimit(t *testing.T) {
	p, err := runPlacement(t, context.Background(), `
def burn():
    n = 0
    for i in range(2000000):
        n += 1
    fail("init ran past budget")

result = burn()

def placement(instance, batch):
    pass
`)
	require.Nil(t, p)
	require.ErrorIs(t, err, ErrPlacementLimit)
	require.ErrorContains(t, err, "Placement scriptlet exceeded 10000000 execution steps")
}

func TestBatchPlacementRunTimeout(t *testing.T) {
	setPlacementLimits(t, math.MaxUint64, 50*time.Millisecond)

	p, err := runPlacement(t, context.Background(), longPlacement)
	require.Nil(t, p)
	require.ErrorIs(t, err, ErrPlacementLimit)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "Placement scriptlet exceeded its 50ms time limit")
}

func TestBatchPlacementRunCallerDeadline(t *testing.T) {
	setPlacementLimits(t, math.MaxUint64, 10*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	p, err := runPlacement(t, ctx, longPlacement)
	require.Nil(t, p)
	require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
	require.ErrorContains(t, err, "Starlark computation cancelled: Request finished")
	require.NotErrorIs(t, err, ErrPlacementLimit)
}

func TestBatchPlacementRunEmptyTarget(t *testing.T) {
	p, err := runPlacement(t, context.Background(), `
def placement(instance, batch):
    set_target("")
`)
	require.Nil(t, p)
	require.ErrorContains(t, err, "Failed to run: Target name is empty")
	require.NotErrorIs(t, err, ErrPlacementLimit)
}

func TestBatchPlacementRunTarget(t *testing.T) {
	p, err := runPlacement(t, context.Background(), validPlacement)
	require.NoError(t, err)
	require.NotNil(t, p)
	require.Equal(t, "tgt1", p.TargetName)
}

func TestBatchPlacementRunAlreadyCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	p, err := runPlacement(t, ctx, validPlacement)
	require.Nil(t, p)
	require.ErrorContains(t, err, "Failed initializing: Starlark computation cancelled: Request finished")
	require.NotErrorIs(t, err, ErrPlacementLimit)
}

// generatedPoolPlan is a per-VM data store plan as Aether generates it: POOLS maps the lowercase canonical UUID of an
// instance to a pool. The body turns instance.uuid into that text first, because a scriptlet gets the UUID as 16 raw
// bytes (only the field names come from the JSON tags; MM v0.7.x gave a list of 16 integers). The text is byte-exact
// (sha256 af9a3592075392201bd4f9ddb466653903ab38188f25fb2004d107067900f264, no final newline).
const generatedPoolPlan = `# Generated data store plan per VM, version 1 - do not edit
POOLS = {"12345678-1234-4234-8234-123456789abc":"b","87654321-4321-4321-8321-cba987654321":"a"}

def placement(instance, batch):
    raw = instance.uuid
    if type(raw) == "bytes":
        raw = raw.elems()
    h = "".join([("0%x" % b)[-2:] for b in raw])
    pool = POOLS.get("-".join([h[0:8], h[8:12], h[12:16], h[16:20], h[20:32]]))
    if pool == None:
        return
    for disk in instance.disks:
        if disk.supported:
            set_pool(disk.name, pool)`

// A generated plan places the supported disks of a VM in its map and nothing for any other VM. A change in how
// instance.uuid reaches a scriptlet that the plan cannot read fails here, before such plans place no disk in the field.
// A second plan maps a UUID with bytes below 0x10, so the zero padding of the conversion is checked too.
func TestBatchPlacementRunGeneratedPoolPlan(t *testing.T) {
	const paddedID = "00010203-0405-4607-8809-0a0b0c0d0e0f"
	paddedPlan := strings.Replace(generatedPoolPlan, "12345678-1234-4234-8234-123456789abc", paddedID, 1)
	disks := []api.InstancePropertiesDisk{{Name: "d0", Supported: true}, {Name: "d1"}, {Name: "d2", Supported: true}}
	for _, tc := range []struct {
		plan string
		id   string
		want map[string]string
	}{
		{generatedPoolPlan, "12345678-1234-4234-8234-123456789abc", map[string]string{"d0": "b", "d2": "b"}},
		{generatedPoolPlan, "87654321-4321-4321-8321-cba987654321", map[string]string{"d0": "a", "d2": "a"}},
		{generatedPoolPlan, "12345678-1234-4234-8234-123456789abd", nil},
		{generatedPoolPlan, "00000000-0000-4000-8000-00000000000f", nil},
		{paddedPlan, paddedID, map[string]string{"d0": "b", "d2": "b"}},
	} {
		id, want := tc.id, tc.want
		loader := scriptlet.NewLoader()
		batch := api.Batch{BatchPut: api.BatchPut{Name: "test"}}
		require.NoError(t, BatchPlacementValidate(tc.plan, batch.Name))
		require.NoError(t, BatchPlacementSet(loader, tc.plan, batch.Name))

		placement, err := BatchPlacementRun(context.Background(), loader, api.Instance{InstanceProperties: api.InstanceProperties{UUID: uuid.MustParse(id), Disks: disks}}, batch, nil)
		require.NoError(t, err, id)
		if want == nil {
			require.Empty(t, placement.StoragePools, id)
			continue
		}

		require.Equal(t, want, placement.StoragePools, id)
	}
}
