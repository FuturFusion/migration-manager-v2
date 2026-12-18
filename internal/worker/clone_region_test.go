package worker

import (
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCloneRegion(t *testing.T) {
	data, err := embeddedScripts.ReadFile("scripts/setup-root-disk-clone.sh")
	require.NoError(t, err)

	script := strings.ReplaceAll(string(data), "\r\n", "\n")
	tables := regexp.MustCompile(`(?m)^[ \t]*--table([ \t=].*)?$`).FindAllString(script, -1)
	require.Len(t, tables, 1)

	const want = `--table "0 $(blockdev --getsz "${src}") clone ${meta} ${dst} ${src} 64 1 no_hydration"`
	require.Equal(t, want, strings.TrimLeft(tables[0], " \t"))
}
