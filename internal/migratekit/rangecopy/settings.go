package rangecopy

import (
	"fmt"
	"strconv"
)

// Lab override variables; they are not a customer setting and are meant for a measurement run only.
const (
	EnvInflight   = "MMV2_LAB_COPY_INFLIGHT"
	EnvRequestMiB = "MMV2_LAB_COPY_REQUEST_MIB"
)

// Settings are the wanted values of a disk copy before the geometry rules are applied.
type Settings struct {
	Inflight int
	Request  int64
}

// DefaultSettings returns the start values.
func DefaultSettings() Settings {
	return Settings{Inflight: DefaultInflight, Request: DefaultRequest}
}

// SettingsFromEnv applies the lab override variables to the defaults; an invalid value keeps its default and gives a warning.
func SettingsFromEnv(getenv func(string) string) (Settings, []string) {
	settings := DefaultSettings()
	var warnings []string

	inflight, warning := labValue(getenv, EnvInflight, 1, MaxInflight)
	if warning != "" {
		warnings = append(warnings, warning)
	} else if inflight != 0 {
		settings.Inflight = inflight
	}

	mib, warning := labValue(getenv, EnvRequestMiB, 1, MaxRequest>>20)
	if warning != "" {
		warnings = append(warnings, warning)
	} else if mib != 0 {
		settings.Request = int64(mib) << 20
	}

	return settings, warnings
}

// labValue returns 0 for an unset variable and a warning for a value that is not an integer in [low, high].
func labValue(getenv func(string) string, name string, low int, high int) (int, string) {
	raw := getenv(name)
	if raw == "" {
		return 0, ""
	}

	value, err := strconv.Atoi(raw)
	if err != nil || value < low || value > high {
		return 0, fmt.Sprintf("%s=%q is not an integer from %d to %d, the default stays", name, raw, low, high)
	}

	return value, ""
}
