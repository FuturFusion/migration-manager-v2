package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestFstabDiagnostics(t *testing.T) {
	const secret = "p113-synthetic-password"

	var buf bytes.Buffer
	old := slog.Default()
	t.Cleanup(func() { slog.SetDefault(old) })
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))

	tests := []struct {
		name     string
		input    string
		wantErr  string
		wantLine string
	}{
		{name: "davfs userinfo", input: "https://user:" + secret + "@host/share /var/www/dav davfs defaults", wantErr: "unsupported source form"},
		{name: "sshfs userinfo", input: "user:" + secret + "@host:/x /var/x sshfs defaults", wantErr: "unsupported source form"},
		{name: "unsafe duplicate target", input: "UUID=var /var ext4 defaults\nuser:" + secret + "@host:/x /var sshfs defaults", wantErr: "unsupported source form", wantLine: "4"},
		{name: "unsafe before options", input: "https://user:" + secret + "@host/share /var davfs password=" + secret, wantErr: "unsupported source form"},
		{name: "unknown tag", input: "OTHER=" + secret + " /var ext4 defaults", wantErr: "unsupported source form"},
		{name: "relative device", input: "dev/vda2 /var ext4 defaults", wantErr: "unsupported source form"},
		{name: "password", input: "UUID=var /var ext4 password=" + secret, wantErr: "Unsupported fstab option \"password=...\""},
		{name: "ecryptfs password", input: "/dev/vda2 /var ecryptfs passphrase_passwd=" + secret, wantErr: "Unsupported fstab option \"passphrase_passwd=...\""},
		{name: "helper", input: "UUID=var /var ext4 helper=" + secret, wantErr: "Refusing fstab option \"helper=...\""},
		{name: "quoted value", input: "UUID=var /var ext4 password=\"" + secret + "\"", wantErr: "Unsupported fstab option \"password=...\""},
		{name: "control in value", input: "UUID=var /var ext4 password=" + secret + "\\011x", wantErr: "Unsupported fstab option \"password=...\""},
		{name: "bad subvol", input: "UUID=var /var btrfs subvol=../" + secret, wantErr: "Invalid btrfs subvolume selector \"subvol=...\""},
		{name: "bad subvolid", input: "UUID=var /var btrfs subvolid=" + secret, wantErr: "Invalid btrfs subvolume selector \"subvolid=...\""},
		{name: "duplicate selector", input: "UUID=var /var btrfs subvol=@,subvolid=5,password=" + secret, wantErr: "More than one btrfs subvolume selector"},
		{name: "at source option", input: "LABEL=user:" + secret + "@prod /var ext4 password=" + secret, wantErr: "Refusing fstab entry \"/etc/fstab line 3\""},
		{name: "at source duplicate", input: "UUID=var /var ext4 defaults\nLABEL=user:" + secret + "@prod /var ext4 defaults", wantErr: "Refusing fstab entry \"/etc/fstab line 4\" on line 4: \"/var\" is mounted more than once", wantLine: "4"},
		{name: "octal at source", input: "LABEL=user:" + secret + "\\100prod /var ext4 helper=" + secret, wantErr: "Refusing fstab entry \"/etc/fstab line 3\""},
		{name: "ordinary duplicate", input: "UUID=var /var ext4 defaults\nUUID=other /var ext4 defaults", wantErr: "Refusing fstab entry \"UUID=other\" on line 4: \"/var\" is mounted more than once", wantLine: "4"},
		{name: "ordinary option", input: "UUID=var /var ext4 helper=" + secret, wantErr: "Refusing fstab entry \"UUID=var\" on \"/var\" (ext4) on line 3: Refusing fstab option \"helper=...\""},
		{name: "cifs skipped", input: "//user:" + secret + "@host/share /var/cifs cifs password=" + secret},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			buf.Reset()
			mounts, err := parseFstab(strings.NewReader("# guest fstab\n\n" + tt.input + "\n"))
			if err != nil {
				slog.Error("Failed to parse fstab", slog.Any("err", err))
			}

			require.NoError(t, err)
			var entryErr error
			targets := map[string]bool{}
			for _, mnt := range mounts {
				source, kept, err := checkFstabEntry(mnt, targets[mnt["path"]])
				if err != nil {
					slog.Error("Invalid fstab entry", slog.Any("err", err))
					require.Empty(t, source)
					require.Nil(t, kept)
					entryErr = err
					break
				}

				targets[mnt["path"]] = true
			}

			if tt.wantErr == "" {
				require.Empty(t, mounts)
				require.NoError(t, entryErr)
				require.Contains(t, buf.String(), "Skipping an fstab entry without a guest block device")
			} else {
				line := tt.wantLine
				if line == "" {
					line = "3"
				}

				require.ErrorContains(t, entryErr, tt.wantErr)
				require.ErrorContains(t, entryErr, "line "+line)
				require.NotContains(t, entryErr.Error(), secret)
			}

			require.NotEmpty(t, buf.String())
			require.NotContains(t, buf.String(), secret)
		})
	}
}

func TestFstabSourceForms(t *testing.T) {
	const (
		lineSource = "/etc/fstab line 3"
		options    = "subvol=@var,compress=zstd"
	)

	tests := []struct {
		field  string
		device string
		source string
	}{
		{field: "/dev/vda2", device: "/dev/vda2", source: "/dev/vda2"},
		{field: "ID=var", device: "ID=var", source: "ID=var"},
		{field: "UUID=var", device: "UUID=var", source: "UUID=var"},
		{field: "LABEL=var", device: "LABEL=var", source: "LABEL=var"},
		{field: "PARTUUID=var", device: "PARTUUID=var", source: "PARTUUID=var"},
		{field: "PARTLABEL=var", device: "PARTLABEL=var", source: "PARTLABEL=var"},
		{field: "/dev/disk/by-label/var@prod", device: "/dev/disk/by-label/var@prod", source: lineSource},
		{field: "ID=var@prod", device: "ID=var@prod", source: lineSource},
		{field: "UUID=var@prod", device: "UUID=var@prod", source: lineSource},
		{field: "LABEL=var@prod", device: "LABEL=var@prod", source: lineSource},
		{field: "PARTUUID=var@prod", device: "PARTUUID=var@prod", source: lineSource},
		{field: "PARTLABEL=var@prod", device: "PARTLABEL=var@prod", source: lineSource},
		{field: "LABEL=var\\100prod", device: "LABEL=var@prod", source: lineSource},
		{field: "/dev/disk/by-label/var\\100prod", device: "/dev/disk/by-label/var@prod", source: lineSource},
	}

	for _, tt := range tests {
		t.Run(tt.field, func(t *testing.T) {
			mounts, err := parseFstab(strings.NewReader("# guest fstab\n\n" + tt.field + " /var btrfs " + options + "\n"))
			require.NoError(t, err)
			require.Len(t, mounts, 1)

			source, kept, err := checkFstabEntry(mounts[0], false)
			require.NoError(t, err)
			require.Equal(t, tt.source, source)
			require.Equal(t, []string{"subvol=@var"}, kept)
			require.Equal(t, map[string]string{
				"device":  tt.device,
				"path":    "/var",
				"type":    "btrfs",
				"options": options,
				"line":    "3",
			}, mounts[0])
		})
	}
}

func TestFstabLookupError(t *testing.T) {
	const secret = "p113-synthetic-password"

	var buf bytes.Buffer
	old := slog.Default()
	t.Cleanup(func() { slog.SetDefault(old) })
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))

	tests := []struct {
		name       string
		contextErr error
	}{
		{name: "active"},
		{name: "canceled", contextErr: context.Canceled},
		{name: "deadline", contextErr: context.DeadlineExceeded},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			switch tt.name {
			case "canceled":
				var cancel context.CancelCauseFunc
				ctx, cancel = context.WithCancelCause(ctx)
				cancel(errors.New("cancel cause: " + secret))
			case "deadline":
				var cancel context.CancelFunc
				ctx, cancel = context.WithDeadline(ctx, time.Time{})
				t.Cleanup(cancel)
			}

			devices := []string{"LABEL=user:" + secret + "@host", "/dev/disk/by-label/user:" + secret + "@host"}
			for _, device := range devices {
				buf.Reset()
				mounts, err := parseFstab(strings.NewReader("# guest fstab\n\n" + device + " /var ext4 defaults\n"))
				require.NoError(t, err)
				require.Len(t, mounts, 1)
				source, _, err := checkFstabEntry(mounts[0], false)
				require.NoError(t, err)
				require.Equal(t, device, mounts[0]["device"])

				rawErr := fmt.Errorf("Failed to resolve fstab source %q: synthetic resolver failure", device)
				err = fstabLookupError(ctx, mounts[0]["device"], source, rawErr)
				slog.Error("Failed to resolve fstab entry", slog.Any("err", err))

				want := "Unknown disk \"/etc/fstab line 3\""
				if tt.contextErr != nil {
					want += "\n" + tt.contextErr.Error()
					require.ErrorIs(t, err, tt.contextErr)
				}

				require.EqualError(t, err, want)
				require.NotErrorIs(t, err, rawErr)
				require.NotContains(t, err.Error(), secret)
				require.NotEmpty(t, buf.String())
				require.NotContains(t, buf.String(), secret)
			}
		})
	}

	for _, sentinel := range []error{context.DeadlineExceeded, context.Canceled} {
		t.Run("resolver "+sentinel.Error(), func(t *testing.T) {
			buf.Reset()
			// A local deadline of the resolver while the worker is live: the sentinel stays, the source text does not.
			device := "ID=user:" + secret + "@host"
			rawErr := fmt.Errorf("Failed to resolve fstab source %q: %w", device, sentinel)
			err := fstabLookupError(context.Background(), device, "/etc/fstab line 3", rawErr)
			slog.Error("Failed to resolve fstab entry", slog.Any("err", err))
			require.EqualError(t, err, "Unknown disk \"/etc/fstab line 3\"\n"+sentinel.Error())
			require.ErrorIs(t, err, sentinel)
			require.NotErrorIs(t, err, rawErr)
			require.NotContains(t, buf.String(), secret)
		})
	}

	t.Run("ordinary source keeps resolver error", func(t *testing.T) {
		buf.Reset()
		rawErr := errors.New("device not found")
		err := fstabLookupError(context.Background(), "UUID=var", "UUID=var", rawErr)
		slog.Error("Failed to resolve fstab entry", slog.Any("err", err))
		require.EqualError(t, err, "Unknown disk \"UUID=var\": device not found")
		require.ErrorIs(t, err, rawErr)
		require.NotEmpty(t, buf.String())
		require.NotContains(t, buf.String(), secret)
	})
}
