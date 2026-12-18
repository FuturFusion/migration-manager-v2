package worker

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

// guestMountFlags are set on every mount of a guest file system and checked in the mount table afterwards.
var guestMountFlags = []string{"nodev", "nosuid"}

// fstabRefused are options that change the mount operation or its source; an fstab entry with one of them is refused.
var fstabRefused = []string{
	"loop", "offset", "sizelimit", "encryption", "helper", "uhelper", "bind", "rbind", "move", "remount", "source",
	"context", "fscontext", "defcontext", "rootcontext", "dev", "suid", "journal_dev", "journal_path", "logdev", "rtdev",
	"device", "norecovery", "noload",
}

// fstabRefusedPrefixes are option families that are refused like fstabRefused.
var fstabRefusedPrefixes = []string{"make-", "x-mount.", "X-mount.", "verity."}

// fstabDropped are boot, runtime and performance options without a value that do not change what the offline
// conversion mounts.
var fstabDropped = []string{
	"defaults", "auto", "noauto", "nofail", "_netdev", "user", "users", "nouser", "owner", "group", "rw", "ro", "nodev",
	"nosuid", "exec", "noexec", "sync", "async", "dirsync", "atime", "noatime", "diratime", "nodiratime", "relatime",
	"norelatime", "strictatime", "nostrictatime", "lazytime", "nolazytime", "iversion", "noiversion", "mand", "nomand",
	"silent", "loud", "discard", "nodiscard", "barrier", "nobarrier", "acl", "noacl", "user_xattr", "nouser_xattr",
	"delalloc", "nodelalloc", "auto_da_alloc", "noauto_da_alloc", "journal_checksum", "nojournal_checksum",
	"journal_async_commit", "largeio", "nolargeio", "swalloc", "flushoncommit", "noflushoncommit", "quota", "noquota",
	"usrquota", "grpquota", "prjquota", "uquota", "gquota", "pquota", "uqnoenforce", "gqnoenforce", "pqnoenforce",
	"qnoenforce", "quotaon", "quotaoff", "compress", "compress-force", "nocompress", "space_cache", "nospace_cache",
	"clear_cache", "ssd", "nossd", "ssd_spread", "nossd_spread", "autodefrag", "noautodefrag", "inode32", "inode64",
	"flush",
}

// fstabDroppedValues are the options of the same kind that take a value ("<name>=<value>").
var fstabDroppedValues = []string{
	"errors", "commit", "barrier", "data", "discard", "auto_da_alloc", "thread_pool", "usrjquota", "grpjquota", "jqfmt",
	"compress", "compress-force", "space_cache", "allocsize", "logbufs", "logbsize", "comment",
}

// fstabDroppedPrefixes are option families that are dropped like fstabDropped.
var fstabDroppedPrefixes = []string{"x-systemd.", "x-gvfs-", "x-initrd."}

var (
	fatCharset = regexp.MustCompile(`^[a-z0-9_-]+$`)
	digits     = regexp.MustCompile(`^[0-9]+$`)
	octal      = regexp.MustCompile(`^[0-7]+$`)
)

// fstabMountOptions returns the options of an fstab entry that the conversion keeps, for its file system type. It
// refuses an option that changes the mount operation or its source, and every option it does not know.
func fstabMountOptions(fsType string, options string) ([]string, error) {
	if options == "" {
		return nil, nil
	}

	var kept []string
	selectors := 0
	for _, option := range strings.Split(options, ",") {
		name, value, hasValue := strings.Cut(option, "=")
		optionName := name
		if hasValue {
			optionName += "=..."
		}

		switch {
		case option == "" || strings.ContainsAny(option, `"'`) || strings.ContainsFunc(option, isControl):
			return nil, fmt.Errorf("Unsupported fstab option %q", optionName)
		case slices.Contains(fstabRefused, name) || hasAnyPrefix(name, fstabRefusedPrefixes):
			return nil, fmt.Errorf("Refusing fstab option %q", optionName)
		case fsType == "btrfs" && (name == "subvol" || name == "subvolid"):
			err := validateBTRFSSelector(option)
			if err != nil {
				return nil, fmt.Errorf("Invalid btrfs subvolume selector %q", name+"=...")
			}

			selectors++
			if selectors > 1 {
				return nil, fmt.Errorf("More than one btrfs subvolume selector")
			}

			kept = append(kept, option)
		case fsType == "xfs" && option == "nouuid":
			kept = append(kept, option)
		case (fsType == "vfat" || fsType == "msdos") && fatOptionValid(name, value, hasValue):
			kept = append(kept, option)
		case hasAnyPrefix(name, fstabDroppedPrefixes):
			continue
		case !hasValue && slices.Contains(fstabDropped, name):
			continue
		case hasValue && value != "" && slices.Contains(fstabDroppedValues, name):
			continue
		default:
			return nil, fmt.Errorf("Unsupported fstab option %q", optionName)
		}
	}

	return kept, nil
}

// fatOptionValid reports whether a vfat option is kept: ownership, masks and name handling, with checked values.
func fatOptionValid(name string, value string, hasValue bool) bool {
	switch name {
	case "uid", "gid":
		if !hasValue || !digits.MatchString(value) {
			return false
		}

		_, err := strconv.ParseUint(value, 10, 32)
		return err == nil
	case "umask", "fmask", "dmask":
		if !hasValue || !octal.MatchString(value) {
			return false
		}

		_, err := strconv.ParseUint(value, 8, 32)
		return err == nil
	case "codepage":
		if !hasValue || !digits.MatchString(value) {
			return false
		}

		_, err := strconv.ParseUint(value, 10, 32)
		return err == nil
	case "iocharset":
		return hasValue && fatCharset.MatchString(value)
	case "utf8":
		return !hasValue
	case "shortname":
		return hasValue && slices.Contains([]string{"lower", "win95", "winnt", "mixed"}, value)
	}

	return false
}

// validateBTRFSSelector checks one btrfs subvolume selector, subvol=<path> or subvolid=<number>, before any mount
// uses it: guest metadata and guest fstab values become mount arguments here.
func validateBTRFSSelector(selector string) error {
	name, value, ok := strings.Cut(selector, "=")
	switch {
	case !ok:
	case name == "subvolid":
		id, err := strconv.ParseUint(value, 10, 64)
		if err == nil && id > 0 && digits.MatchString(value) {
			return nil
		}

	case name == "subvol":
		if value == "/" {
			return nil
		}

		// A name may hold spaces and any other character except the ones that change the option list or the path.
		bad := strings.ContainsAny(value, ",\"'\\") || strings.ContainsFunc(value, isControl)
		if !bad && !slices.ContainsFunc(strings.Split(strings.TrimPrefix(value, "/"), "/"), func(part string) bool {
			return part == "" || part == "." || part == ".."
		}) {
			return nil
		}
	}

	return fmt.Errorf("Invalid btrfs subvolume selector %q", selector)
}

// checkSelectorOptions checks the -o argument of a discovery mount or of a selected root: none, or one btrfs selector.
func checkSelectorOptions(options []string) error {
	if len(options) > 0 && (len(options) != 2 || options[0] != "-o" || validateBTRFSSelector(options[1]) != nil) {
		return fmt.Errorf("Invalid discovery mount options %q", options)
	}

	return nil
}

// guestMountOptions returns the -o argument for a guest file system mount: the kept options, then the extra and the
// mandatory flags last, so that no earlier option can undo them.
func guestMountOptions(kept []string, extra ...string) []string {
	all := slices.Concat(kept, extra, guestMountFlags)
	return []string{"-o", strings.Join(all, ",")}
}

func hasAnyPrefix(value string, prefixes []string) bool {
	return slices.ContainsFunc(prefixes, func(prefix string) bool { return strings.HasPrefix(value, prefix) })
}

// isControl reports a C0 or C1 control character, or DEL.
func isControl(r rune) bool {
	return unicode.IsControl(r)
}
