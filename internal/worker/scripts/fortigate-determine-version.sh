#!/bin/sh

# Prints the FortiOS version of the guest that is mounted read-only at the target, from the first line of its active
# configuration file. Every read stays in the guest's config directory: no link is resolved in the worker file system,
# only a regular file is read, and the parser examines at most 4096 decompressed bytes (gzip stops on the closed pipe).
# MM_TEST_ROOT is for tests only.

set -e
export LC_ALL=C

config="${MM_TEST_ROOT-}/run/mount/target/config"

# config must be a real directory. Every later path is a single name in it.
[ ! -L "${config}" ] && [ -d "${config}" ] || exit 1
cd -P "${config}" || exit 1

[ -L ./sys_global.conf.gz ] || exit 1

# Only the link text, never a resolution. The sentinel keeps trailing newlines of the link text.
target=$(readlink -n ./sys_global.conf.gz && printf '.') || exit 1
target=${target%.}
name=${target##*/}

# The active file must be a regular file in config, not a link and not a special file that could block. An empty,
# "." or ".." name is a directory here and is refused too.
payload="./${name}"
[ ! -L "${payload}" ] && [ -f "${payload}" ] || exit 1

# The first line, with its newline, must fit in 4096 decompressed bytes. A NUL byte becomes \001, so the shell cannot
# drop it silently: the version check below then refuses it in the version field.
gzip -dc < "${payload}" 2> /dev/null | head -c 4096 | tr '\000' '\001' | {
  IFS= read -r header || exit 1
  case "${header}" in
    "#config-version="*) ;;
    *) exit 1 ;;
  esac

  version=$(printf '%s\n' "${header}" | cut -d'-' -f3)
  printf '%s\n' "${version}" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+$' || exit 1
  printf '%s' "${version}"
}
