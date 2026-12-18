#!/bin/bash
# Prepare a release from a checked RC. Fetch origin first as in docs/mmv2/RELEASE.md.
set -euo pipefail
umask 077

fail() {
    echo "prepare-release: $*" >&2
    exit 1
}

[[ "$EUID" == 0 ]] || fail "run as root"
[[ $# == 3 ]] || fail "usage: $0 <rc dir> <trust digest> <staging dir>"

# Keep local Go settings, target overrides and Git replacement objects out of the build.
if [[ "${MMV2_PREPARE_PID:-}" != "$$" ]]; then
    exec /usr/bin/env -i MMV2_PREPARE_PID="$$" HOME=/root LANG=C.UTF-8 LC_ALL=C.UTF-8 TZ=UTC \
        PATH=/usr/local/go/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
        GOENV=off GOTOOLCHAIN=local GIT_OPTIONAL_LOCKS=0 GIT_NO_REPLACE_OBJECTS=1 GIT_NO_LAZY_FETCH=1 \
        /bin/bash "$0" "$@"
fi

repo=/root/mmv2
self="$(readlink -f -- "$0")"
config="$(dirname -- "$self")/release-repo"
IFS= read -r slug < "$config" || fail "cannot read release-repo"
[[ "$slug" =~ ^[A-Za-z0-9-]+/[A-Za-z0-9._-]+$ && "${slug#*/}" != . && "${slug#*/}" != .. ]] ||
    fail "invalid release-repo"
printf '%s\n' "$slug" | cmp -s - "$config" || fail "release-repo must contain exactly one line"
[[ "$(git -C "$repo" remote get-url origin)" == "https://github.com/$slug.git" ]] ||
    fail "origin does not match release-repo"

rc="$(realpath -e -- "$1")" || fail "missing RC"
[[ -d "$rc/kit" && ! -L "$rc/kit" ]] || fail "expected a kit directory"
[[ "$2" =~ ^[0-9a-fA-F]{64}$ ]] || fail "invalid trust digest"
trust="${2,,}"
[[ -n "$3" && ! -e "$3" && ! -L "${3%/}" ]] || fail "staging path exists or is empty"
stage="$(realpath -- "$3")" || fail "invalid staging path"
[[ "$stage/" != "$rc/"* && "$stage/" != "$repo/"* ]] || fail "stage outside the RC and checkout"
for path in "$stage" "$stage.evidence"; do
    [[ ! -e "$path" && ! -L "$path" ]] || fail "$path exists"
done

work="$(mktemp -d -- "$(dirname -- "$stage")/.prepare.XXXXXXXX")"
trap 'rm -rf -- "$work"' EXIT
trap 'exit 1' HUP INT TERM
kit="$work/kit"
src="$work/src"
out="$work/stage"
assets="$out/assets"
proof="$work/evidence"
mkdir "$kit" "$src" "$out" "$assets" "$proof"

# Freeze the bytes we verify so a later change to the RC cannot enter the tarball.
python3 -I - "$rc/kit" "$kit" "$trust" > "$work/facts" <<'PY'
import hashlib, json, re, shutil, stat, sys
from pathlib import Path

source, kit = map(Path, sys.argv[1:3])
def check(ok, message):
    if not ok:
        sys.exit("prepare-release: " + message)

files = {p.name: p for p in source.iterdir()}
for name, path in files.items():
    check(stat.S_ISREG(path.lstat().st_mode), f"not a regular kit file: {name!r}")
check("SHA256SUMS" in files, "missing SHA256SUMS")
sums = files.pop("SHA256SUMS")
data = sums.read_bytes()
check(hashlib.sha256(data).hexdigest() == sys.argv[3], "wrong trust digest")
(kit / "SHA256SUMS").write_bytes(data)
shutil.copymode(sums, kit / "SHA256SUMS")
expected = {}
for line in data.removesuffix(b"\n").split(b"\n"):
    match = re.fullmatch(rb"([0-9a-fA-F]{64})  ([A-Za-z0-9._-]+)", line)
    check(match, "malformed SHA256SUMS entry")
    digest, name = (s.decode("ascii") for s in match.groups())
    check(name != "." and ".." not in name and name not in expected, f"unsafe or duplicate name: {name}")
    expected[name] = digest.lower()
check(files.keys() == expected.keys(), "SHA256SUMS does not cover exactly the kit")
check({"BUILD-INFO.json", "migration-manager", "migration-manager-worker.raw.gz", "ui.tar.gz"} <= files.keys(),
      "missing release input")
for name, path in files.items():
    dest = kit / name
    shutil.copy(path, dest)
    with dest.open("rb") as f:
        check(hashlib.file_digest(f, "sha256").hexdigest() == expected[name], f"bad hash: {name}")
shutil.copymode(source, kit)

info = json.loads((kit / "BUILD-INFO.json").read_bytes())
version, commit, epoch = info["version"], info["commit"], info["source_date_epoch"]
check(re.fullmatch(r"2\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)", version), "invalid version")
check(re.fullmatch("[0-9a-f]{40}", commit), "invalid commit")
check(re.fullmatch("[0-9]+", epoch), "invalid source_date_epoch")
check(re.fullmatch(re.escape(version) + r"-rc-[0-9]{8}T[0-9]{6}Z-" + commit[:12], info["rc_id"]), "invalid RC id")
check(re.fullmatch("[0-9a-f]{40}", info["tree"]), "invalid tree")
check(re.fullmatch("[0-9a-f]{64}", info["source_archive_sha256"]), "invalid archive digest")
tools = info["toolchain"]
check(re.fullmatch(r"go[0-9.]+", tools["go"]) and tools["goexperiment"] == "nojsonv2"
      and tools["goflags"] == "-mod=readonly -trimpath", "unexpected Go pins")
print(version, commit, epoch, info["rc_id"], info["tree"], info["source_archive_sha256"], tools["go"])
PY
read -r version commit epoch rc_id tree archive_sha go_version < "$work/facts"
here="$(dirname -- "$self")"
[[ "$(git -C "$here" rev-parse --verify HEAD)" == "$commit" ]] ||
    fail "run the scripts of the RC's commit $commit (a detached worktree of it)"

# FETCH_HEAD must still be the main tip from the operator's fetch.
tip="$(git -C "$repo" rev-parse --verify refs/remotes/origin/main)"
[[ "$(git -C "$repo" rev-parse --verify FETCH_HEAD)" == "$tip" ]] || fail "fetch origin main first"
[[ "$(git -C "$repo" rev-parse --verify "$commit^{commit}")" == "$commit" ]] || fail "unknown commit"
git -C "$repo" merge-base --is-ancestor "$commit" "$tip" || fail "$commit is not in origin/main"
[[ "$(git -C "$repo" rev-parse --verify "$commit^{tree}")" == "$tree" ]] || fail "wrong tree"
[[ "$(git -C "$repo" show -s --format=%ct "$commit")" == "$epoch" ]] || fail "wrong commit time"
git -C "$repo" archive --format=tar "$commit" > "$work/src.tar"
actual="$(sha256sum < "$work/src.tar")"
[[ "${actual%% *}" == "$archive_sha" ]] || fail "wrong source archive digest"
tar -xf "$work/src.tar" -C "$src"
for f in prepare-release.sh publish-release.sh release-repo; do
    cmp -s -- "$src/scripts/release/$f" "$here/$f" || fail "run the scripts of the RC's commit: $f differs from it"
done
cd "$src"
grep -Fxq "const Version string = \"$version\"" internal/version/version.go || fail "wrong source version"

export SOURCE_DATE_EPOCH="$epoch" GOTOOLCHAIN=local GOEXPERIMENT=nojsonv2 GOFLAGS="-mod=readonly -trimpath"
export GOPROXY=off GONOPROXY=none CGO_ENABLED=0
[[ "$(go env GOVERSION)" == "$go_version" && "$(go env GOROOT)" == /usr/local/go ]] ||
    fail "need $go_version in /usr/local/go"
cp "$self" "$proof/prepare-release.sh"
{
    printf 'commit=%s\ntree=%s\nsource_archive_sha256=%s\norigin_main=%s\n' "$commit" "$tree" "$archive_sha" "$tip"
    printf 'PATH=%s\nLC_ALL=%s\nTZ=%s\nSOURCE_DATE_EPOCH=%s\n' "$PATH" "$LC_ALL" "$TZ" "$SOURCE_DATE_EPOCH"
    go env -json GOVERSION GOROOT GOENV GOTOOLCHAIN GOFLAGS GOEXPERIMENT GOPROXY GONOPROXY CGO_ENABLED
} > "$proof/environment.txt"
# Relative names keep the random work path out of the evidence.
(cd "$kit" && go version -m migration-manager) > "$proof/kit.txt"

# The only build inputs that vary are the target OS and architecture.
build_cli() {
    local os="$1" arch="$2" platform="$1" machine=x86_64 suffix="" name
    case "$os" in
        darwin) platform=macos ;;
        windows) suffix=.exe ;;
    esac
    if [[ "$arch" == arm64 ]]; then
        machine=aarch64
    fi
    name="migration-manager.$platform.$machine$suffix"
    GOOS="$os" GOARCH="$arch" go build -o "$work/$name" ./cmd/migration-manager
    if [[ "$os/$arch" == linux/amd64 ]]; then
        cmp -s "$work/$name" "$kit/migration-manager" || fail "linux/amd64 differs from the RC"
        cp "$kit/migration-manager" "$assets/$name"
    else
        mv "$work/$name" "$assets/$name"
    fi

    (cd "$assets" && go version -m "$name") > "$proof/$name.txt"
    python3 -I - "$proof/kit.txt" "$proof/$name.txt" "$os" "$arch" "$go_version" <<'PY'
import sys
from pathlib import Path

def metadata(file, os, arch):
    header, *lines = Path(file).read_text().splitlines()
    records, settings = {}, {}
    for line in lines:
        if not line.strip():
            continue
        kind, value = line.split(None, 1)
        if kind in ("path", "mod"):
            if kind in records:
                sys.exit(f"duplicate {kind} in {file}")
            records[kind] = value
        elif kind == "build":
            key, sep, val = value.partition("=")
            if not sep or key in settings or key.startswith("vcs"):
                sys.exit(f"unexpected build setting in {file}: {key}")
            settings[key] = val
    if header.rsplit(": ", 1)[-1] != sys.argv[5] or records.keys() != {"path", "mod"}:
        sys.exit(f"wrong Go version or missing module information in {file}")
    target = {"GOOS": os, "GOARCH": arch, "CGO_ENABLED": "0", "GOEXPERIMENT": "nojsonv2"}
    target.update({"GOAMD64": "v1"} if arch == "amd64" else {"GOARM64": "v8.0"})
    for key, val in target.items():
        if settings.pop(key, None) != val:
            sys.exit(f"expected {key}={val} in {file}")
    if "GOAMD64" in settings or "GOARM64" in settings:
        sys.exit(f"extra architecture setting in {file}")
    return records, settings

if metadata(sys.argv[1], "linux", "amd64") != metadata(*sys.argv[2:5]):
    sys.exit(f"Go module or build settings differ from the kit: {sys.argv[2]}")
PY
}

for os in linux darwin windows; do
    for arch in amd64 arm64; do
        build_cli "$os" "$arch"
    done
done

cp "$kit/migration-manager-worker.raw.gz" "$assets/migration-manager-worker.img.gz"
cp "$kit/ui.tar.gz" "$assets/ui.tar.gz"
bundle="mmv2_${version}_install-kit.tar.gz"
checks="migration-manager_${version}_checksums.txt"
tar --sort=name --owner=0 --group=0 --numeric-owner --mtime="@${SOURCE_DATE_EPOCH}" --format=gnu \
    -C "$work" -cf - kit/ | gzip -n -9 > "$assets/$bundle"

cat > "$out/release-notes.md" <<EOF
MMv2 $version (pre-release)

Commit: $commit
RC: $rc_id
SHA-256 of kit/SHA256SUMS (for convenience): $trust

Download all ten assets into an empty directory. Check the payloads and unpack the kit:

    sha256sum -c $checks
    tar -xzf $bundle
    sha256sum kit/SHA256SUMS

Compare the last digest with the independent posting on the release issue.
Only if it matches, run:

    (cd kit && sha256sum -c SHA256SUMS)
EOF

python3 -I - "$out" "$proof" "$checks" "$rc_id" "$trust" "$version" "$commit" "$slug" <<'PY'
import hashlib, json, sys
from pathlib import Path

stage, proof = map(Path, sys.argv[1:3])
checks, rc, trust, version, commit, slug = sys.argv[3:]
assets = stage / "assets"
def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()

def inventory():
    return {p.name: {"sha256": digest(p), "size": p.stat().st_size} for p in sorted(assets.iterdir())}

def sums(entries):
    return "".join(f"{item['sha256']}  {name}\n" for name, item in sorted(entries.items()))

entries = inventory()
if len(entries) != 9:
    sys.exit("prepare-release: expected nine payloads")
(assets / checks).write_text(sums(entries))
entries[checks] = {"sha256": digest(assets / checks), "size": (assets / checks).stat().st_size}
(proof / "SHA256SUMS").write_text(sums(entries))
manifest = {"rc_id": rc, "trust_digest": trust, "version": version, "commit": commit, "tag": "v" + version,
            "repository": slug,
            "assets": entries, "notes_sha256": digest(stage / "release-notes.md"),
            "evidence": {p.name: digest(p) for p in proof.iterdir()}}
(stage / "MANIFEST.json").write_text(json.dumps(manifest, sort_keys=True, indent=2) + "\n")
PY

cd "$work"
mv -nT "$proof" "$stage.evidence"
[[ ! -e "$proof" ]] || fail "could not install evidence"
mv -nT "$out" "$stage"
[[ ! -e "$out" ]] || fail "could not install staging"
echo "prepare-release: post the SHA-256 of MANIFEST.json on the release issue"
sha256sum "$stage/MANIFEST.json"
