#!/bin/bash
# Run each operation only with the coordinator's go. Read docs/mmv2/RELEASE.md.
set -euo pipefail
umask 077
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin LC_ALL=C.UTF-8

fail() {
    echo "publish-release: $*" >&2
    exit 1
}

[[ "$EUID" == 0 ]] || fail "run as root"
[[ $# == 4 && ( "$1" == draft || "$1" == publish ) ]] ||
    fail "usage: $0 draft|publish <staging dir> <manifest sha256> <tag>"
action="$1"
[[ -d "$2" && ! -L "${2%/}" ]] || fail "missing or linked staging directory"
stage="$(realpath -e -- "$2")"
[[ "$3" =~ ^[0-9a-fA-F]{64}$ ]] || fail "invalid manifest digest"
digest="${3,,}"
tag="$4"
[[ "$tag" =~ ^v2\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]] || fail "type the approved v2.X.Y tag"

self="$(readlink -f -- "$0")"
config="$(dirname -- "$self")/release-repo"
IFS= read -r slug < "$config" || fail "cannot read release-repo"
[[ "$slug" =~ ^[A-Za-z0-9-]+/[A-Za-z0-9._-]+$ && "${slug#*/}" != . && "${slug#*/}" != .. ]] ||
    fail "invalid release-repo"
printf '%s\n' "$slug" | cmp -s - "$config" || fail "release-repo must contain exactly one line"
base=https://api.github.com
uploads=https://uploads.github.com
if [[ -v MMV2_RELEASE_API ]]; then
    [[ "$MMV2_RELEASE_API" =~ ^http://127\.0\.0\.1:[0-9]+$ ]] || fail "invalid MMV2_RELEASE_API"
    base="$MMV2_RELEASE_API"
    uploads="$base"
fi
api="$base/repos/$slug"
manifest=MANIFEST.json
notes=release-notes.md

# Serialize operations on this staging directory without adding a lock file to it.
exec 9< "$stage"
flock -n 9 || fail "another release operation holds $stage"
work="$(mktemp -d -- "$(dirname -- "$stage")/.publish.XXXXXXXX")"
trap 'rm -rf -- "$work"' EXIT
trap 'exit 1' HUP INT TERM
cd "$work"

# Check the entire local inventory before asking for credentials.
python3 -I - "$stage" "$digest" "$tag" "$action" "$slug" > inputs <<'PY'
import hashlib, json, re, shutil, stat, sys
from pathlib import Path

stage = Path(sys.argv[1])
digest, tag, action, slug = sys.argv[2:]
assets, proof = stage / "assets", Path(str(stage) + ".evidence")
def check(ok, message):
    if not ok:
        sys.exit("publish-release: " + message)

def unique(pairs):
    obj = dict(pairs)
    check(len(obj) == len(pairs), "duplicate JSON key")
    return obj

def inventory(folder, names, dirs=()):
    check(stat.S_ISDIR(folder.lstat().st_mode), f"expected directory: {folder}")
    check({p.name for p in folder.iterdir()} == names.union(dirs), f"unexpected or missing files in {folder}")
    for name in names:
        check(stat.S_ISREG((folder / name).lstat().st_mode), f"not a regular file: {folder / name}")

def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()

receipt = stage / "DRAFT.json"
files = {"MANIFEST.json", "release-notes.md"}
if receipt.exists():
    files.add(receipt.name)
inventory(stage, files, {"assets"})
raw = (stage / "MANIFEST.json").read_bytes()
check(hashlib.sha256(raw).hexdigest() == digest, "wrong MANIFEST.json digest")
m = json.loads(raw, object_pairs_hook=unique)
v, commit = m["version"], m["commit"]
check(re.fullmatch(r"2\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)", v) and "v" + v == m["tag"] == tag,
      "version or tag mismatch")
check(re.fullmatch("[0-9a-f]{40}", commit), "invalid commit")
check(m.get("repository") == slug, "MANIFEST.json names another repository than release-repo")
check(re.fullmatch("[0-9a-f]{64}", m["trust_digest"]), "invalid trust digest")
check(re.fullmatch(re.escape(v) + r"-rc-[0-9]{8}T[0-9]{6}Z-" + commit[:12], m["rc_id"]), "invalid RC id")
# Keep using exactly the checked inputs throughout a long upload.
Path("MANIFEST.json").write_bytes(raw)
shutil.copyfile(stage / "release-notes.md", "release-notes.md")
check(sha(Path("release-notes.md")) == m["notes_sha256"], "notes changed")

binaries = {"migration-manager." + os + "." + arch + (".exe" if os == "windows" else "")
            for os in ("linux", "macos", "windows") for arch in ("x86_64", "aarch64")}
checks = f"migration-manager_{v}_checksums.txt"
names = binaries | {"migration-manager-worker.img.gz", "ui.tar.gz", f"mmv2_{v}_install-kit.tar.gz", checks}
evidence = {b + ".txt" for b in binaries} | {"prepare-release.sh", "environment.txt", "kit.txt", "SHA256SUMS"}
check(m["assets"].keys() == names and m["evidence"].keys() == evidence, "wrong manifest inventory")
inventory(assets, names)
inventory(proof, evidence)
payloads = Path("payloads")
payloads.mkdir()
for name, item in m["assets"].items():
    path = payloads / name
    shutil.copyfile(assets / name, path)
    check(type(item["size"]) is int and path.stat().st_size == item["size"] and sha(path) == item["sha256"],
          f"asset changed: {name}")
for name, expected in m["evidence"].items():
    check(sha(proof / name) == expected, f"evidence changed: {name}")
sums = "".join(f"{m['assets'][n]['sha256']}  {n}\n" for n in sorted(names - {checks}))
check((payloads / checks).read_bytes() == sums.encode(), "wrong checksum list")

rid = 0
if receipt.name in files:
    d = json.loads(receipt.read_bytes(), object_pairs_hook=unique)
    rid = d["id"]
    check(type(rid) is int and rid > 0 and d["tag"] == tag and d["target"] == commit
          and d["manifest_sha256"] == digest, "DRAFT.json does not match this release")
else:
    check(action == "draft", "publish requires DRAFT.json")
print(commit, rid)
PY
read -r commit rid < inputs

# Neither the token nor the credential helper's diagnostics go to the terminal. A loopback test never gets the real
# token.
auth="$work/auth"
if [[ -v MMV2_RELEASE_API ]]; then
    printf 'Authorization: Bearer loopback-test\n' > "$auth"
else
    printf 'url=https://github.com/%s.git\n\n' "$slug" |
        env -i HOME=/root PATH="$PATH" GIT_TERMINAL_PROMPT=0 git credential fill 2>/dev/null |
        python3 -I -c '
import sys
values = [s[9:] for s in sys.stdin.buffer.read().split(b"\n") if s.startswith(b"password=")]
if len(values) != 1 or not values[0] or any(c < 33 or c > 126 for c in values[0]):
    sys.exit(1)
sys.stdout.buffer.write(b"Authorization: Bearer " + values[0] + b"\n")
' > "$auth" || fail "cannot obtain a GitHub credential for release-repo"
fi
chmod 0600 "$auth"

# Ignore curlrc, proxy variables and URL globbing. Never follow an API redirect.
transfer() {
    env -i PATH="$PATH" curl -q --silent --globoff --connect-timeout 30 --max-time 3600 "$@"
}

request() {
    local method="$1" url="$2" result
    shift 2
    result="$(transfer -X "$method" -H "@$auth" -D headers -o reply -w '%{http_code} %{redirect_url}' \
        "$@" -- "$url")" || fail "$method failed; reconcile any attempted write before retrying"
    status="${result%% *}"
    location="${result#* }"
}

get() {
    request GET "$api$1"
    [[ "$status" == 200 ]] || fail "GET $1 returned HTTP $status"
}

check_repo() {
    get ""
    jq -se --arg slug "$slug" '
        length == 1 and (.[0] | .full_name == $slug and .private == true and .permissions.push == true)
    ' reply >/dev/null || fail "expected the private repository $slug with push access"
}

# A failed response check can mean the write already took effect.
write_api() {
    local method="$1" url="$2" expected="$3"
    shift 3
    check_repo
    request "$method" "$url" "$@"
    [[ "$status" == "$expected" ]] || fail "$method returned HTTP $status; reconcile before retrying"
    jq -se --arg prefix "$api/releases/" --arg github "https://api.github.com/repos/$slug/releases/" \
        'length == 1 and (.[0].url | startswith($prefix) or startswith($github))' reply >/dev/null ||
        fail "unexpected write URL; the write may have succeeded; reconcile before retrying"
}

# Build page URLs locally, even when the server supplies a Link header.
pages() {
    local path="$1" list="$2" page=1 count
    : > "$list"
    while true; do
        get "$path?per_page=100&page=$page"
        count="$(jq -er 'select(type == "array") | length' reply)" || fail "invalid $path page"
        jq -c '.[]' reply >> "$list"
        if (( count < 100 )) && ! grep -Eiq '^link:.*rel="next"' headers; then
            break
        fi
        (( count > 0 )) || fail "empty $path page with a next link"
        page=$((page + 1))
    done
}

# A completed publish takes precedence over the version floor, even after a later release.
scan_releases() {
    pages /releases releases
    python3 -I - "$tag" "$rid" "$action" "$api" > state <<'PY'
import json, re, sys

tag, rid, action, api = sys.argv[1:]
def version(name):
    # Lenient on purpose: a published v2 tag of any form sets the floor; new tags are canonical (checked above).
    if re.fullmatch(r"v2\.[0-9]+\.[0-9]+", name):
        return tuple(map(int, name[1:].split(".")))
    return None

highest = None
matches = []
for line in open("releases"):
    r = json.loads(line)
    if type(r["draft"]) is not bool or type(r["id"]) is not int:
        sys.exit("publish-release: invalid release listing")
    if r["tag_name"] == tag:
        matches.append(r)
    number = version(r["tag_name"])
    if not r["draft"] and number is not None and (highest is None or number > highest):
        highest = number
for r in matches:
    if len(matches) != 1 or not int(rid) or r["id"] != int(rid) or (not r["draft"] and action != "publish"):
        url = r.get("html_url") or f"{api}/releases/{r['id']}"
        sys.exit(f"publish-release: conflicting release {url} id {r['id']}; reconcile before retrying")

if matches and not matches[0]["draft"]:
    print("published")
else:
    if highest is None and tag != "v2.0.0":
        sys.exit("publish-release: first release must be v2.0.0")
    if highest is not None and version(tag) <= highest:
        sys.exit("publish-release: tag must exceed v" + ".".join(map(str, highest)))
    print("pending")
PY
    state="$(<state)"
}

# The release with id $rid, from a new listing ("load_release listed": from the listing of the last scan_releases).
# "List releases" is the endpoint documented to show drafts (to users with push access); "Get a release" is documented
# for public releases only.
load_release() {
    if [[ "${1:-}" != listed ]]; then
        pages /releases releases
    fi
    jq -se --argjson id "$rid" '[.[] | select(.id == $id)] | if length == 1 then .[0] else error("missing") end' \
        releases > reply 2>/dev/null || fail "release $rid is not in the listing; reconcile before retrying"
}

# Peel annotated tags as well as accepting a lightweight ref to the commit.
check_tag() {
    local mode="$1" ref="/git/ref/tags/$tag" sha kind seen=" "
    request GET "$api$ref"
    if [[ "$status" == 404 ]]; then
        [[ "$mode" != required ]] || fail "published tag $tag is missing"
        return 0
    fi
    [[ "$status" == 200 ]] || fail "tag lookup returned HTTP $status"
    jq -e --arg ref "refs/tags/$tag" '.ref == $ref' reply >/dev/null || fail "unexpected tag ref"
    while true; do
        sha="$(jq -er '.object.sha' reply)" || fail "missing tag object"
        [[ "$sha" =~ ^[0-9a-f]{40}$ ]] || fail "invalid tag object id"
        [[ "$mode" != absent ]] || fail "tag exists: $api$ref id $sha; reconcile before retrying"
        kind="$(jq -er '.object.type' reply)" || fail "missing tag object type"
        case "$kind" in
            commit)
                [[ "$sha" == "$commit" ]] || fail "$tag points to $sha instead of $commit"
                return 0
                ;;
            tag)
                [[ "$seen" != *" $sha "* ]] || fail "cycle in $tag"
                seen+="$sha "
                get "/git/tags/$sha"
                jq -e --arg sha "$sha" '.sha == $sha' reply >/dev/null || fail "wrong tag object"
                ;;
            *) fail "$tag does not resolve to a commit" ;;
        esac
    done
}

check_release() {
    jq -e --argjson id "$rid" --arg tag "$tag" --arg commit "$commit" --argjson draft "$1" \
        --rawfile notes "$notes" --arg prefix "$api/releases/" '
        def text: (. // "") | gsub("\r\n"; "\n") | sub("\\s+\\z"; "");
        (.url | startswith($prefix)) and
        .id == $id and .tag_name == $tag and .target_commitish == $commit and
        .draft == $draft and .prerelease == true and (.body | text) == ($notes | text)
    ' reply >/dev/null || fail "release $rid does not match the approved release; reconcile before retrying"
}

create_draft() {
    check_tag absent
    jq -n --arg tag "$tag" --arg commit "$commit" --rawfile notes "$notes" '
        {tag_name:$tag, target_commitish:$commit, name:$tag, body:$notes, draft:true, prerelease:true}
    ' > request.json
    write_api POST "$api/releases" 201 -H 'Content-Type: application/json' --data-binary @request.json
    rid="$(jq -er '.id | select(type == "number" and . > 0 and . == floor)' reply)" ||
        fail "invalid new draft id; reconcile before retrying"
    check_release true

    # Link the complete receipt into place without replacing an existing one.
    jq -n --argjson id "$rid" --arg tag "$tag" --arg target "$commit" --arg hash "$digest" \
        '{id:$id, tag:$tag, target:$target, manifest_sha256:$hash}' > receipt
    ln -T receipt "$stage/DRAFT.json" || fail "cannot record draft $rid; reconcile before retrying"
    echo "publish-release: recorded draft $rid"
}

download() {
    local id="$1" name="$2" size="$3" hash="$4" code
    request GET "$api/releases/assets/$id" -H 'Accept: application/octet-stream'
    case "$status" in
        200)
            mv reply download
            verify_download "$name" "$size" "$hash"
            return
            ;;
        301|302|303|307|308) ;;
        *) fail "expected the asset or a redirect for $name, got HTTP $status" ;;
    esac
    [[ "$location" == https://* || ( "$base" == http://* && "$location" == "$base/"* ) ]] ||
        fail "invalid download location for $name"

    # Keep the signed URL out of argv as well. Pass only a single quoted curl config value.
    [[ "$location" != *[[:space:]]* && "$location" != *\"* && "$location" != *\\* ]] ||
        fail "malformed download location for $name"
    code="$(printf 'url = "%s"\n' "$location" | transfer -K - -o download -w '%{http_code}')" ||
        fail "cannot download $name"
    [[ "$code" == 200 ]] || fail "download of $name returned HTTP $code"
    verify_download "$name" "$size" "$hash"
}

# verify_download <name> <size> <sha256>: the file "download" is that asset.
verify_download() {
    local actual
    actual="$(sha256sum < download)"
    [[ "${actual%% *}" == "$3" && "$(stat -c %s download)" == "$2" ]] || fail "downloaded asset differs: $1"
    printf '%s  %s\n' "$3" "$1"
}

# Never infer the full inventory from the assets embedded in a release response.
check_assets() {
    pages "/releases/$rid/assets" assets
    python3 -I - "$manifest" "$1" > existing <<'PY'
import json, sys

wanted = json.load(open(sys.argv[1]))["assets"]
ids = set()
for line in open("assets"):
    a = json.loads(line)
    name, ident = a["name"], a["id"]
    if name not in wanted or type(ident) is not int or ident <= 0 or ident in ids:
        sys.exit(f"publish-release: unexpected or duplicate asset {name!r} id {ident!r}")
    item = wanted.pop(name)
    ids.add(ident)
    if a["size"] != item["size"] or a.get("state") != "uploaded":
        sys.exit(f"publish-release: wrong size or incomplete upload: {name}")
    print(ident, name, item["size"], item["sha256"])
if wanted and sys.argv[2] == "complete":
    sys.exit("publish-release: missing assets: " + ", ".join(sorted(wanted)))
with open("missing", "w") as f:
    for name in sorted(wanted):
        print(name, file=f)
PY
    local id name size hash
    while read -r id name size hash; do
        download "$id" "$name" "$size" "$hash"
    done < existing
}

upload_missing() {
    local name url size
    while IFS= read -r name; do
        load_release
        check_release true
        url="$uploads/repos/$slug/releases/$rid/assets?name=$name"
        size="$(stat -c %s "payloads/$name")"
        write_api POST "$url" 201 -H 'Content-Type: application/octet-stream' --upload-file "payloads/$name"
        jq -e --arg name "$name" --argjson size "$size" '
            .name == $name and .size == $size and .state == "uploaded"
        ' reply >/dev/null || fail "unexpected upload response for $name; reconcile before retrying"
    done < missing
}

# The asset inventory now (ids, names, sizes, states) must be the one that check_assets downloaded and verified.
same_assets() {
    pages "/releases/$rid/assets" assets
    python3 -I - <<'PY' || fail "the assets of release $rid changed during the checks; reconcile before retrying"
import json
snapshot = sorted(tuple(line.split()[:3]) for line in open("snapshot"))
now = sorted((str(a["id"]), a["name"], str(a["size"])) for a in map(json.loads, open("assets"))
             if a.get("state") == "uploaded")
count = sum(1 for _ in open("assets"))
if snapshot != now or count != len(now):
    raise SystemExit(1)
PY
}

# After the downloads of a final check, the release and its inventory must still be the verified ones.
recheck_after_downloads() {
    cp existing snapshot
    load_release
    check_release "$1"
    same_assets
}

verify_published() {
    load_release
    check_release false
    check_assets complete
    recheck_after_downloads false
    check_tag required
    echo "publish-release: verified published pre-release $tag id $rid"
}

check_repo
scan_releases
if [[ "$state" == published ]]; then
    verify_published
    exit 0
fi

if [[ "$rid" == 0 ]]; then
    create_draft
else
    load_release
    check_release true
fi
check_tag optional

if [[ "$action" == draft ]]; then
    check_assets partial
    upload_missing
    load_release
    check_release true
    check_assets complete
    recheck_after_downloads true
    check_tag optional
    echo "publish-release: verified draft $tag id $rid target $commit in $slug"
else
    check_assets complete
    cp existing snapshot
    # Repeat the release, tag and asset gates after the potentially long downloads.
    scan_releases
    if [[ "$state" != published ]]; then
        load_release listed
        check_release true
        check_tag optional
        same_assets
        write_api PATCH "$api/releases/$rid" 200 -H 'Content-Type: application/json' \
            --data-binary '{"draft":false,"prerelease":true}'
        check_release false
    fi
    verify_published
fi
