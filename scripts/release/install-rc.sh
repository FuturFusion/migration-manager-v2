#!/bin/bash
# Installs, upgrades, rolls back or removes a Migration Manager release candidate; read INSTALL.md first.
set -euo pipefail
export PATH=/usr/sbin:/usr/bin:/sbin:/bin LC_ALL=C.UTF-8
umask 077

fail() {
    echo "install-rc: $*" >&2
    exit 1
}

[[ "$EUID" == 0 ]] || fail "run as root"
action="${1:-}"
required=""
drain="override-drain"
optional=""
case "$action" in
    install) required="digest address worker-endpoint client-cert client-sha256" ;;
    upgrade) required="digest"; optional="$drain" ;;
    rollback) required="backup accept-data-loss"; optional="$drain" ;;
    trust) required="client-cert client-sha256" ;;
    uninstall) optional="purge $drain" ;;
    status) ;;
    *) fail "expected install, upgrade, rollback, trust, uninstall or status" ;;
esac
shift

args=()
seen=" "
while (( $# )); do
    key="${1#--}"
    [[ "$1" =~ ^--[a-z][a-z0-9-]*$ && " $required $optional " == *" $key "* ]] ||
        fail "unexpected argument $1"
    [[ "$seen" != *" $key "* ]] || fail "duplicate $1"
    seen+="$key "
    shift
    case "$key" in
        purge|accept-data-loss) args+=("$key" yes) ;;
        *)
            [[ "${1:-}" =~ [^[:space:]] && "${1:-}" != -* ]] || fail "missing value for --$key"
            args+=("$key" "$1")
            shift
            ;;
    esac
done
read -r -a names <<< "$required"
for key in "${names[@]}"; do
    [[ "$seen" == *" $key "* ]] || fail "missing --$key"
done

self="$(readlink -f -- "$0")" || fail "cannot locate the installer"
kit="$(dirname -- "$self")"
command -v python3 >/dev/null || fail "python3 is required"
if [[ "$action" != status ]]; then
    command -v flock >/dev/null || fail "flock is required"
    exec 9>>/run/lock/mmv2-install.lock || fail "cannot open the installer lock"
    flock -n 9 || fail "another installer holds /run/lock/mmv2-install.lock"
fi
if [[ "$action" == install ]]; then
    # shellcheck source=/dev/null
    . /etc/os-release || fail "cannot identify the OS"
    [[ "${ID:-}" == debian && "${VERSION_ID:-}" == 13 && "$(dpkg --print-architecture)" == amd64 ]] ||
        fail "Debian 13 amd64 is required"
    [[ "$(< /proc/1/comm)" == systemd ]] || fail "systemd must be PID 1"
    [[ ! -v MIGRATION_MANAGER_DIR ]] || fail "unset MIGRATION_MANAGER_DIR"
    for tool in systemctl timedatectl ip ss sha256sum gzip tar curl openssl apt-get ldd; do
        command -v "$tool" >/dev/null || fail "missing $tool"
    done
    [[ "$(timedatectl show -p NTPSynchronized --value)" == yes ]] || fail "synchronize the clock with NTP"
fi

# Keep descriptor 9 across exec. All persistent records are JSON.
exec python3 -IB - "$kit" "$action" "${args[@]}" <<'PY'
import collections
import datetime
import gzip
import hashlib
import ipaddress
import json
import os
import re
import shutil
import socket
import ssl
import stat
import subprocess
import sys
import tarfile
import time
from pathlib import Path
from urllib.parse import urlsplit

source = Path(sys.argv[1])
action = sys.argv[2]
args = dict(zip(sys.argv[3::2], sys.argv[4::2]))
state = Path("/var/lib/mmv2-install")
kits = state / "kits"
backups = state / "backups"
installed = state / "installed.json"
pending = state / "pending"
var = Path("/var/lib/migration-manager")
sock = Path("/run/migration-manager/unix.socket")
unit = Path("/etc/systemd/system/migration-manager.service")
lib = Path("/usr/lib/migration-manager")
ui = Path("/usr/share/migration-manager/ui")
doc = Path("/usr/share/doc/migration-manager")
cache = Path("/var/cache/migration-manager")
daemon = "migration-managerd"
cli = "migration-manager"
worker = "migration-manager-worker"
image = worker + ".raw.gz"
info = "BUILD-INFO.json"
sums = "SHA256SUMS"
sboms = ("sbom.spdx.json", "openvddk-0.7.6.spdx.json")
plain = {Path("/usr/bin") / daemon: daemon, Path("/usr/bin") / cli: cli,
         lib / worker: worker, lib / info: info}
fixed = [*plain, ui, doc, unit]
service = b"""[Unit]
Description=Migration Manager (MMv2)
Wants=network-online.target
After=network-online.target
StartLimitIntervalSec=60s
StartLimitBurst=5

[Service]
Type=simple
User=root
ExecStart=/usr/bin/migration-managerd --verbose --logfile ""
Restart=on-failure
RestartSec=5s
LimitNOFILE=65536
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
"""


def require(ok, message):
    if not ok:
        raise ValueError(message)


def run(*cmd, data=None, cwd=None, limit=None):
    p = subprocess.run(cmd, input=data, stdin=None if data is not None else subprocess.DEVNULL,
                       stdout=subprocess.PIPE, stderr=subprocess.PIPE, cwd=cwd, timeout=limit,
                       pass_fds=() if action == "status" else (9,))
    if p.returncode:
        detail = (p.stderr or p.stdout).decode(errors="replace").strip()
        raise RuntimeError(f"{cmd[0]} {cmd[1]} failed ({p.returncode}) {detail}")
    return p.stdout


def digest(data):
    return hashlib.sha256(data).hexdigest()


def sha(path):
    require(path.is_file() and not path.is_symlink(), f"expected regular file {path}")
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def encode(value):
    return json.dumps(value, sort_keys=True).encode() + b"\n"


def read(path):
    return json.loads(path.read_bytes())


def stamp():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")


trusted_state = False


def log(event, **details):
    if not trusted_state:
        return
    actor = os.getenv("SUDO_USER") or os.getenv("USER") or "root"
    with (state / "journal.log").open("ab") as f:
        f.write(encode(dict(time=stamp(), user=actor, command=action, event=event, **details)))


def save(path, value):
    tmp = path.with_suffix(".new")
    tmp.write_bytes(encode(value))
    tmp.chmod(0o600)
    os.sync()
    tmp.replace(path)
    os.sync()


def remove(path):
    if path.is_dir() and not path.is_symlink():
        shutil.rmtree(path)
    else:
        path.unlink(missing_ok=True)


def stage(path):
    tmp = path.with_name(".mmv2-" + path.name)
    remove(tmp)
    return tmp


def publish(tmp, path):
    if tmp.is_dir():
        remove(path)
    tmp.replace(path)


def raw_image(version):
    return cache / f"worker-x86_64-v{version}.img"


def raw_images(staged=False):
    # The installer owns these names in the cache: published worker images and their staging siblings.
    prefix = r"\.mmv2-" if staged else ""
    pattern = prefix + r"worker-x86_64-v[0-9]+\.[0-9]+\.[0-9]+\.img"
    try:
        names = list(cache.iterdir())
    except FileNotFoundError:
        return []
    return sorted(p for p in names if re.fullmatch(pattern, p.name))


def drop_other_images(keep):
    for path in raw_images():
        if path != keep:
            path.unlink(missing_ok=True)


def version_key(version):
    return tuple(int(part) for part in version.split("."))


def unstage():
    for path in fixed:
        stage(path)
    for path in raw_images(staged=True):
        path.unlink(missing_ok=True)


def check_tree(path, expected):
    require(path.is_dir() and not path.is_symlink(), f"missing directory {path}")
    found = {}
    for item in path.rglob("*"):
        require(not item.is_symlink(), f"link in {path}")
        if not item.is_dir():
            found[str(item.relative_to(path))] = (item.stat().st_size, sha(item))
    require(found == expected, f"inventory mismatch in {path}")


def inventory(rows):
    files = {row["path"]: (int(row["size"]), row["sha256"]) for row in rows}
    require(len(files) == len(rows), "duplicate inventory path")
    return files


def archives(root):
    sizes = {}
    notices = {}
    for name in ("ui.tar.gz", "notices.tar.gz"):
        run("gzip", "-t", root / name)
        seen = set()
        sizes[name] = 0
        with tarfile.open(root / name, "r:gz") as archive:
            for m in archive:
                path = Path(m.name)
                require(not path.is_absolute() and ".." not in path.parts and path not in seen
                        and (m.isdir() or m.isreg()), f"unsafe or duplicate {name} member {m.name!r}")
                seen.add(path)
                sizes[name] += m.size + 4096
                if name == "notices.tar.gz":
                    require(path.parts[:1] == ("notices",) or (path == Path(".") and m.isdir()),
                            f"unexpected notice path {path}")
                    if m.isreg():
                        with archive.extractfile(m) as f:
                            notices[str(path)] = (m.size, hashlib.file_digest(f, "sha256").hexdigest())
    return sizes, notices


def protected(path, ancestors=False):
    if ancestors:
        require(path.is_absolute(), f"{path} must be an absolute path")
        for parent in reversed(path.parents):
            s = parent.lstat()
            require(stat.S_ISDIR(s.st_mode) and s.st_uid == 0 and (not s.st_mode & 0o022 or s.st_mode & 0o1000),
                    f"{parent} must be a root-owned directory, protected against changes by others")
    s = path.lstat()
    require(not path.is_symlink() and s.st_uid == 0 and not s.st_mode & 0o022,
            f"{path} must be root-owned and protected against writes by others")


class Kit:
    def __init__(self, root, anchor):
        self.root = root
        self.anchor = anchor
        protected(root, ancestors=True)
        require(sha(root / sums) == anchor, "wrong SHA256SUMS digest")
        expected = {daemon, cli, worker, image, *sboms, "worker.manifest.json", "ui.tar.gz",
                    "ui-files.json", "notices.tar.gz", "install-rc.sh", "INSTALL.md"}
        require({p.name for p in root.iterdir()} == expected | {sums, info}, "unexpected kit file set")
        for p in root.iterdir():
            protected(p)
            require(p.is_file(), f"invalid kit file {p}")
        lines = (root / sums).read_text().splitlines()
        names = sorted(expected | {info})
        require(len(lines) == len(names) and all(re.fullmatch("[0-9a-f]{64}  " + re.escape(n), line)
                for n, line in zip(names, lines)), "invalid SHA256SUMS inventory")
        run("sha256sum", "-c", "--strict", "--quiet", sums, cwd=root)
        build = read(root / info)
        self.id = build["rc_id"]
        self.commit = build["commit"]
        self.version = build["version"]
        require((self.version == "0.8.4" or re.fullmatch(r"2\.[0-9]+\.[0-9]+", self.version))
                and re.fullmatch("[0-9a-f]{40}", self.commit)
                and re.fullmatch(re.escape(self.version) + r"-rc-[0-9]{8}T[0-9]{6}Z-" + self.commit[:12], self.id),
                "unexpected release identity or version")
        self.raw = raw_image(self.version)
        self.targets = [*plain, self.raw, ui, doc, unit]
        self.host = build["install_host"]
        self.volume = build["worker"]["volume"]
        self.size = int(build["worker"]["raw_size"])
        self.hash = build["worker"]["raw_sha256"]
        require(self.size > 0 and self.volume, "invalid worker metadata")
        self.files = inventory(build["kit_files"])
        require(self.files.keys() == expected, "BUILD-INFO file set mismatch")
        self.files[info] = ((root / info).stat().st_size, sha(root / info))
        for name, line in zip(names, lines):
            require(self.files[name] == ((root / name).stat().st_size, line[:64]), f"bad inventory for {name}")
        self.expanded, self.docs = archives(root)
        self.docs.update({name: self.files[name] for name in sboms})
        self.web = inventory(read(root / "ui-files.json"))

    def unpack(self, output=None):
        total = 0
        h = hashlib.sha256()
        with gzip.open(self.root / image) as f:
            while chunk := f.read(1024 * 1024):
                total += len(chunk)
                require(total <= self.size, "worker exceeds raw_size")
                h.update(chunk)
                if output:
                    output.write(chunk)
        require(total == self.size and h.hexdigest() == self.hash, "worker size or hash mismatch")

    def retain(self):
        dest = kits / self.id
        if not dest.exists():
            tmp = stage(dest)
            shutil.copytree(self.root, tmp)
            tmp.chmod(0o700)
            Kit(tmp, self.anchor)
            os.sync()
            tmp.rename(dest)
            os.sync()
        else:
            Kit(dest, self.anchor)
        self.root = dest

    def check(self, prefix=Path("/")):
        for path, name in plain.items():
            target = prefix / path.relative_to("/")
            require(sha(target) == self.files[name][1], f"installed hash mismatch for {target}")
        require(sha(prefix / self.raw.relative_to("/")) == self.hash, "installed worker hash mismatch")
        check_tree(prefix / ui.relative_to("/"), self.web)
        check_tree(prefix / doc.relative_to("/"), self.docs)
        require((prefix / unit.relative_to("/")).read_bytes() == service, "unit mismatch")

    def deploy(self):
        self.retain()
        for path in self.targets:
            path.parent.mkdir(parents=True, exist_ok=True, mode=0o755)
            tmp = stage(path)
            if path in plain:
                shutil.copyfile(self.root / plain[path], tmp)
            elif path == unit:
                tmp.write_bytes(service)
            elif path == self.raw:
                with tmp.open("wb") as f:
                    self.unpack(f)
                require(sha(tmp) == self.hash, "staged worker hash mismatch")
            else:
                tmp.mkdir()
                name = "ui.tar.gz" if path == ui else "notices.tar.gz"
                with tarfile.open(self.root / name, "r:gz") as archive:
                    archive.extractall(tmp, filter="data")
                if path == doc:
                    for name in sboms:
                        shutil.copyfile(self.root / name, tmp / name)
                check_tree(tmp, self.web if path == ui else self.docs)
            tmp.chmod(0o755 if path in (ui, doc) or plain.get(path) in (daemon, cli, worker) else 0o644)
            publish(tmp, path)
        self.check()


def retained(record):
    root = kits / record["rc_id"]
    require(root.parent == kits, "invalid retained kit path")
    k = Kit(root, record["digest"])
    require((k.id, k.commit, k.volume) == (record["rc_id"], record["commit"], record["worker"]["volume"]),
            "installed record differs from retained kit")
    return k


def libraries(k):
    binary = k.root / daemon
    links = run("ldd", binary).decode()
    require("not found" not in links, f"missing daemon dependency\n{links}")
    for soname, key in (("libnbd.so.0", "min_libnbd_symbol"), ("libc.so.6", "min_glibc_symbol")):
        match = re.search(re.escape(soname) + r" => (/\S+)", links)
        require(match, f"ldd did not resolve {soname}")
        defs = run("objdump", "-p", match[1]).decode().partition("Version definitions:")[2]
        symbol = k.host[key]
        require(symbol in defs.partition("Version References:")[0].split(), f"{soname} lacks {symbol}")
    require(run(binary, "--version").strip() == k.version.encode(), "wrong daemon version")


def footprint(path):
    if not path.exists():
        return 0
    return path.stat().st_size + 4096 + sum(p.lstat().st_size + 4096 for p in path.rglob("*"))


def capacity(k, recovery=None, restore=None):
    need = collections.Counter()
    volumes = {}
    reserve = set()

    def add(path, amount, margin=False):
        while not path.exists():
            path = path.parent
        dev = path.stat().st_dev
        volumes[dev] = path
        need[dev] += amount
        if margin:
            reserve.add(dev)

    add(Path("/var/cache"), 0, True)
    add(Path("/var/lib"), 0, True)
    add(cache, 2 * k.size, True)
    add(var, 0, True)
    if restore is None and not (kits / k.id).exists():
        add(kits, footprint(k.root))
    for path, name in plain.items():
        add(path.parent, 2 * k.files[name][0])
    add(ui.parent, 2 * k.expanded["ui.tar.gz"])
    add(doc.parent, 2 * (k.expanded["notices.tar.gz"] + sum(k.files[n][0] for n in sboms)))
    add(unit.parent, 8192)
    if recovery:
        add(recovery, footprint(var) + sum(footprint(p) for p in [*fixed, *raw_images()]) + 1024 * 1024)
    if restore:
        add(var.parent, (restore / "vardir.tar").stat().st_size)
        add(state, (restore / "files.tar").stat().st_size)
    for dev, path in volumes.items():
        total = need[dev] + (5 * 1024**3 if dev in reserve else 0)
        free = shutil.disk_usage(path).free
        require(free >= total, f"{path} needs {total} free bytes including reserve, has {free}")


def fingerprint(pem):
    return digest(run("openssl", "x509", "-outform", "DER", "-in", pem))


def address(text):
    m = re.fullmatch(r"(\[[0-9a-fA-F:.]+\]|[0-9.]+)(?::([0-9]+))?", text)
    require(m, "use IP[:PORT] or [IPv6]:PORT")
    host, port = m.groups()
    ip = ipaddress.ip_address(host.strip("[]"))
    require((ip.version == 6 and host.startswith("[") and port and "%" not in host)
            or (ip.version == 4 and "[" not in host), "use IPv4[:PORT] or [IPv6]:PORT")
    require(not (ip.is_unspecified or ip.is_loopback or ip.is_link_local or ip.is_multicast
                 or ip.is_reserved or getattr(ip, "ipv4_mapped", None)), "expected a unicast IP")
    port = int(port or 6443)
    require(1 <= port <= 65535, "invalid port")
    return str(ip), port


def bind(host, port):
    return f"[{host}]:{port}" if ":" in host else f"{host}:{port}"


def normalize():
    for name in ("digest", "client-sha256"):
        if name in args:
            value = args[name].lower()
            if name == "client-sha256" and re.fullmatch("([0-9a-f]{2}:){31}[0-9a-f]{2}", value):
                value = value.replace(":", "")
            require(re.fullmatch("[0-9a-f]{64}", value), f"invalid --{name}")
            args[name] = value
    for name in ("client-cert", "backup"):
        if name in args:
            args[name] = str(Path(args[name]).resolve())
    if action == "install":
        args["address"] = bind(*address(args["address"]))
    return digest(encode(args))


def preflight(repeat):
    host, port = address(args["address"])
    interfaces = json.loads(run("ip", "-j", "address", "show"))
    require(any(entry["local"] == host for dev in interfaces for entry in dev["addr_info"]),
            f"{host} is not local")
    if not (repeat and running()):
        require(not run("ss", "-H", "-ltn", f"sport = :{port}").strip(), f"port {port} is busy")
        with socket.socket(socket.AF_INET6 if ":" in host else socket.AF_INET) as s:
            s.bind((host, port))
    endpoint = args["worker-endpoint"]
    url = urlsplit(endpoint)
    require(url.scheme == "https" and url.hostname and url.username is None and url.port != 0
            and not re.search(r"\s", endpoint), "invalid HTTPS worker endpoint")


def api(path="", body=None, limit=8):
    cmd = ["curl", "-q", "-fsS", "--noproxy", "*", "--unix-socket", sock, "--max-time", str(limit),
           "-w", "\n%{http_code}", "http://localhost/1.0" + path]
    if body is not None:
        cmd.extend(["-X", "PUT", "-H", "Content-Type: application/json", "--data-binary", "@-"])
    result, code = run(*cmd, data=None if body is None else encode(body)).rsplit(b"\n", 1)
    reply = json.loads(result)
    require(code == b"200" and reply["type"] == "sync" and reply["status_code"] == 200,
            f"API /1.0{path} failed")
    return reply["metadata"]


security = "/system/security"
network = "/system/network"
system_settings = "/system/settings"
trusted = "trusted_tls_client_cert_fingerprints"


def update(path, changes):
    data = api(path)
    if path == security:
        current = data.get(trusted) or []
        require(isinstance(current, list), "invalid trust list")
        fp = args["client-sha256"]
        changes = {trusted: current if fp in current else current + [fp]}
    if any(data.get(k) != v for k, v in changes.items()):
        data.update(changes)
        api(path, data)
    after = api(path)
    require(all(after.get(k) == v for k, v in changes.items()), f"{path} read-back failed")
    if path == security:
        log("already trusted" if fp in current else "trusted", fingerprint=fp)
    else:
        log("verified " + path, fields=list(changes))


def settings(record):
    return dict(rest_server_address=bind(record["address"], record["port"]), worker_endpoint=record["worker_endpoint"])


def server(record):
    host, port = record["address"], record["port"]
    expected = fingerprint(var / "server.crt")
    require(record.get("server_fingerprint", expected) == expected, "server certificate changed")
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    end = time.monotonic() + 30

    def remaining():
        left = end - time.monotonic()
        if left <= 0:
            raise TimeoutError("HTTPS listener timeout")
        return min(5, left)

    while True:
        try:
            with socket.create_connection((host, port), timeout=remaining()) as tcp:
                tcp.settimeout(remaining())
                with context.wrap_socket(tcp, server_hostname=host) as tls:
                    seen = digest(tls.getpeercert(binary_form=True))
            break
        except OSError:
            # The daemon opens the listener after the network change; give it time.
            if time.monotonic() >= end:
                raise

            time.sleep(min(1, remaining()))

    require(seen == expected, "TLS fingerprint mismatch")
    return expected


def snapshot(record):
    net = api(network)
    require(settings(record).items() <= net.items(), "network differs from installed.json")
    return digest(encode([sorted(api(security)[trusted]), net, server(record)]))


def running():
    for path in Path("/proc").glob("[0-9]*/exe"):
        try:
            if path.readlink().name.removesuffix(" (deleted)") == daemon:
                return True
        except (FileNotFoundError, ProcessLookupError):
            continue
    return False


def ctl(*arguments):
    return run("systemctl", *arguments, unit.name).decode().strip()


def present():
    return os.path.lexists(unit) or ctl("show", "-p", "LoadState", "--value") != "not-found"


def unmounted():
    for path in (var, cache):
        require(not os.path.ismount(path), f"{path} is a mount point; keep it on the file system of /var")


def empty():
    require(not installed.exists() and not present() and not running(), "existing installation or daemon")
    for p in [*fixed, *raw_images(), sock, var / "database"]:
        require(not os.path.lexists(p), f"{p} already exists")


def stop():
    if present():
        require(unit.is_file() and unit.read_bytes() == service, "refusing to stop an unmanaged unit")
        ctl("disable")
        ctl("stop")
    require(not running(), "daemon still running")
    log("stopped")


def ready(start=False):
    if start:
        run("systemctl", "daemon-reload")
        ctl("start")
    end = time.monotonic() + 60
    error = "inactive"
    while time.monotonic() < end:
        try:
            require(ctl("is-active") == "active", "inactive")
            api(limit=max(0.01, min(3, end - time.monotonic())))
            return
        except Exception as exc:
            error = str(exc)
            time.sleep(min(1, max(0, end - time.monotonic())))
    raise RuntimeError(f"readiness failed after 60 seconds ({error})")


blocking = {"Creating new VM", "Performing background import tasks", "Idle", "Performing final import tasks",
            "Performing post-import tasks", "Worker tasks complete"}
safe = {"Blocked", "Waiting", "Waiting for other instances to finish importing", "Finished",
        "Error", "Canceled", "Conflict"}


def queue():
    entries = api("/queue?recursion=1")
    require(isinstance(entries, list), "queue is not a list")
    return entries


def drain(repeat):
    reason = args.get("override-drain")
    if action == "rollback" and not installed.exists() and not running():
        return dict(result="empty", reason=reason)
    if repeat and not running():
        return dict(result="previously drained", reason=reason)
    try:
        bad = [e for e in queue() if e["migration_status"] not in safe]
    except Exception:
        bad = "unreadable"
    require(not bad or reason, f"drain refused ({json.dumps(bad)}), check the daemon and queue or use --override-drain REASON")
    return dict(result="override" if reason else "clear", reason=reason, blocking=bad)


def status():
    errors = []

    def show(label, probe):
        try:
            value = probe()
            print(label, json.dumps(value, sort_keys=True))
            return value
        except Exception as exc:
            print(label, str(exc))
            errors.append(label)

    if os.path.lexists(pending):
        show("pending", lambda: read(pending))
        errors.append("pending")
    else:
        print("pending none")
    record = show("installed.json", lambda: read(installed))
    show("integrity", lambda: retained(record).check() or "verified")
    if show("unit", lambda: ctl("show", "-p", "ActiveState", "--value")) != "active":
        errors.append("inactive")
    if show("enabled", lambda: ctl("is-enabled")) != "enabled":
        errors.append("disabled")
    show("GET /1.0", lambda: (api(), 200)[1])
    net = show("endpoints", lambda: api(network))
    if record and (not net or not settings(record).items() <= net.items()):
        errors.append("network mismatch")
    show("server fingerprint", lambda: fingerprint(var / "server.crt"))
    show("TLS fingerprint", lambda: server(record))
    show("worker.volume", lambda: read(lib / info)["worker"]["volume"])
    counts = show("queue", lambda: collections.Counter(e["migration_status"] for e in queue()))
    if counts and counts.keys() - safe - blocking:
        errors.append("unknown queue state")
    show("backups", lambda: sorted(str(p.parent) for p in backups.glob("[0-9]*/SHA256SUMS")))
    require(not errors, "incomplete or unhealthy (" + ", ".join(errors) + ")")


backup_files = ["files.tar", "installed.json", "kit.path", "vardir.tar"]


def checksums(folder):
    return "".join(f"{sha(folder / name)}  {name}\n" for name in backup_files)


def verify_backup(folder):
    protected(folder.parent)
    protected(folder, ancestors=True)
    require({p.name for p in folder.iterdir()} == {*backup_files, sums}, "unexpected backup file set")
    for p in folder.iterdir():
        protected(p)
    require((folder / sums).read_text() == checksums(folder), f"backup checksum mismatch in {folder}")
    run("sha256sum", "-c", "--strict", "--quiet", sums, cwd=folder)
    record = read(folder / "installed.json")
    old = retained(record)
    require((folder / "kit.path").read_text().strip() == str(old.root), "backup kit path mismatch")
    return record, old


def backup(job, current):
    dest = Path(job["backup"])
    if not dest.exists():
        require(not job["complete"], f"complete backup missing at {dest}")
        tmp = stage(dest)
        tmp.mkdir(mode=0o700)
        run("tar", "-cpf", tmp / "vardir.tar", "-C", var.parent, var.name)
        run("tar", "-cpf", tmp / "files.tar", "-C", "/", *(p.relative_to("/") for p in current.targets))
        shutil.copyfile(installed, tmp / "installed.json")
        (tmp / "kit.path").write_text(str(kits / job["from_rc"]) + "\n")
        (tmp / sums).write_text(checksums(tmp))
        for path in tmp.iterdir():
            path.chmod(0o600)
        verify_backup(tmp)
        os.sync()
        tmp.rename(dest)
        os.sync()
    record, old = verify_backup(dest)
    require(old.id == job["from_rc"], "wrong backup RC")
    job["complete"] = True
    save(pending, job)
    log("backup complete", path=str(dest))
    return record


def restore(job, folder, record, old):
    displaced = Path(job["displaced"])
    if not displaced.exists():
        tmp = stage(displaced)
        tmp.mkdir(mode=0o700)
        for path in [var, *fixed, *raw_images(), installed]:
            if path.exists():
                dst = tmp / path.relative_to("/")
                dst.parent.mkdir(parents=True, exist_ok=True)
                if path.is_dir():
                    shutil.copytree(path, dst, symlinks=True)
                else:
                    shutil.copy2(path, dst)
        os.sync()
        tmp.rename(displaced)
        os.sync()
        log("saved displaced installation", path=str(displaced))
    scratch = stage(state / "restore")
    scratch.mkdir()
    mask = os.umask(0o022)
    with tarfile.open(folder / "files.tar") as archive:
        archive.extractall(scratch, filter="data")
    old.check(scratch)
    tmp = stage(var)
    tmp.mkdir(mode=0o700)
    run("tar", "-xpf", folder / "vardir.tar", "-C", tmp)
    require((tmp / var.name / "database").is_dir(), "backup has no database")
    publish(tmp / var.name, var)
    tmp.rmdir()
    for path in old.targets:
        src = scratch / path.relative_to("/")
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = stage(path)
        if src.is_dir():
            shutil.copytree(src, tmp)
        else:
            shutil.copy2(src, tmp)
        publish(tmp, path)
    remove(scratch)
    drop_other_images(old.raw)
    os.umask(mask)
    old.check()


def allowed(job, key):
    if job is None:
        return False
    if job["command"] == action and job["args_sha256"] == key:
        return True
    if (action == "rollback" and job["command"] == "upgrade" and job["complete"]
            and job["backup"] == args["backup"]):
        return False
    if action == "uninstall" and "purge" in args and job["command"] == "install":
        return False
    raise ValueError(f"pending {json.dumps(job)}\nRepeat the same command with the same arguments, "
                     "use rollback --backup DIR --accept-data-loss for that upgrade's complete backup, "
                     "or use uninstall --purge for a pending install")


def begin(job, repeat):
    gate = drain(repeat) if action in ("upgrade", "rollback", "uninstall") else None
    for path in (state, kits, backups):
        path.mkdir(mode=0o700, exist_ok=True)
        protected(path)
        path.chmod(0o700)
    save(pending, job)
    log("repeat" if repeat else "begin", pending=job, drain=gate)
    if job.get("supersedes"):
        stage(kits / job["from_rc"])


def finish(message, record=None):
    if record is not None:
        save(installed, record)
    log("success")
    os.sync()
    pending.unlink()
    os.sync()
    print(message)


def main():
    global trusted_state
    for path in (state, kits, backups):
        if os.path.lexists(path):
            protected(path, ancestors=True)
    trusted_state = True
    if action == "status":
        status()
        return
    key = normalize()
    if action in ("install", "rollback") or "purge" in args:
        unmounted()
    previous = read(pending) if os.path.lexists(pending) else None
    require(not os.path.lexists(pending) or isinstance(previous, dict), "invalid pending record")
    repeat = allowed(previous, key)
    record = read(installed) if installed.exists() else None
    if action in ("upgrade", "trust"):
        require(record, "installed.json is required")
    job = previous if repeat else dict(command=action, args_sha256=key, started=stamp(),
                                       from_rc=record["rc_id"] if record else None)
    if previous and not repeat:
        job["from_rc"] = previous["to_rc"]
        job["supersedes"] = previous["command"]
    if action in ("install", "upgrade", "rollback", "uninstall"):
        unstage()
    if repeat and action in ("install", "upgrade", "rollback"):
        if action == "rollback":
            stage(Path(job["displaced"]))
            stage(var)
            stage(state / "restore")
        elif action == "upgrade" and not job["complete"]:
            stage(Path(job["backup"]))
        if action != "rollback":
            stage(kits / job["to_rc"])
    if action == "uninstall":
        purge = "purge" in args
        require(record or repeat or (previous and purge), "no managed installation to remove")
        begin(job, repeat)
        stop()
        for p in fixed:
            remove(p)
        drop_other_images(None)
        run("systemctl", "daemon-reload")
        if purge:
            remove(var)
            remove(cache)
            remove(installed)
        finish("Removed MMv2. " + ("Purged local data." if purge else "Kept data and installed.json."))
        return

    if action == "rollback":
        folder = Path(args["backup"])
        record, old = verify_backup(folder)
        if not repeat:
            if not installed.exists():
                empty()
            job.update(to_rc=old.id, backup=str(folder), digest=sha(folder / sums),
                       displaced=str(folder.parent / ("displaced-" + job["started"])))
            require(not Path(job["displaced"]).exists(), "displaced destination already exists")
        require(job["to_rc"] == old.id and job["digest"] == sha(folder / sums), "backup changed")
        displaced = Path(job["displaced"])
        capacity(old, None if displaced.exists() else displaced, folder)
        begin(job, repeat)
        stop()
        capacity(old, None if displaced.exists() else displaced, folder)
        restore(job, folder, record, old)
        ready(start=True)
        snapshot(record)
        ctl("enable")
        old.check()
        save(installed, record)
        require(read(installed)["rc_id"] == old.id, "restored RC mismatch")
        finish(f"Restored {old.id}. worker.volume {old.volume}\n"
               "Changes since the backup are lost. Before new batches reconcile "
               "target worker volumes, VMs made after the backup and source power states.")
        return

    if action == "trust":
        ready()
    else:
        k = Kit(source, args["digest"])
        require(re.fullmatch(r"2\.[0-9]+\.[0-9]+", k.version), f"{k.version} is not an MMv2 version 2 kit")
        job["to_rc"] = k.id

    if action == "install":
        if not repeat:
            empty()
        preflight(repeat)
    if action in ("install", "trust"):
        cert = args["client-cert"]
        run("openssl", "x509", "-in", cert, "-noout", "-checkend", "0")
        require(fingerprint(cert) == args["client-sha256"], "client certificate fingerprint mismatch")
    if action == "trust":
        begin(job, repeat)
        update(security, {})
        finish("Trusted " + args["client-sha256"])
        return

    if action == "upgrade":
        if not repeat:
            require(k.id != record["rc_id"], "this RC is already installed")
            job.update(backup=str(backups / (job["started"] + "-" + record["rc_id"])),
                       complete=False, baseline=snapshot(record), from_commit=record["commit"])
            require(not Path(job["backup"]).exists(), "backup destination exists")
        print(f"Upgrade {job['from_rc']} {job['from_commit']} -> {k.id} {k.commit}", flush=True)
        current = retained(record)
        require(version_key(k.version) >= version_key(current.version),
                f"{k.version} is older than the installed {current.version}; use rollback")
        if not job["complete"]:
            current.check()
        libraries(k)
        capacity(k, None if Path(job["backup"]).exists() else backups)
    else:
        capacity(k)
    k.unpack()
    begin(job, repeat)
    if action == "install":
        run("env", "DEBIAN_FRONTEND=noninteractive", "apt-get", "-y", "install", "libnbd0", "ca-certificates", "tar", "util-linux", "dmsetup",
            "openssl", "curl", "binutils")
        libraries(k)
        if repeat:
            stop()
        capacity(k)
    else:
        stop()
        capacity(k, None if Path(job["backup"]).exists() else backups)
        record = backup(job, current)

    mask = os.umask(0o022)
    k.deploy()
    os.umask(mask)
    drop_other_images(k.raw)
    ready(start=True)
    # The unit starts the daemon with --verbose (INFO), but each config write applies the stored log_level, whose
    # default is WARN (#462). Store INFO before the other writes: the stage records of INSTALL.md section 6 are INFO.
    update(system_settings, {"log_level": "INFO"})
    if action == "install":
        host, port = address(args["address"])
        record = dict(address=host, port=port, worker_endpoint=args["worker-endpoint"])
        update(security, {})
        update(network, settings(record))
        record["server_fingerprint"] = server(record)
        message = (f"RC {k.id} {k.commit}\nURL https://{args['address']}\n"
                   f"Server SHA-256 {record['server_fingerprint']}\nClient SHA-256 {args['client-sha256']}\n"
                   f"worker.volume {k.volume}\nFollow INSTALL.md for login and the smoke batch.")
    else:
        require(snapshot(record) == job["baseline"], "trust, network or server identity changed")
        message = (f"Upgraded to {k.id}. worker.volume {k.volume}\n"
                   f"Backup {job['backup']} — copy it off this VM.")
    k.check()
    require(api(system_settings).get("log_level") == "INFO", "the stored log_level is not INFO")
    ctl("enable")
    log("enabled", rc=k.id)
    record.update(rc_id=k.id, commit=k.commit, digest=k.anchor, worker={"volume": k.volume}, time=stamp())
    finish(message, record)


try:
    main()
except (Exception, KeyboardInterrupt) as exc:
    message = str(exc) or type(exc).__name__
    if action != "status" and state.is_dir():
        try:
            log("refused", detail=message)
        except OSError:
            pass
    sys.exit("install-rc: " + message)
PY
