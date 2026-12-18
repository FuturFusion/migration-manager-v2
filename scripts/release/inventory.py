#!/usr/bin/env python3
"""Inventory helpers of the release-candidate build (scripts/release/build-rc.sh): UI provenance, ELF check, SBOM,
notices and BUILD-INFO. Standard library only."""

import argparse
import gzip
import hashlib
import io
import json
import os
import re
import subprocess
import sys
import tarfile
import time
import urllib.parse
import uuid


class InventoryError(Exception):
    pass


def _raise(err):
    raise err


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)

    return h.hexdigest()


def sha1_file(path):
    h = hashlib.sha1()
    with open(path, "rb") as f:
        h.update(f.read())

    return h.hexdigest()


def read_json(path):
    with open(path, "rb") as f:
        return json.load(f)


def write_json(path, data):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, sort_keys=True)
        f.write("\n")


# yarn.lock (v1) ---------------------------------------------------------------------------------------------------


def _unquote(text):
    text = text.strip()
    if len(text) >= 2 and text[0] == '"' and text[-1] == '"':
        return text[1:-1]

    return text


def _split_selector(selector):
    # "@scope/name@^1.0" -> ("@scope/name", "^1.0")
    at = selector.find("@", 1)
    if at <= 0:
        raise InventoryError("yarn.lock: bad selector %r" % selector)

    return selector[:at], selector[at + 1:]


def parse_yarn_lock(text):
    """Returns {selector: entry}; entry = {name, version, resolved, integrity, dependencies, optionalDependencies}."""
    entries = {}
    entry = None
    section = None
    for number, line in enumerate(text.split("\n"), 1):
        if not line.strip() or line.startswith("#"):
            continue

        if not line.startswith(" "):
            if not line.endswith(":"):
                raise InventoryError("yarn.lock:%d: bad entry header" % number)

            selectors = [_unquote(s) for s in line[:-1].split(",")]
            names = {_split_selector(s)[0] for s in selectors}
            if len(names) != 1:
                raise InventoryError("yarn.lock:%d: one header names several packages" % number)

            entry = {"name": names.pop(), "dependencies": {}, "optionalDependencies": {}}
            for selector in selectors:
                if selector in entries:
                    raise InventoryError("yarn.lock:%d: duplicate selector %s" % (number, selector))

                entries[selector] = entry

            section = None
            continue

        if entry is None:
            raise InventoryError("yarn.lock:%d: indented line before any entry" % number)

        if line.startswith("    "):
            if section is None:
                raise InventoryError("yarn.lock:%d: dependency outside a dependency list" % number)

            parts = line.strip().split(" ", 1)
            if len(parts) != 2:
                raise InventoryError("yarn.lock:%d: bad dependency line" % number)

            entry[section][_unquote(parts[0])] = _unquote(parts[1])
            continue

        key, _, value = line.strip().partition(" ")
        if key in ("dependencies:", "optionalDependencies:"):
            section = key[:-1]
            continue

        section = None
        if key in ("version", "resolved", "integrity"):
            entry[key] = _unquote(value)

    for selector, value in entries.items():
        if "version" not in value:
            raise InventoryError("yarn.lock: %s has no version" % selector)

    return entries


def production_closure(package_json, lock):
    """The packages that the "dependencies" of package.json pull in, through yarn.lock: {(name, version): entry}."""
    closure = {}
    pending = sorted((package_json.get("dependencies") or {}).items())
    while pending:
        name, spec = pending.pop()
        selector = "%s@%s" % (name, spec)
        entry = lock.get(selector)
        if entry is None:
            raise InventoryError("yarn.lock has no entry for %s" % selector)

        key = (entry["name"], entry["version"])
        if key in closure:
            continue

        closure[key] = entry
        for kind in ("dependencies", "optionalDependencies"):
            pending.extend(sorted(entry[kind].items()))

    return closure


# UI provenance ----------------------------------------------------------------------------------------------------

CSS_IMPORT_RE = re.compile(r"""@(?:import|use|forward)\b\s*(?:(?:url\(\s*)?(["'])(.*?)\1|url\(\s*([^"')\s]+)\s*\))""", re.I)
LOCAL_ALIASES = ("api/", "components/", "context/", "pages/", "types/", "util/")


def _package_of(specifier):
    parts = specifier.split("/")
    if specifier.startswith("@"):
        return "/".join(parts[:2])

    return parts[0]


def bare_imports(src_dir, specifiers):
    """Package names among the import specifiers of the sources and of the non-test stylesheets under src_dir."""
    specifiers = list(specifiers)
    for root, dirs, files in os.walk(src_dir, onerror=_raise):
        if root == src_dir:
            dirs[:] = [d for d in dirs if d != "test"]

        dirs.sort()
        for name in sorted(files):
            if name.endswith((".css", ".scss", ".sass")) and ".test." not in name and ".spec." not in name:
                with open(os.path.join(root, name), encoding="utf-8") as f:
                    text = re.sub(r"/\*.*?\*/", "", f.read(), flags=re.S)

                specifiers.extend(a or b for _, a, b in CSS_IMPORT_RE.findall(text))

    found = set()
    for specifier in specifiers:
        specifier = specifier.lstrip("~")
        if specifier.startswith((".", "/", "http:", "https:", "data:")) or specifier.startswith(LOCAL_ALIASES):
            continue

        found.add(_package_of(specifier))

    return found


def _package_dir_from_source(source):
    marker = "node_modules/"
    start = source.find(marker)
    if start < 0:
        return None

    rest = source[start:]
    parts = rest.split("/")
    keep = []
    i = 0
    while i < len(parts) and parts[i] == "node_modules":
        width = 2 if parts[i + 1].startswith("@") else 1
        keep.extend(parts[i:i + 1 + width])
        i += 1 + width

    return "/".join(keep)


def ui_provenance(ui_dir, maps_dir, imports_file):
    with open(os.path.join(ui_dir, "package.json"), encoding="utf-8") as f:
        package_json = json.load(f)

    with open(os.path.join(ui_dir, "yarn.lock"), encoding="utf-8") as f:
        lock = parse_yarn_lock(f.read())

    closure = production_closure(package_json, lock)

    dirs = set()
    map_count = 0
    for root, _, files in os.walk(maps_dir, onerror=_raise):
        for name in sorted(files):
            if not name.endswith(".map"):
                continue

            map_count += 1
            sources = read_json(os.path.join(root, name)).get("sources")
            if not isinstance(sources, list) or not sources or not all(isinstance(s, str) and s.strip() for s in sources):
                raise InventoryError("source map %s lists no sources" % name)

            for source in sources:
                rel = _package_dir_from_source(source)
                if rel:
                    dirs.add(rel)

    if map_count == 0 or not dirs:
        raise InventoryError("no source map with bundled packages in %s" % maps_dir)

    for name in bare_imports(os.path.join(ui_dir, "src"), read_json(imports_file)):
        dirs.add("node_modules/" + name)

    notice_set = {}
    for rel in sorted(dirs):
        manifest = os.path.join(ui_dir, rel, "package.json")
        if not os.path.isfile(manifest):
            raise InventoryError("bundled package %s has no package.json" % rel)

        meta = read_json(manifest)
        key = (meta.get("name"), meta.get("version"))
        if key not in closure:
            raise InventoryError("bundled package %s@%s is not in the production closure" % key)

        notice_set["%s@%s" % key] = {"name": key[0], "version": key[1], "dir": rel, "license": meta.get("license"),
                                     "resolved": closure[key].get("resolved", ""),
                                     "integrity": closure[key].get("integrity", "")}

    return {
        "closure": sorted("%s@%s" % key for key in closure),
        "notice_set": [notice_set[k] for k in sorted(notice_set)],
    }


# ELF check ---------------------------------------------------------------------------------------------------------

LIB_DIRS = ("usr/lib/x86_64-linux-gnu", "lib/x86_64-linux-gnu", "usr/lib64", "lib64", "usr/lib", "lib")


def _objdump(*args):
    result = subprocess.run(["objdump", *args], check=True, capture_output=True, text=True)
    return result.stdout


def _resolve_in_root(root, path):
    """Follows the symbolic links of every component of path (absolute inside root) without leaving root."""
    pending = path.split("/")
    parts = []
    links = 0
    while pending:
        part = pending.pop(0)
        if part in ("", "."):
            continue

        if part == "..":
            parts = parts[:-1]
            continue

        full = os.path.join(root, *parts, part)
        if not os.path.islink(full):
            if pending and not os.path.isdir(full):
                return None
            parts.append(part)
            continue

        links += 1
        if links > 40:
            raise InventoryError("too many links: %s" % path)

        target = os.readlink(full)
        if target.startswith("/"):
            parts = []

        pending[:0] = target.split("/")

    return os.path.join(root, *parts)


def find_library(root, soname):
    for directory in LIB_DIRS:
        candidate = _resolve_in_root(root, "/" + directory + "/" + soname)
        if candidate is not None and os.path.isfile(candidate):
            return candidate

    return None


def needed_and_versions(binary):
    """NEEDED libraries and, per library, the version nodes that the binary requires."""
    needed = []
    required = {}
    current = None
    in_refs = False
    for line in _objdump("-p", binary).split("\n"):
        stripped = line.strip()
        if stripped.startswith("NEEDED"):
            needed.append(stripped.split()[1])
        elif stripped == "Version References:":
            in_refs = True
        elif in_refs and stripped.startswith("required from "):
            current = stripped[len("required from "):].rstrip(":")
            required.setdefault(current, set())
        elif in_refs and current and re.match(r"^0x[0-9a-f]+ 0x[0-9a-f]+ \d+ \S+$", stripped):
            required[current].add(stripped.split()[-1])
        elif in_refs and stripped and not stripped.startswith("0x"):
            in_refs = False
            current = None

    return needed, required


def undefined_symbols(binary):
    """(version, symbol) of every versioned undefined dynamic symbol."""
    result = set()
    for line in _objdump("-T", binary).split("\n"):
        m = re.search(r"\*UND\*\s+\S+\s+\(([^)]+)\)\s+(\S+)$", line)
        if m:
            result.add((m.group(1), m.group(2)))

    return result


def defined_symbols(library):
    """(version, symbol) of every defined dynamic symbol, and the version nodes the library defines."""
    symbols = set()
    for line in _objdump("-T", library).split("\n"):
        if "*UND*" in line:
            continue

        m = re.search(r"\s\(?([A-Za-z_][\w.]*)\)?\s+(\S+)$", line)
        if m and re.match(r"^[0-9a-f]{8,16}\s", line):
            symbols.add((m.group(1), m.group(2)))

    nodes = set()
    in_defs = False
    for line in _objdump("-p", library).split("\n"):
        stripped = line.strip()
        if stripped == "Version definitions:":
            in_defs = True
        elif in_defs and not stripped:
            in_defs = False
        elif in_defs and re.match(r"^\d+ 0x[0-9a-f]+ 0x[0-9a-f]+ \S+$", stripped):
            nodes.add(stripped.split()[-1])

    return symbols, nodes


def _max_version(nodes, prefix):
    found = [n for n in nodes if n.startswith(prefix)]
    if not found:
        return None

    return max(found, key=lambda n: [int(x) for x in re.findall(r"\d+", n)])


def elf_check(binary, root):
    needed, required = needed_and_versions(binary)
    wanted = undefined_symbols(binary)
    if not needed or not required or not wanted:
        raise InventoryError("%s: no NEEDED libraries or versioned symbols found" % binary)

    libraries = {}
    for soname in needed:
        path = find_library(root, soname)
        if path is None:
            raise InventoryError("%s: %s not found under %s" % (binary, soname, root))

        libraries[soname] = (path,) + defined_symbols(path)

    for soname, nodes in sorted(required.items()):
        if soname not in libraries:
            raise InventoryError("%s: version references to %s, which is not NEEDED" % (binary, soname))

        missing = sorted(nodes - libraries[soname][2])
        if missing:
            raise InventoryError("%s: %s does not define %s" % (binary, soname, ", ".join(missing)))

    provided = set()
    for _, symbols, _ in libraries.values():
        provided |= symbols

    missing = sorted(wanted - provided)
    if missing:
        raise InventoryError("%s: unresolved versioned symbols: %s" % (
            binary, ", ".join("%s@%s" % (s, v) for v, s in missing[:10])))

    all_nodes = {v for v, _ in wanted}
    if _max_version(all_nodes, "LIBNBD_") is None or _max_version(all_nodes, "GLIBC_") is None:
        raise InventoryError("%s: no LIBNBD or GLIBC symbol version found" % binary)

    return {
        "binary": os.path.basename(binary),
        "root": root,
        "needed": {soname: os.path.relpath(libraries[soname][0], root) for soname in needed},
        "required_versions": {k: sorted(v) for k, v in sorted(required.items())},
        "max_libnbd": _max_version(all_nodes, "LIBNBD_"),
        "max_glibc": _max_version(all_nodes, "GLIBC_"),
        "versioned_symbols": len(wanted),
    }


# Go modules --------------------------------------------------------------------------------------------------------


def go_buildinfo(binary):
    result = subprocess.run(["go", "version", "-m", "-json", binary], check=True, capture_output=True, text=True)
    return json.loads(result.stdout)


def go_modules_of(info):
    """[(path, version, sum, replace)] of a binary's build information; replace = (path, version) or None."""
    deps = info.get("Deps")
    if not isinstance(deps, list) or not deps:
        raise InventoryError("no Go dependencies in the build information of %s" % info.get("Path"))

    modules = []
    for dep in deps:
        replace = dep.get("Replace")
        modules.append((dep["Path"], dep.get("Version", ""), dep.get("Sum", ""),
                        (replace["Path"], replace.get("Version", "")) if replace else None))

    return modules


def effective_module(path, version, replace):
    """The module that is compiled in: the replacement when there is one."""
    if replace and replace[1] == "(devel)":
        return replace[0], ""

    return replace if replace else (path, version)


def parse_go_list_stream(text):
    """Objects of the JSON stream that `go list -m -json all` prints."""
    decoder = json.JSONDecoder()
    objects = []
    i = 0
    while True:
        while i < len(text) and text[i].isspace():
            i += 1

        if i >= len(text):
            return objects

        obj, i = decoder.raw_decode(text, i)
        objects.append(obj)


def module_dirs(go_list_objects):
    dirs = {}
    for obj in go_list_objects:
        replace = obj.get("Replace")
        directory = (replace or {}).get("Dir") or obj.get("Dir")
        if directory:
            dirs[(obj["Path"], obj.get("Version", ""))] = directory

    return dirs


# SBOM -------------------------------------------------------------------------------------------------------------


def purl_golang(path, version):
    return "pkg:golang/%s@%s" % (urllib.parse.quote(path, safe="/.-_~"), urllib.parse.quote(version, safe=".-_~+"))


def purl_npm(name, version):
    return "pkg:npm/%s@%s" % (urllib.parse.quote(name, safe="/.-_~"), urllib.parse.quote(version, safe=".-_~+"))


def purl_deb(name, version, arch):
    return "pkg:deb/debian/%s@%s?arch=%s&distro=debian-13" % (
        urllib.parse.quote(name, safe=".-_~+"), urllib.parse.quote(version, safe=".-_~"), arch)


KNOWN_SPDX = ("MIT", "ISC", "Apache-2.0", "BSD-2-Clause", "BSD-3-Clause", "0BSD", "Unlicense")


class Sbom:
    def __init__(self, name, namespace, created):
        self.doc = {
            "spdxVersion": "SPDX-2.3",
            "dataLicense": "CC0-1.0",
            "SPDXID": "SPDXRef-DOCUMENT",
            "name": name,
            "documentNamespace": namespace,
            "creationInfo": {"created": created, "creators": ["Tool: mmv2-build-rc"]},
            "externalDocumentRefs": [],
            "packages": [],
            "relationships": [],
        }
        self.ids = {"SPDXRef-DOCUMENT"}
        self.counter = 0

    def package(self, kind, name, version="", purl="", sha256="", location="NOASSERTION", license_id="NOASSERTION",
                comment="", purpose=""):
        self.counter += 1
        spdx_id = "SPDXRef-%s-%d" % (kind, self.counter)
        package = {
            "SPDXID": spdx_id,
            "name": name,
            "downloadLocation": location,
            "filesAnalyzed": False,
            "licenseConcluded": "NOASSERTION",
            "licenseDeclared": license_id,
            "copyrightText": "NOASSERTION",
        }
        if version:
            package["versionInfo"] = version

        if purl:
            package["externalRefs"] = [{"referenceCategory": "PACKAGE-MANAGER", "referenceType": "purl",
                                        "referenceLocator": purl}]

        if sha256:
            package["checksums"] = [{"algorithm": "SHA256", "checksumValue": sha256}]

        if comment:
            package["comment"] = comment

        if purpose:
            package["primaryPackagePurpose"] = purpose

        self.doc["packages"].append(package)
        self.ids.add(spdx_id)
        return spdx_id

    def relate(self, a, kind, b):
        self.doc["relationships"].append({"spdxElementId": a, "relationshipType": kind, "relatedSpdxElement": b})

    def validate(self):
        refs = {r["externalDocumentId"] for r in self.doc["externalDocumentRefs"]}
        for rel in self.doc["relationships"]:
            for element in (rel["spdxElementId"], rel["relatedSpdxElement"]):
                if element in self.ids or element in {ref + ":SPDXRef-DOCUMENT" for ref in refs}:
                    continue

                raise InventoryError("SPDX relationship to an unknown element %s" % element)

        if len(self.ids) != len(self.doc["packages"]) + 1:
            raise InventoryError("SPDX identifiers are not unique")


def make_sbom(a):
    facts = read_json(a.facts)
    kit = a.kit
    rc_id = facts["rc_id"]
    sbom = Sbom(rc_id, "https://spdx.org/spdxdocs/%s-%s" % (rc_id, uuid.uuid5(uuid.NAMESPACE_URL, facts["commit"])),
                facts["created"])
    rc = sbom.package("RC", "migration-manager", facts["version"], license_id="Apache-2.0",
                      comment="release candidate %s of commit %s" % (rc_id, facts["commit"]))
    sbom.relate("SPDXRef-DOCUMENT", "DESCRIBES", rc)

    artifacts = {}
    for name, purpose in (("migration-managerd", "APPLICATION"), ("migration-manager", "APPLICATION"),
                          ("migration-manager-worker", "APPLICATION"), ("migration-manager-worker.raw.gz", "OPERATING-SYSTEM"),
                          ("ui.tar.gz", "ARCHIVE")):
        artifacts[name] = sbom.package("Artifact", name, facts["version"], sha256=sha256_file(os.path.join(kit, name)),
                                       purpose=purpose)
        sbom.relate(rc, "CONTAINS", artifacts[name])

    go_ids = {}
    for name in ("migration-managerd", "migration-manager", "migration-manager-worker"):
        info = go_buildinfo(os.path.join(kit, name))
        stdlib = ("go", info["GoVersion"])
        if stdlib not in go_ids:
            go_ids[stdlib] = sbom.package("go", "go", info["GoVersion"], purl="pkg:golang/stdlib@" + info["GoVersion"])

        sbom.relate(artifacts[name], "CONTAINS", go_ids[stdlib])
        for path, version, _, replace in go_modules_of(info):
            key = effective_module(path, version, replace)
            if replace and not key[1]:
                key = (path, "local")
            if key not in go_ids:
                comment = "%s@%s replaced by %s@%s" % (path, version, replace[0], replace[1] or "local") if replace else ""
                go_ids[key] = sbom.package("go", key[0], key[1], purl=purl_golang(*key) if key[1] != "local" else "",
                                           comment=comment)

            sbom.relate(artifacts[name], "CONTAINS", go_ids[key])

    for item in read_json(a.ui_provenance)["notice_set"]:
        declared = item.get("license")
        npm = sbom.package("npm", item["name"], item["version"], purl=purl_npm(item["name"], item["version"]),
                           location=item["resolved"] or "NOASSERTION",
                           license_id=declared if declared in KNOWN_SPDX else "NOASSERTION",
                           comment="declared licence: %s" % json.dumps(declared) if declared else "")
        sbom.relate(artifacts["ui.tar.gz"], "CONTAINS", npm)

    image = artifacts["migration-manager-worker.raw.gz"]
    kernel = facts["kernel"]
    for pkg in read_json(a.manifest)["packages"]:
        if pkg["name"] == kernel["package"]:
            deb = sbom.package("deb", pkg["name"], pkg["version"], sha256=kernel["asset_sha256"],
                               location=kernel["url"], comment="FuturFusion kernel-builds %s" % kernel["release"])
        else:
            deb = sbom.package("deb", pkg["name"], pkg["version"], purl=purl_deb(pkg["name"], pkg["version"],
                                                                                pkg["architecture"]))

        sbom.relate(image, "CONTAINS", deb)

    ov = facts["openvddk"]
    kit_sbom = read_json(a.openvddk_sbom)
    if kit_sbom.get("SPDXID") != "SPDXRef-DOCUMENT":
        raise InventoryError("the OpenVDDK SBOM has an unexpected document identifier")

    sbom.doc["externalDocumentRefs"].append({
        "externalDocumentId": "DocumentRef-openvddk",
        "spdxDocument": kit_sbom["documentNamespace"],
        "checksum": {"algorithm": "SHA1", "checksumValue": sha1_file(a.openvddk_sbom)},
    })
    openvddk = sbom.package("openvddk", "openvddk-runtime", ov["version"], sha256=ov["archive_sha256"],
                            location=ov["url"], license_id="Apache-2.0",
                            comment="commit %s, installed at /usr/lib/openvddk/%s" % (ov["commit"], ov["version"]))
    sbom.relate(image, "CONTAINS", openvddk)
    sbom.relate(openvddk, "DESCRIBED_BY", "DocumentRef-openvddk:SPDXRef-DOCUMENT")

    plugin = facts.get("plugin") or {}
    if plugin.get("source") == "vendored":
        vendored = sbom.package("plugin", "nbdkit-vddk-plugin", plugin["version"], sha256=plugin["archive_sha256"],
                                comment="built in the image from worker/vendor/nbdkit-vddk-plugin")
        sbom.relate(image, "CONTAINS", vendored)

    sbom.validate()
    write_json(a.out, sbom.doc)


# Notices ----------------------------------------------------------------------------------------------------------

LICENSE_SUFFIX = r"(?=$|[.\s_0-9-]|v[0-9])"
LICENSE_RE = re.compile(r"^((un)?licen[cs]es?|copying|notices?|patents)" + LICENSE_SUFFIX, re.IGNORECASE)
LICENSE_ONLY_RE = re.compile(r"^((un)?licen[cs]es?|copying)" + LICENSE_SUFFIX, re.IGNORECASE)
SOURCE_RE = re.compile(r"\.(go|c|h|s|py|js|ts|tsx|jsx|json)$", re.IGNORECASE)


def licence_files(directory):
    return sorted(n for n in os.listdir(directory)
                  if LICENSE_RE.match(n) and not SOURCE_RE.search(n) and os.path.isfile(os.path.join(directory, n))
                  and os.path.getsize(os.path.join(directory, n)) > 0)


class NoticeTar:
    def __init__(self, path, mtime):
        self.mtime = mtime
        self.files = {}
        self.path = path

    def add(self, name, data):
        if name in self.files:
            raise InventoryError("duplicate notice file %s" % name)

        self.files[name] = data

    def add_file(self, name, path):
        with open(path, "rb") as f:
            self.add(name, f.read())

    def write(self):
        raw = io.BytesIO()
        with tarfile.open(fileobj=raw, mode="w", format=tarfile.PAX_FORMAT) as tar:
            for name in sorted(self.files):
                info = tarfile.TarInfo("notices/" + name)
                info.size = len(self.files[name])
                info.mtime = self.mtime
                info.mode = 0o644
                info.uid = info.gid = 0
                info.uname = info.gname = ""
                tar.addfile(info, io.BytesIO(self.files[name]))

        with open(self.path, "wb") as out:
            with gzip.GzipFile(filename="", mode="wb", fileobj=out, mtime=0) as gz:
                gz.write(raw.getvalue())


def make_notices(a):
    facts = read_json(a.facts)
    notices = NoticeTar(a.out, int(facts["source_date_epoch"]))
    notices.add_file("COPYING", os.path.join(a.src, "COPYING"))
    notices.add_file("THIRD_PARTY_NOTICES.txt", os.path.join(a.src, "THIRD_PARTY_NOTICES.txt"))
    notices.add("README.txt", (
        "Licence and notice files of Migration Manager %s, commit %s.\n\n"
        "go/       the Go distribution and every Go module compiled into the daemon, the worker and the CLI\n"
        "ui/       every package in the web interface bundle (NO-LICENSE-FILE.txt: packages that ship no file)\n"
        "openvddk/ the OpenVDDK runtime kit documents\n\n"
        "The Debian packages of the worker image keep their copyright files inside the image, under\n"
        "/usr/share/doc/<package>/copyright.%s\n\n"
        "Source code offer\n\n"
        "This kit contains components under the GNU General Public License (GPL) and the GNU Lesser General Public License\n"
        "(LGPL).\n"
        "\n"
        "For three years from the delivery of this kit, we will provide the following files on request.\n"
        "\n"
        "We will provide the complete corresponding source code for every GPL or LGPL component in this kit, in the exact\n"
        "versions that sbom.spdx.json lists. This includes the source of the covered Debian packages, the Linux kernel package\n"
        "(linux-image-<version>-virtio-futurfusion), libnbd and its Go binding. The file worker.manifest.json lists the Debian\n"
        "packages and their versions in the worker image.\n"
        "\n"
        "The programs migration-managerd and migration-manager-worker include the LGPL libnbd Go binding. Both programs link\n"
        "dynamically to libnbd0. We will also provide the object files of this build that you need to relink both programs\n"
        "with a modified libnbd Go binding.\n"
        "\n"
        "Send your request to the contact who delivered this kit to you. Include the RC ID from BUILD-INFO.json. We charge no\n"
        "more than the cost of the transfer.\n" % (
            facts["version"], facts["commit"], " The nbdkit VDDK plugin keeps its LICENSE there too, under\n"
            "/usr/share/doc/nbdkit-vddk-plugin/LICENSE." if (facts.get("plugin") or {}).get("source") == "vendored"
            else "")).encode("utf-8"))

    goroot = subprocess.run(["go", "env", "GOROOT"], check=True, capture_output=True, text=True).stdout.strip()
    notices.add_file("go/go/LICENSE", os.path.join(goroot, "LICENSE"))

    with open(a.go_list, encoding="utf-8") as f:
        dirs = module_dirs(parse_go_list_stream(f.read()))

    seen = set()
    for name in ("migration-managerd", "migration-manager", "migration-manager-worker"):
        for orig, rev, _, replace in go_modules_of(go_buildinfo(os.path.join(a.kit, name))):
            path, version = effective_module(orig, rev, replace)
            if replace and not version:
                path, version = orig, "local"

            if (path, version) in seen:
                continue

            seen.add((path, version))
            directory = dirs.get((orig, rev))
            if not directory:
                raise InventoryError("no module directory for %s %s" % (path, version))

            files = {n: os.path.join(directory, n) for n in licence_files(directory)}
            if version != "local" and not any(LICENSE_ONLY_RE.match(n) for n in files):
                # A reviewed copy of a licence that lies outside the module, for this module version only.
                kept = os.path.join(a.src, "scripts", "release", "licenses", "%s@%s" % (path, version))
                if os.path.isdir(kept):
                    with open(os.path.join(kept, "SOURCE"), encoding="utf-8") as f:
                        source = f.read()

                    if not re.search(r"https://\S+", source):
                        raise InventoryError("the SOURCE of the kept licence of %s names no URL" % path)

                    recorded = set(re.findall(r"^SHA-256 ([0-9a-f]{64})$", source, re.M))

                    for n in licence_files(kept):
                        if sha256_file(os.path.join(kept, n)) not in recorded:
                            raise InventoryError("kept licence %s of %s does not match its SOURCE" % (n, path))

                        files.setdefault(n, os.path.join(kept, n))

            if not any(LICENSE_ONLY_RE.match(n) for n in files):
                raise InventoryError("Go module %s %s has no licence file" % (path, version))

            for n in sorted(files):
                notices.add_file("go/%s@%s/%s" % (path, version, n), files[n])

    field_only = []
    for item in read_json(a.ui_provenance)["notice_set"]:
        directory = os.path.join(a.src, "ui", item["dir"])
        files = licence_files(directory)
        for n in files:
            notices.add_file("ui/%s@%s/%s" % (item["name"], item["version"], n), os.path.join(directory, n))

        if not any(LICENSE_ONLY_RE.match(n) for n in files):
            meta = read_json(os.path.join(directory, "package.json"))
            declared = meta.get("license")
            if isinstance(declared, dict):
                declared = declared.get("type")

            if not isinstance(declared, str) or not declared.strip():
                raise InventoryError("UI package %s@%s has no licence file and no licence field" % (
                    item["name"], item["version"]))

            field_only.append("%s@%s: %s\n" % (item["name"], item["version"], declared))

    if field_only:
        notices.add("ui/NO-LICENSE-FILE.txt", "".join(field_only).encode("utf-8"))

    ov = facts["openvddk"]
    top = "openvddk-runtime-%s-%s/" % (ov["version"], ov["commit"])
    with tarfile.open(a.openvddk_archive, "r:gz") as tar:
        for n in ("LICENSE", "NOTICE", "THIRD-PARTY-NOTICES", "SBOM.spdx.json", "BUILD.txt"):
            member = tar.extractfile(top + n)
            if member is None:
                raise InventoryError("OpenVDDK archive has no %s" % n)

            notices.add("openvddk/" + n, member.read())

    if a.plugin_archive:
        with tarfile.open(a.plugin_archive, "r:gz") as tar:
            names = [m for m in tar.getnames() if re.match(r"^[^/]+/LICENSE$", m)]
            if len(names) != 1:
                raise InventoryError("the plugin archive has no single top-level LICENSE")

            notices.add("nbdkit-vddk-plugin/LICENSE", tar.extractfile(names[0]).read())

    notices.write()


# BUILD-INFO -------------------------------------------------------------------------------------------------------


def file_list(directory, skip=()):
    result = []
    for root, dirs, files in os.walk(directory, onerror=_raise):
        dirs.sort()
        for name in dirs:
            if os.path.islink(os.path.join(root, name)):
                raise InventoryError("%s is a directory link" % os.path.relpath(os.path.join(root, name), directory))

        for name in sorted(files):
            path = os.path.join(root, name)
            rel = os.path.relpath(path, directory)
            if os.path.islink(path) or not os.path.isfile(path):
                raise InventoryError("%s is not a regular file" % rel)

            if rel in skip:
                continue

            result.append({"path": rel, "size": os.path.getsize(path), "sha256": sha256_file(path)})

    return result


def make_build_info(a):
    info = read_json(a.facts)
    info["schema"] = 1
    info["finished"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    for key, path in (("worker", a.worker_digest), ("elf", a.elf_check)):
        info[key] = read_json(path)

    daemon = info["elf"]["daemon_on_build_host"]
    info["install_host"] = {"min_libnbd_symbol": daemon["max_libnbd"], "min_glibc_symbol": daemon["max_glibc"],
                            "platform": "Debian 13 amd64"}

    info["kit_files"] = file_list(a.kit, skip=("BUILD-INFO.json", "SHA256SUMS"))
    expected = {"migration-managerd", "migration-manager", "migration-manager-worker",
                "migration-manager-worker.raw.gz", "worker.manifest.json", "ui.tar.gz", "ui-files.json", "sbom.spdx.json",
                "openvddk-%s.spdx.json" % info["openvddk"]["version"], "notices.tar.gz",
                "install-rc.sh", "INSTALL.md"}
    if {f["path"] for f in info["kit_files"]} != expected:
        raise InventoryError("unexpected kit files: %s" % sorted({f["path"] for f in info["kit_files"]} ^ expected))

    info["evidence_files"] = file_list(a.evidence)
    write_json(os.path.join(a.kit, "BUILD-INFO.json"), info)


def make_facts(out, pairs):
    """key=value pairs with dotted keys -> a nested JSON object."""
    facts = {}
    for pair in pairs:
        key, sep, value = pair.partition("=")
        if not sep or not key:
            raise InventoryError("bad fact %r" % pair)

        node = facts
        parts = key.split(".")
        for part in parts[:-1]:
            node = node.setdefault(part, {})
            if not isinstance(node, dict):
                raise InventoryError("fact %s clashes with another fact" % key)

        if parts[-1] in node:
            raise InventoryError("duplicate fact %s" % key)

        node[parts[-1]] = value

    write_json(out, facts)


# Command line -----------------------------------------------------------------------------------------------------


def main(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("ui-provenance")
    p.add_argument("--ui", required=True)
    p.add_argument("--maps", required=True)
    p.add_argument("--imports", required=True)
    p.add_argument("--out", required=True)

    p = sub.add_parser("elf-check")
    p.add_argument("--binary", required=True, action="append")
    p.add_argument("--root", required=True)
    p.add_argument("--out", required=True)

    p = sub.add_parser("sbom")
    for name in ("facts", "kit", "ui-provenance", "manifest", "openvddk-sbom", "out"):
        p.add_argument("--" + name, required=True)

    p = sub.add_parser("notices")
    for name in ("facts", "kit", "src", "go-list", "ui-provenance", "openvddk-archive", "out"):
        p.add_argument("--" + name, required=True)

    p.add_argument("--plugin-archive", default="")

    p = sub.add_parser("build-info")
    for name in ("facts", "kit", "evidence", "worker-digest", "elf-check"):
        p.add_argument("--" + name, required=True)

    p = sub.add_parser("facts")
    p.add_argument("--out", required=True)
    p.add_argument("pairs", nargs="+")

    p = sub.add_parser("resolve")
    p.add_argument("--root", required=True)
    p.add_argument("--path", required=True)

    p = sub.add_parser("files")
    p.add_argument("--dir", required=True)
    p.add_argument("--out", required=True)

    a = parser.parse_args(argv)
    try:
        if a.command == "facts":
            make_facts(a.out, a.pairs)
        elif a.command == "resolve":
            resolved = _resolve_in_root(a.root, a.path)
            if resolved is None or not os.path.exists(resolved):
                raise InventoryError("%s does not resolve inside %s" % (a.path, a.root))

            print(resolved)
        elif a.command == "files":
            files = file_list(a.dir)
            if not files:
                raise InventoryError("no file in %s" % a.dir)

            write_json(a.out, files)
        elif a.command == "ui-provenance":
            write_json(a.out, ui_provenance(a.ui, a.maps, a.imports))
        elif a.command == "elf-check":
            write_json(a.out, [elf_check(b, a.root) for b in a.binary])
        elif a.command == "sbom":
            make_sbom(a)
        elif a.command == "notices":
            make_notices(a)
        elif a.command == "build-info":
            make_build_info(a)
    except (InventoryError, subprocess.CalledProcessError, OSError, KeyError, ValueError) as err:
        print("inventory: %s" % err, file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
