#!/usr/bin/env python3
"""Tests of the parsers in inventory.py: python3 -m unittest scripts/release/test_inventory.py"""

import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import inventory  # noqa: E402

LOCK = """# yarn lockfile v1


"@scope/a@^1.0.0", "@scope/a@^1.2.0":
  version "1.3.0"
  resolved "https://registry.yarnpkg.com/@scope/a/-/a-1.3.0.tgz#abc"
  integrity sha512-a==
  dependencies:
    b "^2.0.0"
  optionalDependencies:
    c "1.0.0"

b@^2.0.0:
  version "2.1.0"
  dependencies:
    "@scope/a" "^1.0.0"

b@^3.0.0:
  version "3.0.1"

c@1.0.0:
  version "1.0.0"

dev@^9:
  version "9.0.0"
"""


class YarnLockTest(unittest.TestCase):
    def test_combined_selectors_share_one_entry(self):
        lock = inventory.parse_yarn_lock(LOCK)
        self.assertIs(lock["@scope/a@^1.0.0"], lock["@scope/a@^1.2.0"])
        self.assertEqual(lock["@scope/a@^1.2.0"]["version"], "1.3.0")
        self.assertEqual(lock["@scope/a@^1.0.0"]["optionalDependencies"], {"c": "1.0.0"})

    def test_closure_follows_dependencies_and_optional_ones(self):
        lock = inventory.parse_yarn_lock(LOCK)
        closure = inventory.production_closure({"dependencies": {"@scope/a": "^1.2.0"},
                                                "devDependencies": {"dev": "^9"}}, lock)
        self.assertEqual(sorted(closure), [("@scope/a", "1.3.0"), ("b", "2.1.0"), ("c", "1.0.0")])

    def test_two_versions_of_one_package(self):
        lock = inventory.parse_yarn_lock(LOCK)
        closure = inventory.production_closure({"dependencies": {"b": "^3.0.0", "@scope/a": "^1.0.0"}}, lock)
        self.assertIn(("b", "3.0.1"), closure)
        self.assertIn(("b", "2.1.0"), closure)

    def test_malformed_input(self):
        for text in ("a@^1:\n  dependencies:\n    x\n",
                     "a@^1\n  version \"1\"\n",
                     "    x \"1\"\n",
                     "a@^1, b@^2:\n  version \"1\"\n",
                     "a@^1:\n  resolved \"x\"\n"):
            with self.assertRaises(inventory.InventoryError):
                inventory.parse_yarn_lock(text)

    def test_missing_selector_fails_the_closure(self):
        lock = inventory.parse_yarn_lock(LOCK)
        with self.assertRaises(inventory.InventoryError):
            inventory.production_closure({"dependencies": {"b": "^4.0.0"}}, lock)


class GoTest(unittest.TestCase):
    def test_empty_build_information_is_refused(self):
        for info in ({}, {"Deps": None}, {"Deps": []}):
            with self.assertRaises(inventory.InventoryError):
                inventory.go_modules_of(info)

    def test_modules_with_a_replacement(self):
        info = {"Deps": [{"Path": "a.example/x", "Version": "v1.0.0", "Sum": "h1:x"},
                         {"Path": "a.example/y", "Version": "v0.1.0", "Sum": "h1:y",
                          "Replace": {"Path": "b.example/y", "Version": "v0.1.1"}}]}
        self.assertEqual(inventory.go_modules_of(info), [
            ("a.example/x", "v1.0.0", "h1:x", None),
            ("a.example/y", "v0.1.0", "h1:y", ("b.example/y", "v0.1.1")),
        ])
        self.assertEqual(inventory.effective_module(*inventory.go_modules_of(info)[1][:2],
                                                    inventory.go_modules_of(info)[1][3]), ("b.example/y", "v0.1.1"))

    def test_go_list_stream_and_replacement_dir(self):
        text = ('{"Path": "a.example/x", "Version": "v1.0.0", "Dir": "/m/x"}\n'
                '{"Path": "a.example/y", "Version": "v0.1.0", "Replace": {"Path": "b.example/y", "Dir": "/m/by"}}\n')
        dirs = inventory.module_dirs(inventory.parse_go_list_stream(text))
        self.assertEqual(dirs, {("a.example/x", "v1.0.0"): "/m/x", ("a.example/y", "v0.1.0"): "/m/by"})


class ElfTest(unittest.TestCase):
    def test_missing_version_node_fails(self):
        def needed(_):
            return ["libnbd.so.0"], {"libnbd.so.0": {"LIBNBD_1.22"}}

        saved = (inventory.needed_and_versions, inventory.undefined_symbols, inventory.find_library,
                 inventory.defined_symbols)
        try:
            inventory.needed_and_versions = needed
            inventory.undefined_symbols = lambda _: {("LIBNBD_1.22", "nbd_is_uri")}
            inventory.find_library = lambda root, soname: "/lib/" + soname
            inventory.defined_symbols = lambda _: ({("LIBNBD_1.20", "nbd_connect")}, {"LIBNBD_1.20"})
            with self.assertRaises(inventory.InventoryError):
                inventory.elf_check("worker", "/")
        finally:
            (inventory.needed_and_versions, inventory.undefined_symbols, inventory.find_library,
             inventory.defined_symbols) = saved

    def test_links_resolve_inside_the_root(self):
        with tempfile.TemporaryDirectory() as root:
            os.makedirs(os.path.join(root, "usr", "lib"))
            open(os.path.join(root, "usr", "lib", "libx.so.0.1"), "w").close()
            os.symlink("libx.so.0.1", os.path.join(root, "usr", "lib", "libx.so.0"))
            os.symlink("/usr/lib", os.path.join(root, "lib"))
            self.assertEqual(inventory._resolve_in_root(root, "/lib/libx.so.0"),
                             os.path.join(root, "usr", "lib", "libx.so.0.1"))

    def test_licence_file_names(self):
        with tempfile.TemporaryDirectory() as d:
            for name in ("COPYING2", "LICENSE-MIT", "LICENSES.md", "NOTICE", "NOTICES.txt", "license.go",
                         "licenses_test.go", "README"):
                with open(os.path.join(d, name), "w") as f:
                    f.write("text")
            open(os.path.join(d, "LICENSE"), "w").close()
            self.assertEqual(inventory.licence_files(d), ["COPYING2", "LICENSE-MIT", "LICENSES.md", "NOTICE",
                                                          "NOTICES.txt"])

    def test_package_dir_from_a_source_path(self):
        self.assertEqual(inventory._package_dir_from_source("../../ui/node_modules/@a/b/node_modules/c/x.js"),
                         "node_modules/@a/b/node_modules/c")
        self.assertIsNone(inventory._package_dir_from_source("../../src/App.tsx"))


if __name__ == "__main__":
    unittest.main()
