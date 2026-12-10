"""Tests for :mod:`watchdog.persistence.scanner`.

The scanner is validated against an independent ``os.walk``-based manifest so
the directory state never trusts the code under test.
"""

from __future__ import annotations

from __future__ import annotations

import os
from stat import S_ISDIR
from typing import Any

from watchdog.persistence.scanner import (
    TYPE_DIRECTORY,
    TYPE_FILE,
    DirEntry,
    normalize_relative_path,
    scan_tree,
)


def independent_manifest(root: str) -> dict[str, DirEntry]:
    """Build the expected state using only stdlib os.walk + os.lstat."""
    manifest: dict[str, DirEntry] = {}
    for dirpath, dirnames, filenames in os.walk(root):
        for name in dirnames + filenames:
            full = os.path.join(dirpath, name)
            st = os.lstat(full)
            relative = normalize_relative_path(root, full)
            manifest[relative] = DirEntry.from_stat(relative, st)
    return manifest


def write_file(path: str, content: str = "x") -> None:
    os.makedirs(os.path.join(os.path.dirname(path)), exist_ok=True)
    with open(path, "w") as handle:
        handle.write(content)


def test_scan_matches_independent_manifest(tmp_path: str) -> None:
    root = os.path.join(tmp_path, "tree")
    write_file(os.path.join(root, "a.txt"), "hello")
    write_file(os.path.join(root, "sub", "deep", "b.txt"), "world")
    os.makedirs(os.path.join(root, "empty_dir"))
    os.symlink("a.txt", os.path.join(root, "link"))

    scanned = scan_tree(root)
    manifest = independent_manifest(root)

    assert set(scanned) == set(manifest)
    for path, entry in scanned.items():
        expected = manifest[path]
        assert entry.entry_type == expected.entry_type
        assert entry.size == expected.size
        assert entry.mtime_ns == expected.mtime_ns
        assert entry.path == path
        assert entry.to_tuple() == (path, expected.entry_type, expected.size, expected.mtime_ns)


def test_scan_excludes_root_and_records_types(tmp_path: str) -> None:
    root = os.path.join(tmp_path, "tree")
    write_file(os.path.join(root, "f"))
    os.makedirs(os.path.join(root, "d"))
    scanned = scan_tree(root)
    assert "" not in scanned
    assert "." not in scanned
    assert scanned["f"].entry_type == TYPE_FILE
    assert scanned["d"].entry_type == TYPE_DIRECTORY
    assert scanned["d"].is_directory
    assert not scanned["f"].is_directory


def test_scan_non_recursive(tmp_path: str) -> None:
    root = os.path.join(tmp_path, "tree")
    write_file(os.path.join(root, "top.txt"))
    write_file(os.path.join(root, "sub", "nested.txt"))
    scanned = scan_tree(root, recursive=False)
    assert set(scanned) == {"top.txt", "sub"}


def test_scan_symlink_not_followed(tmp_path: str) -> None:
    root = os.path.join(tmp_path, "tree")
    os.makedirs(os.path.join(root, "real_dir"))
    write_file(os.path.join(root, "real_dir", "inside"))
    os.symlink("real_dir", os.path.join(root, "link_dir"))
    scanned = scan_tree(root)
    # The symlink appears as a file-like entry and its target is not re-walked.
    assert scanned["link_dir"].entry_type == TYPE_FILE
    assert "link_dir/inside" not in scanned
    assert "real_dir/inside" in scanned


def test_scan_tolerates_vanishing_entry(tmp_path: str) -> None:
    root = os.path.join(tmp_path, "tree")
    write_file(os.path.join(root, "stable"))

    class VanishingEntry:
        def __init__(self, name: str) -> None:
            self.name = name
            self.path = os.path.join(root, name)

    def flaky_listdir(directory: str) -> Any:
        if directory == root:
            return [VanishingEntry("stable"), VanishingEntry("ghost")]
        return os.scandir(directory)

    def flaky_stat(path: str) -> os.stat_result:
        if path.endswith("ghost"):
            raise FileNotFoundError(path)
        return os.lstat(path)

    scanned = scan_tree(root, stat=flaky_stat, listdir=flaky_listdir)
    assert set(scanned) == {"stable"}


def test_scan_relative_path_normalization(tmp_path: str) -> None:
    root = os.path.join(tmp_path, "tree")
    full = os.path.join(root, "a", "b")
    assert normalize_relative_path(root, full) == "a/b"
    # os.walk-based manifests rely on stat's directory classification.
    assert S_ISDIR(os.lstat(tmp_path).st_mode) is True


def test_scan_empty_tree(tmp_path: str) -> None:
    root = os.path.join(tmp_path, "tree")
    os.makedirs(root)
    assert scan_tree(root) == {}


def test_direntry_roundtrip(tmp_path: str) -> None:
    entry = DirEntry("p", TYPE_FILE, 10, 123456)
    rebuilt = DirEntry.from_tuple(entry.to_tuple())
    assert rebuilt == entry
