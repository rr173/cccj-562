""":mod:`watchdog.persistence.scanner`
:synopsis: Recursive directory scans producing content-free directory entries.

A scan never reads file contents. Every captured entry is described solely by:

* its path relative to the scanned root (POSIX-style, ``/`` separated),
* its type (``"file"`` or ``"directory"``),
* its size in bytes,
* its modification time in nanoseconds.

Symbolic links are recorded as plain file-like entries (never followed), so a
link loop cannot make a scan revisit a directory.
"""

from __future__ import annotations

import contextlib
import errno
import os
from dataclasses import dataclass
from stat import S_ISDIR
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

#: Entry type marker for directories.
TYPE_DIRECTORY = "directory"
#: Entry type marker for files and symbolic links.
TYPE_FILE = "file"


@dataclass(frozen=True, slots=True)
class DirEntry:
    """One entry of a directory state.

    :param path: Path relative to the scan root, ``/`` separated.
    :param entry_type: :data:`TYPE_FILE` or :data:`TYPE_DIRECTORY`.
    :param size: Size in bytes (``st_size``).
    :param mtime_ns: Modification time in nanoseconds (``st_mtime_ns``).
    """

    path: str
    entry_type: str
    size: int
    mtime_ns: int

    @property
    def is_directory(self) -> bool:
        """Whether the entry is a directory."""
        return self.entry_type == TYPE_DIRECTORY

    def to_tuple(self) -> tuple[str, str, int, int]:
        """Return the four persisted fields as a tuple."""
        return (self.path, self.entry_type, self.size, self.mtime_ns)

    @classmethod
    def from_tuple(cls, row: tuple[str, str, int, int]) -> DirEntry:
        """Rebuild an entry from a four-field tuple."""
        return cls(path=row[0], entry_type=row[1], size=row[2], mtime_ns=row[3])

    @classmethod
    def from_stat(cls, relative_path: str, st: os.stat_result) -> DirEntry:
        """Build an entry from a stat result, without following symlinks."""
        return cls(
            path=relative_path,
            entry_type=TYPE_DIRECTORY if S_ISDIR(st.st_mode) else TYPE_FILE,
            size=int(st.st_size),
            mtime_ns=int(st.st_mtime_ns),
        )


def normalize_relative_path(root: str, full_path: str) -> str:
    """Return the POSIX-style path of *full_path* relative to *root*."""
    relative = os.path.relpath(full_path, root)
    if os.sep != "/":
        relative = relative.replace(os.sep, "/")
    return relative


def scan_tree(
    root: str,
    *,
    recursive: bool = True,
    stat: Callable[[str], os.stat_result] = os.lstat,
    listdir: Callable[[str], Iterator[os.DirEntry]] = os.scandir,
) -> dict[str, DirEntry]:
    """Scan *root* recursively and return a mapping of relative path to entry.

    :param root: Directory to scan.
    :param recursive: Whether to descend into subdirectories.
    :param stat: Stat callable; defaults to :func:`os.lstat` so symbolic links
        are recorded instead of followed.
    :param listdir: Directory listing callable; defaults to :func:`os.scandir`.
    :returns: Mapping of relative path to :class:`DirEntry`. The root itself is
        not included; only its contents are.

    Entries that disappear while the scan is in progress, and directories that
    become files between listing and descent, are skipped rather than raising.
    """
    entries: dict[str, DirEntry] = {}
    _scan(root, root, recursive=recursive, stat=stat, listdir=listdir, entries=entries)
    return entries


def _scan(
    root: str,
    directory: str,
    *,
    recursive: bool,
    stat: Callable[[str], os.stat_result],
    listdir: Callable[[str], Iterator[os.DirEntry]],
    entries: dict[str, DirEntry],
) -> None:
    try:
        listed = list(listdir(directory))
    except OSError as exc:
        # Deleted / replaced / invalidated between the parent listing and here:
        # treat the directory as empty, mirroring DirectorySnapshot's behaviour.
        if exc.errno in (errno.ENOENT, errno.ENOTDIR, errno.EINVAL):
            return
        raise

    subdirectories: list[str] = []
    for dir_entry in listed:
        full_path = os.path.join(directory, dir_entry.name)
        try:
            st = stat(full_path)
        except OSError:
            # Raced with a deletion: nothing persistent to record.
            continue
        relative_path = normalize_relative_path(root, full_path)
        entry = DirEntry.from_stat(relative_path, st)
        entries[relative_path] = entry
        if recursive and entry.is_directory:
            subdirectories.append(full_path)

    for subdirectory in subdirectories:
        with contextlib.suppress(PermissionError):
            _scan(
                root,
                subdirectory,
                recursive=recursive,
                stat=stat,
                listdir=listdir,
                entries=entries,
            )
