"""On-disk per-job file index (SQLite), so huge vaults never have to fit in RAM.

Statuses: pending -> uploaded -> verified | skipped | failed. The index is local working state;
the API remains the source of truth, and a lost index is rebuilt by re-running the job (the API's
plan step tells us which files it already holds, so nothing is uploaded twice).
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from pathlib import Path

from .models import ManifestEntry

PENDING, UPLOADED, VERIFIED, SKIPPED, FAILED = (
    "pending",
    "uploaded",
    "verified",
    "skipped",
    "failed",
)
STAGED = "staged"  # export/backup: downloaded and checksum-verified on local disk
STATUSES = (PENDING, UPLOADED, STAGED, VERIFIED, SKIPPED, FAILED)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS files (
  path TEXT PRIMARY KEY,
  kind TEXT NOT NULL,
  size INTEGER NOT NULL DEFAULT 0,
  sha256 TEXT,
  file_ref TEXT,
  include INTEGER NOT NULL DEFAULT 1,
  version INTEGER,
  mtime REAL,
  status TEXT NOT NULL DEFAULT 'pending',
  error TEXT,
  duplicate_of TEXT,
  seen INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS files_status_idx ON files(status, path);
CREATE INDEX IF NOT EXISTS files_sha_idx ON files(sha256) WHERE sha256 IS NOT NULL;
"""


class FileIndex:
    """Single-threaded: only the coordinating thread touches it."""

    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.path = path
        self.db = sqlite3.connect(path)
        self.db.executescript(_SCHEMA)
        self.db.commit()

    def close(self) -> None:
        self.db.close()

    # -- writes -------------------------------------------------------------------------------
    def add(self, entry: ManifestEntry, status: str = PENDING) -> None:
        """Insert or update an entry. Work already done is kept when the content is unchanged
        (same size and SHA-256); a changed entry goes back to `status`."""
        self.db.execute(
            "INSERT INTO files(path, kind, size, sha256, file_ref, include, version, mtime,"
            " status, seen) VALUES (?,?,?,?,?,?,?,?,?,1)"
            " ON CONFLICT(path) DO UPDATE SET kind=excluded.kind, size=excluded.size,"
            " sha256=excluded.sha256, file_ref=excluded.file_ref, include=excluded.include,"
            " version=excluded.version, mtime=excluded.mtime, seen=1,"
            " status=CASE WHEN files.sha256 IS excluded.sha256 AND files.size=excluded.size"
            " AND files.kind=excluded.kind THEN files.status ELSE excluded.status END",
            (
                entry.path,
                entry.kind,
                entry.size,
                entry.sha256,
                entry.file_ref,
                int(entry.include),
                entry.version,
                entry.mtime,
                status,
            ),
        )

    def begin_listing(self) -> None:
        """Start a fresh pass over the API's listing; unseen entries are dropped at the end."""
        self.db.execute("UPDATE files SET seen=0")
        self.db.commit()

    def end_listing(self) -> int:
        """Drop entries the latest listing no longer contains. Returns how many."""
        cur = self.db.execute("DELETE FROM files WHERE seen=0")
        self.db.commit()
        return cur.rowcount

    def commit(self) -> None:
        self.db.commit()

    def add_folder_if_missing(self, path: str) -> None:
        self.db.execute(
            "INSERT OR IGNORE INTO files(path, kind, size, status)"
            " VALUES (?, 'folder', 0, 'pending')",
            (path,),
        )

    def mark(
        self, path: str, status: str, error: str | None = None, file_ref: str | None = None
    ) -> None:
        if file_ref is not None:
            self.db.execute(
                "UPDATE files SET status=?, error=?, file_ref=? WHERE path=?",
                (status, error, file_ref, path),
            )
        else:
            self.db.execute(
                "UPDATE files SET status=?, error=? WHERE path=?", (status, error, path)
            )

    def reset_failed(self) -> None:
        self.db.execute("UPDATE files SET status='pending', error=NULL WHERE status='failed'")
        self.db.commit()

    def reset_all_pending(self) -> None:
        self.db.execute("UPDATE files SET status='pending', error=NULL WHERE include=1")
        self.db.commit()

    def has_entries(self) -> bool:
        return self.db.execute("SELECT 1 FROM files LIMIT 1").fetchone() is not None

    def file_ref(self, path: str) -> str | None:
        row = self.db.execute("SELECT file_ref FROM files WHERE path=?", (path,)).fetchone()
        return row[0] if row else None

    def mark_duplicates(self) -> int:
        """Flag later copies of identical content (same SHA-256 and size, non-empty files).
        Paths alone never decide: identical names with different content are not duplicates."""
        self.db.execute("UPDATE files SET duplicate_of=NULL")
        cur = self.db.execute(
            "UPDATE files SET duplicate_of = ("
            "  SELECT MIN(f2.path) FROM files f2 WHERE f2.sha256 = files.sha256"
            "  AND f2.size = files.size AND f2.kind='file')"
            " WHERE kind='file' AND size > 0 AND sha256 IS NOT NULL AND path != ("
            "  SELECT MIN(f2.path) FROM files f2 WHERE f2.sha256 = files.sha256"
            "  AND f2.size = files.size AND f2.kind='file')"
        )
        self.db.commit()
        return cur.rowcount

    # -- reads --------------------------------------------------------------------------------
    @staticmethod
    def _entry(row: tuple) -> ManifestEntry:
        path, kind, size, sha, ref, include, version, mtime = row
        return ManifestEntry(path, kind, size, sha, ref, bool(include), version, mtime)

    _COLS = "path, kind, size, sha256, file_ref, include, version, mtime"

    def get(self, path: str) -> ManifestEntry | None:
        sql = f"SELECT {self._COLS} FROM files WHERE path=?"  # noqa: S608 - constants only
        row = self.db.execute(sql, (path,)).fetchone()
        return self._entry(row) if row else None

    def known_size(self, path: str) -> int | None:
        row = self.db.execute("SELECT size FROM files WHERE path=?", (path,)).fetchone()
        return row[0] if row else None

    def iter_all(self, *, only_included: bool = False) -> Iterator[ManifestEntry]:
        """Stream every entry ordered by path (keyset pages; bounded memory)."""
        last = ""
        first = True
        where = " AND include=1" if only_included else ""
        while True:
            cmp = ">=" if first else ">"
            sql = (
                f"SELECT {self._COLS} FROM files WHERE path {cmp} ?{where} ORDER BY path LIMIT 1000"  # noqa: S608,E501
            )
            rows = self.db.execute(sql, (last,)).fetchall()
            if not rows:
                return
            first = False
            for row in rows:
                yield self._entry(row)
            last = rows[-1][0]

    def duplicate_of(self, path: str) -> str | None:
        row = self.db.execute("SELECT duplicate_of FROM files WHERE path=?", (path,)).fetchone()
        return row[0] if row else None

    def next_batch(
        self, after: str, status: str, max_files: int, max_bytes: int, *, folders_first: bool = True
    ) -> list[ManifestEntry]:
        """Next batch of `status` entries with path > `after`, bounded by count and bytes."""
        sql = (
            f"SELECT {self._COLS} FROM files WHERE status=? AND path > ? AND include=1 "  # noqa: S608
            "ORDER BY path LIMIT ?"
        )
        rows = self.db.execute(sql, (status, after, max_files)).fetchall()
        batch: list[ManifestEntry] = []
        total = 0
        for row in rows:
            entry = self._entry(row)
            if batch and total + entry.size > max_bytes:
                break
            batch.append(entry)
            total += entry.size
        return batch

    def counts(self) -> dict[str, int]:
        result = dict.fromkeys(STATUSES, 0)
        for status, count in self.db.execute(
            "SELECT status, COUNT(*) FROM files WHERE include=1 GROUP BY status"
        ):
            result[status] = count
        return result

    def totals(self) -> dict[str, int]:
        row = self.db.execute(
            "SELECT COALESCE(SUM(kind='file'),0), COALESCE(SUM(kind='folder'),0),"
            " COALESCE(SUM(CASE WHEN kind='file' THEN size END),0),"
            " COALESCE(SUM(duplicate_of IS NOT NULL),0), COUNT(*),"
            " COALESCE(SUM(CASE WHEN kind='file' AND include=1 THEN size END),0)"
            " FROM files"
        ).fetchone()
        return {
            "files": row[0],
            "folders": row[1],
            "bytes": row[2],
            "duplicates": row[3],
            "entries": row[4],
            "included_bytes": row[5],
        }

    def failures(self, limit: int = 20) -> list[tuple[str, str]]:
        return [
            (p, e or "")
            for p, e in self.db.execute(
                "SELECT path, error FROM files WHERE status='failed' ORDER BY path LIMIT ?",
                (limit,),
            )
        ]
