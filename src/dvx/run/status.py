"""Local artifact status tracking with SQLite.

Tracks mtime and hash of artifacts locally to avoid redundant hash computations.
This is host-local state (not committed to git) that caches the result of
expensive hash computations.

The key insight: if an artifact's mtime hasn't changed since we last hashed it,
we can assume the hash is still valid. This avoids O(file_size) hash computation
on every freshness check.

Usage:
    status_db = ArtifactStatusDB()  # uses .dvc/dvx.db by default

    # Check if we have a cached hash for an artifact
    cached = status_db.get(path)
    if cached and cached.mtime == current_mtime:
        # Use cached hash, skip computation
        hash = cached.hash
    else:
        # Compute hash, update cache
        hash = compute_md5(path)
        status_db.set(path, mtime=current_mtime, hash_value=hash, size=size)
"""

import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from threading import Lock, local


@dataclass
class ArtifactStatus:
    """Cached status of an artifact."""

    path: str
    mtime: float
    hash: str
    size: int
    updated_at: float


class ArtifactStatusDB:
    """SQLite-based artifact status cache.

    Thread-safe via per-thread connections. Uses WAL mode for better
    concurrent read/write performance.
    """

    def __init__(self, db_path: Path | None = None):
        """Initialize the status database.

        Args:
            db_path: Path to SQLite database. Defaults to .dvc/dvx.db
                     in the current directory (or nearest .dvc parent).
        """
        if db_path is None:
            db_path = self._find_db_path()
        self.db_path = db_path
        self._local = local()  # Thread-local storage for connections
        # One-shot init: enable WAL on the file and create schema. WAL mode
        # is persistent in the file, so subsequent per-thread connections
        # inherit it without re-running `PRAGMA journal_mode=WAL` (which
        # requires an exclusive lock and ignores `busy_timeout`, racing on
        # cold start when multiple threads each open their own connection).
        self._init_db()

    def _find_db_path(self) -> Path:
        """Find or create .dvc/dvx.db path."""
        # Look for .dvc directory starting from cwd and going up
        cwd = Path.cwd()
        for parent in [cwd, *cwd.parents]:
            dvc_dir = parent / ".dvc"
            if dvc_dir.is_dir():
                return dvc_dir / "dvx.db"
        # Fall back to cwd/.dvc/dvx.db (will be created)
        return cwd / ".dvc" / "dvx.db"

    def _init_db(self) -> None:
        """Run one-shot DB setup: WAL mode + schema. Idempotent."""
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(self.db_path), timeout=30.0, isolation_level=None)
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS artifact_status (
                    path TEXT PRIMARY KEY,
                    mtime REAL NOT NULL,
                    hash TEXT NOT NULL,
                    size INTEGER NOT NULL,
                    updated_at REAL NOT NULL
                )
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_artifact_status_path
                ON artifact_status(path)
            """)
        finally:
            conn.close()

    def _get_connection(self) -> sqlite3.Connection:
        """Get thread-local database connection.

        WAL mode is already set persistently on the file (see ``_init_db``).
        Per-thread connections only need ``timeout`` (= ``busy_timeout``)
        for serializing writers under contention.
        """
        if not hasattr(self._local, "conn") or self._local.conn is None:
            conn = sqlite3.connect(
                str(self.db_path),
                timeout=30.0,  # busy_timeout — wait up to 30s for write locks
                isolation_level=None,  # Autocommit mode
            )
            conn.execute("PRAGMA foreign_keys=ON")
            self._local.conn = conn
        return self._local.conn

    def get(self, path: str | Path) -> ArtifactStatus | None:
        """Get cached status for an artifact.

        Args:
            path: Path to the artifact (relative or absolute)

        Returns:
            ArtifactStatus if cached, None otherwise
        """
        path_str = str(path)
        conn = self._get_connection()
        cursor = conn.execute(
            "SELECT path, mtime, hash, size, updated_at FROM artifact_status WHERE path = ?",
            (path_str,),
        )
        row = cursor.fetchone()
        if row is None:
            return None
        return ArtifactStatus(
            path=row[0],
            mtime=row[1],
            hash=row[2],
            size=row[3],
            updated_at=row[4],
        )

    def set(
        self,
        path: str | Path,
        mtime: float,
        hash_value: str,
        size: int,
    ) -> None:
        """Set or update cached status for an artifact.

        Args:
            path: Path to the artifact
            mtime: File modification time
            hash_value: MD5 hash of the artifact
            size: Size in bytes
        """
        path_str = str(path)
        conn = self._get_connection()
        conn.execute(
            """
            INSERT OR REPLACE INTO artifact_status (path, mtime, hash, size, updated_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (path_str, mtime, hash_value, size, time.time()),
        )

    def delete(self, path: str | Path) -> bool:
        """Delete cached status for an artifact.

        Args:
            path: Path to the artifact

        Returns:
            True if a record was deleted, False otherwise
        """
        path_str = str(path)
        conn = self._get_connection()
        cursor = conn.execute(
            "DELETE FROM artifact_status WHERE path = ?",
            (path_str,),
        )
        return cursor.rowcount > 0

    def clear(self) -> int:
        """Clear all cached status records.

        Returns:
            Number of records deleted
        """
        conn = self._get_connection()
        cursor = conn.execute("DELETE FROM artifact_status")
        return cursor.rowcount

    def close(self):
        """Close the database connection."""
        if hasattr(self._local, "conn") and self._local.conn is not None:
            self._local.conn.close()
            self._local.conn = None


# Module-level singleton for convenience
_default_db: ArtifactStatusDB | None = None
_default_db_lock = Lock()


def get_status_db() -> ArtifactStatusDB:
    """Get the default status database instance.

    Thread-safe via double-checked locking — multiple worker threads
    can race here on cold start, and racing constructors used to fight
    over ``PRAGMA journal_mode=WAL`` (which ignores ``busy_timeout``)
    and surface as ``database is locked``.
    """
    global _default_db
    if _default_db is None:
        with _default_db_lock:
            if _default_db is None:
                _default_db = ArtifactStatusDB()
    return _default_db


def get_artifact_hash_cached(
    path: Path,
    compute_hash_fn,
) -> tuple[str, int, bool]:
    """Get artifact hash, using cache if mtime unchanged.

    Args:
        path: Path to the artifact
        compute_hash_fn: Function to compute hash if needed (path -> str)

    Returns:
        Tuple of (hash, size, was_cached)
    """
    db = get_status_db()
    path_str = str(path)

    # Get current mtime and size
    try:
        if path.is_file():
            stat = path.stat()
            current_mtime = stat.st_mtime
            current_size = stat.st_size
        elif path.is_dir():
            # Key on the max mtime over the tree's files AND directories, plus
            # total size. A file edit advances that file's mtime; adding or
            # removing an entry advances its parent directory's own mtime. Keying
            # on file mtimes alone missed removing a non-newest file (e.g. a
            # stale zero-byte `.tmp`): max file mtime and total size both stay
            # put, so `status` returned the old hash until an unrelated file was
            # touched. Including directory mtimes catches add/remove at any depth.
            current_mtime = path.stat().st_mtime
            current_size = 0
            for f in path.rglob("*"):
                try:
                    fstat = f.stat()
                except OSError:
                    continue  # broken symlink / racing removal — skip
                current_mtime = max(current_mtime, fstat.st_mtime)
                if f.is_file():
                    current_size += fstat.st_size
        else:
            return None, 0, False
    except FileNotFoundError:
        return None, 0, False

    # Check cache. Compare size too: an in-place edit that changes a file's size
    # without advancing its mtime would otherwise reuse a stale hash.
    cached = db.get(path_str)
    if cached is not None and cached.mtime == current_mtime and cached.size == current_size:
        # Cache hit - mtime and size unchanged, assume hash is still valid
        return cached.hash, cached.size, True

    # Cache miss - compute hash
    hash_value = compute_hash_fn(path)

    # Update cache
    db.set(path_str, mtime=current_mtime, hash_value=hash_value, size=current_size)

    return hash_value, current_size, False
