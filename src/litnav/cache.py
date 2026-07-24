"""Global SQLite cache for normalized works, discovery results, and downloads."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
import sqlite3
from typing import Iterator, Sequence

from .models import Identifier, Work


SCHEMA_VERSION = 1


def utc_now() -> str:
    """Return a sortable UTC timestamp without sub-second noise."""

    return datetime.now(UTC).replace(microsecond=0).isoformat()


def default_cache_root() -> Path:
    """Resolve Litnav's XDG-compatible global cache directory."""

    import os

    base = os.getenv("XDG_CACHE_HOME")
    return (Path(base).expanduser() if base else Path.home() / ".cache") / "litnav"


class Cache:
    """Own one WAL-enabled connection to Litnav's global metadata cache."""

    def __init__(self, path: Path):
        """Open the cache and migrate its deterministic local schema."""

        self.path = path.expanduser().resolve()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.path, timeout=5.0, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.execute("PRAGMA busy_timeout=5000")
        self._migrate()

    def __enter__(self) -> "Cache":
        """Return this cache for context-managed command execution."""

        return self

    def __exit__(self, *_: object) -> None:
        """Close the connection after a command finishes."""

        self.conn.close()

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Serialize short identity-reconciliation and result-recording writes."""

        self.conn.execute("BEGIN IMMEDIATE")
        try:
            yield self.conn
        except BaseException:
            self.conn.rollback()
            raise
        else:
            self.conn.commit()

    def _migrate(self) -> None:
        """Create the v1 cache without coupling it to any research dossier."""

        statements = (
            "CREATE TABLE IF NOT EXISTS schema_version (version INTEGER NOT NULL)",
            """
            CREATE TABLE IF NOT EXISTS works (
                id INTEGER PRIMARY KEY,
                title TEXT NOT NULL,
                title_norm TEXT NOT NULL,
                authors_json TEXT NOT NULL,
                year INTEGER,
                doi TEXT UNIQUE,
                arxiv_id TEXT UNIQUE,
                openalex_id TEXT UNIQUE,
                s2_id TEXT UNIQUE,
                abstract TEXT,
                venue TEXT,
                url TEXT,
                pdf_url TEXT,
                updated_at TEXT NOT NULL
            )
            """,
            "CREATE INDEX IF NOT EXISTS works_title_idx ON works(title_norm, year)",
            """
            CREATE TABLE IF NOT EXISTS result_sets (
                cache_key TEXT PRIMARY KEY,
                kind TEXT NOT NULL,
                work_ids_json TEXT NOT NULL,
                created_at TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS downloads (
                work_id INTEGER PRIMARY KEY REFERENCES works(id) ON DELETE CASCADE,
                url TEXT NOT NULL,
                path TEXT NOT NULL,
                sha256 TEXT NOT NULL,
                bytes INTEGER NOT NULL,
                downloaded_at TEXT NOT NULL
            )
            """,
        )
        with self.transaction() as conn:
            for statement in statements:
                conn.execute(statement)
            row = conn.execute("SELECT MAX(version) FROM schema_version").fetchone()
            version = int(row[0]) if row and row[0] is not None else 0
            if version > SCHEMA_VERSION:
                raise RuntimeError(f"cache schema {version} is newer than Litnav")
            if version == 0:
                conn.execute("INSERT INTO schema_version(version) VALUES (?)", (SCHEMA_VERSION,))

    @staticmethod
    def _row_to_work(row: sqlite3.Row) -> Work:
        """Reconstruct normalized public metadata from one cache row."""

        return Work(
            title=row["title"],
            authors=tuple(json.loads(row["authors_json"])),
            year=row["year"],
            doi=row["doi"],
            arxiv_id=row["arxiv_id"],
            openalex_id=row["openalex_id"],
            s2_id=row["s2_id"],
            abstract=row["abstract"],
            venue=row["venue"],
            url=row["url"],
            pdf_url=row["pdf_url"],
        )

    def _matching_row(self, work: Work) -> sqlite3.Row | None:
        """Find a directly bridged record, then conservatively fall back to title."""

        for column, value in (
            ("doi", work.doi),
            ("arxiv_id", work.arxiv_id),
            ("openalex_id", work.openalex_id),
            ("s2_id", work.s2_id),
        ):
            if value:
                row = self.conn.execute(
                    f"SELECT * FROM works WHERE {column} = ?", (value,)
                ).fetchone()
                if row:
                    return row
        rows = self.conn.execute(
            "SELECT * FROM works WHERE title_norm = ? ORDER BY id", (work.title_norm,)
        ).fetchall()
        for row in rows:
            existing = self._row_to_work(row)
            if any(
                left and right and left != right
                for left, right in (
                    (existing.doi, work.doi),
                    (existing.arxiv_id, work.arxiv_id),
                    (existing.openalex_id, work.openalex_id),
                    (existing.s2_id, work.s2_id),
                )
            ):
                continue
            if existing.year == work.year:
                return row
            if existing.year and work.year and abs(existing.year - work.year) > 1:
                continue
            existing_surnames = {
                author.casefold().split()[-1] for author in existing.authors if author.split()
            }
            incoming_surnames = {
                author.casefold().split()[-1] for author in work.authors if author.split()
            }
            if existing_surnames and incoming_surnames and existing_surnames & incoming_surnames:
                return row
        return None

    def upsert_work(self, work: Work, *, prefer_incoming: bool = False) -> int:
        """Merge one normalized work and return its stable local integer ID."""

        with self.transaction() as conn:
            row = self._matching_row(work)
            if row:
                existing = self._row_to_work(row)
                merged = work.merge(existing) if prefer_incoming else existing.merge(work)
            else:
                merged = work
            values = (
                merged.title,
                merged.title_norm,
                json.dumps(merged.authors, ensure_ascii=False, separators=(",", ":")),
                merged.year,
                merged.doi,
                merged.arxiv_id,
                merged.openalex_id,
                merged.s2_id,
                merged.abstract,
                merged.venue,
                merged.url,
                merged.pdf_url,
                utc_now(),
            )
            if row:
                conn.execute(
                    """
                    UPDATE works SET title=?, title_norm=?, authors_json=?, year=?, doi=?,
                        arxiv_id=?, openalex_id=?, s2_id=?, abstract=?, venue=?, url=?,
                        pdf_url=?, updated_at=? WHERE id=?
                    """,
                    (*values, int(row["id"])),
                )
                return int(row["id"])
            cursor = conn.execute(
                """
                INSERT INTO works(
                    title,title_norm,authors_json,year,doi,arxiv_id,openalex_id,s2_id,
                    abstract,venue,url,pdf_url,updated_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                values,
            )
            return int(cursor.lastrowid)

    def upsert_many(
        self, works: Sequence[Work], *, prefer_incoming: bool = False
    ) -> list[int]:
        """Store a deterministic ordered sequence of reconciled works."""

        return [self.upsert_work(work, prefer_incoming=prefer_incoming) for work in works]

    def get_work(self, identifier: Identifier) -> tuple[int, Work] | None:
        """Resolve one external identifier from local cache without network I/O."""

        column = {
            "doi": "doi",
            "arxiv": "arxiv_id",
            "openalex": "openalex_id",
            "s2": "s2_id",
        }.get(identifier.kind)
        if identifier.kind == "corpus":
            return None
        if not column:
            return None
        row = self.conn.execute(
            f"SELECT * FROM works WHERE {column} = ?", (identifier.value,)
        ).fetchone()
        return (int(row["id"]), self._row_to_work(row)) if row else None

    def work_for_id(self, work_id: int) -> Work:
        """Load one cached work by its internal result-set reference."""

        row = self.conn.execute("SELECT * FROM works WHERE id = ?", (work_id,)).fetchone()
        if not row:
            raise KeyError(f"cached work not found: {work_id}")
        return self._row_to_work(row)

    def put_result_set(self, key: str, kind: str, works: Sequence[Work]) -> None:
        """Atomically cache an ordered search, graph, or recommendation result."""

        work_ids = list(dict.fromkeys(self.upsert_many(works)))
        with self.transaction() as conn:
            conn.execute(
                """
                INSERT INTO result_sets(cache_key,kind,work_ids_json,created_at)
                VALUES (?,?,?,?)
                ON CONFLICT(cache_key) DO UPDATE SET
                    kind=excluded.kind,
                    work_ids_json=excluded.work_ids_json,
                    created_at=excluded.created_at
                """,
                (key, kind, json.dumps(work_ids, separators=(",", ":")), utc_now()),
            )

    def get_result_set(self, key: str, *, ttl_hours: int) -> list[Work] | None:
        """Return a fresh ordered result set, or None when missing or expired."""

        row = self.conn.execute(
            "SELECT work_ids_json,created_at FROM result_sets WHERE cache_key = ?", (key,)
        ).fetchone()
        if not row:
            return None
        created = datetime.fromisoformat(str(row["created_at"]))
        if datetime.now(UTC) - created > timedelta(hours=ttl_hours):
            return None
        return [self.work_for_id(int(work_id)) for work_id in json.loads(row["work_ids_json"])]

    def record_download(
        self, work_id: int, *, url: str, path: Path, sha256: str, size: int
    ) -> None:
        """Persist a verified PDF's location and digest."""

        with self.transaction() as conn:
            conn.execute(
                """
                INSERT INTO downloads(work_id,url,path,sha256,bytes,downloaded_at)
                VALUES (?,?,?,?,?,?)
                ON CONFLICT(work_id) DO UPDATE SET
                    url=excluded.url,path=excluded.path,sha256=excluded.sha256,
                    bytes=excluded.bytes,downloaded_at=excluded.downloaded_at
                """,
                (work_id, url, str(path), sha256, size, utc_now()),
            )

    def stats(self) -> dict[str, int]:
        """Return small cache cardinalities suitable for doctor and shell output."""

        return {
            "works": int(self.conn.execute("SELECT COUNT(*) FROM works").fetchone()[0]),
            "result_sets": int(self.conn.execute("SELECT COUNT(*) FROM result_sets").fetchone()[0]),
            "downloads": int(self.conn.execute("SELECT COUNT(*) FROM downloads").fetchone()[0]),
        }

    def prune(self, *, days: int) -> dict[str, int]:
        """Remove stale query/graph result sets while retaining normalized works."""

        cutoff = (datetime.now(UTC) - timedelta(days=days)).replace(microsecond=0).isoformat()
        with self.transaction() as conn:
            cursor = conn.execute("DELETE FROM result_sets WHERE created_at < ?", (cutoff,))
        return {"result_sets_removed": int(cursor.rowcount)}
