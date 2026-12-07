"""Business logic for project quotas and deduplicated backup accounting.

Accounting is *incremental*.  Materialised state lives in ``block_sharers``
(one row per digest/referencing-project holding that project's share) and
``project_usage`` (the per-project total).  The raw ``refs`` ledger stays the
source of truth for which backups reference which blocks.

Quota cost of a registration is therefore computed only from the manifest's
own blocks plus the registering project's current total:

* a block the project already references (via any of its other backups) is an
  unchanged block -- its apportionment is reused as-is and contributes
  nothing extra;
* a block the project references for the first time is the only kind whose
  sharer set changes, so only those blocks get their shares recomputed.

Deletion mirrors this: when the deleted backup was the project's last
reference to a block the block is reapportioned among the remaining sharers;
otherwise every share of that block stays untouched.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from typing import Any

import sqlite3

from .db import Database
from .schemas import BackupCreate, BackupOut, BlockSpec

# Bump when the materialised accounting layout changes.  Stored in meta so a
# restart against an existing volume skips the rebuild entirely.
ACCOUNTING_VERSION = "2"
META_VERSION_KEY = "accounting_version"


class ServiceError(Exception):
    status_code = 400
    code = "ERROR"

    def __init__(self, message: str, **extra: Any) -> None:
        super().__init__(message)
        self.message = message
        self.extra = extra

    def payload(self) -> dict[str, Any]:
        return {"code": self.code, "message": self.message, **self.extra}


class ProjectExists(ServiceError):
    status_code = 409
    code = "PROJECT_EXISTS"


class ProjectNotFound(ServiceError):
    status_code = 404
    code = "PROJECT_NOT_FOUND"


class BackupNotFound(ServiceError):
    status_code = 404
    code = "BACKUP_NOT_FOUND"


class BackupConflict(ServiceError):
    status_code = 409
    code = "BACKUP_CONFLICT"


class DigestLengthConflict(ServiceError):
    status_code = 409
    code = "DIGEST_LENGTH_CONFLICT"


class QuotaExceeded(ServiceError):
    status_code = 409
    code = "QUOTA_EXCEEDED"


def canonical_manifest(backup: BackupCreate) -> str:
    """Order-preserving canonical form used both for storage and identity."""
    return json.dumps(
        {
            "project_id": backup.project_id,
            "blocks": [{"digest": b.digest, "length": b.length} for b in backup.blocks],
        },
        sort_keys=True,
        separators=(",", ":"),
    )


def manifest_digest(canonical: str) -> str:
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def _block_shares(length: int, project_ids: list[str]) -> dict[str, int]:
    """Equal split of one block; remainder goes to lowest ids in id order."""
    projects = sorted(project_ids)
    count = len(projects)
    base, remainder = divmod(length, count)
    return {pid: base + (1 if index < remainder else 0) for index, pid in enumerate(projects)}


def rebuild_accounting(conn: sqlite3.Connection) -> None:
    """Recompute all materialised shares/usage from the raw refs ledger.

    Runs once per volume (fresh database, or a pre-materialisation database
    created by an older release); ordinary startup never calls this.
    """
    conn.execute("DELETE FROM block_sharers")
    conn.execute("DELETE FROM project_usage")

    rows = conn.execute(
        "SELECT r.digest AS digest, bl.length AS length, bk.project_id AS project_id "
        "FROM refs r "
        "JOIN backups bk ON bk.backup_id = r.backup_id "
        "JOIN blocks bl ON bl.digest = r.digest "
        "GROUP BY r.digest, bk.project_id"
    ).fetchall()

    per_block: dict[str, dict[str, Any]] = {}
    for row in rows:
        entry = per_block.setdefault(row["digest"], {"length": row["length"], "projects": []})
        entry["projects"].append(row["project_id"])

    totals: dict[str, int] = {}
    for digest, entry in per_block.items():
        shares = _block_shares(int(entry["length"]), entry["projects"])
        conn.executemany(
            "INSERT INTO block_sharers (digest, project_id, share_bytes) VALUES (?, ?, ?)",
            [(digest, pid, share) for pid, share in shares.items()],
        )
        for pid, share in shares.items():
            totals[pid] = totals.get(pid, 0) + share

    conn.executemany(
        "INSERT INTO project_usage (project_id, used_bytes) VALUES (?, ?)",
        list(totals.items()),
    )
    conn.execute(
        "INSERT INTO meta (key, value) VALUES (?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        (META_VERSION_KEY, ACCOUNTING_VERSION),
    )


def ensure_accounting(conn: sqlite3.Connection) -> None:
    """Build the materialised state only when the volume lacks a current one."""
    row = conn.execute(
        "SELECT value FROM meta WHERE key = ?", (META_VERSION_KEY,)
    ).fetchone()
    if row is None or row["value"] != ACCOUNTING_VERSION:
        rebuild_accounting(conn)


def _usage_for(conn: sqlite3.Connection, project_id: str) -> int:
    row = conn.execute(
        "SELECT used_bytes FROM project_usage WHERE project_id = ?", (project_id,)
    ).fetchone()
    return int(row["used_bytes"]) if row is not None else 0


def _apply_usage_delta(conn: sqlite3.Connection, project_id: str, delta: int) -> None:
    if delta == 0:
        return
    # Compute the new total in the statement itself: applying a negative delta
    # through a raw "used + ?" expression would violate the non-negativity
    # CHECK before the conflict clause resolves.
    conn.execute(
        "INSERT INTO project_usage (project_id, used_bytes) "
        "VALUES (?, MAX(0, ?)) "
        "ON CONFLICT(project_id) DO UPDATE SET "
        "used_bytes = MAX(0, project_usage.used_bytes + ?)",
        (project_id, delta, delta),
    )


def _add_sharer(conn: sqlite3.Connection, digest: str, length: int, new_project: str) -> None:
    """First reference of ``digest`` by ``new_project``: reapportion the block.

    Existing sharers keep their rows unless the equal split changes; the new
    sharer's row is inserted.  Every per-project usage delta is applied.
    """
    rows = conn.execute(
        "SELECT project_id, share_bytes FROM block_sharers WHERE digest = ?",
        (digest,),
    ).fetchall()
    old_shares = {row["project_id"]: int(row["share_bytes"]) for row in rows}
    new_shares = _block_shares(length, [*old_shares, new_project])

    for pid, share in new_shares.items():
        conn.execute(
            "INSERT INTO block_sharers (digest, project_id, share_bytes) VALUES (?, ?, ?) "
            "ON CONFLICT(digest, project_id) DO UPDATE SET share_bytes = excluded.share_bytes",
            (digest, pid, share),
        )
        _apply_usage_delta(conn, pid, share - old_shares.get(pid, 0))


def _remove_sharer(conn: sqlite3.Connection, digest: str, leaving_project: str) -> None:
    """Last reference of ``digest`` by ``leaving_project`` goes away.

    With no sharers left the block's share rows are simply dropped.  Otherwise
    the remaining projects split the full block length again.
    """
    rows = conn.execute(
        "SELECT project_id, share_bytes FROM block_sharers WHERE digest = ?",
        (digest,),
    ).fetchall()
    old_shares = {row["project_id"]: int(row["share_bytes"]) for row in rows}
    leaving_share = old_shares.pop(leaving_project, 0)

    if not old_shares:
        conn.execute("DELETE FROM block_sharers WHERE digest = ?", (digest,))
        _apply_usage_delta(conn, leaving_project, -leaving_share)
        return

    length = int(
        conn.execute("SELECT length FROM blocks WHERE digest = ?", (digest,)).fetchone()["length"]
    )
    new_shares = _block_shares(length, list(old_shares))
    conn.execute(
        "DELETE FROM block_sharers WHERE digest = ? AND project_id = ?",
        (digest, leaving_project),
    )
    for pid, share in new_shares.items():
        conn.execute(
            "INSERT INTO block_sharers (digest, project_id, share_bytes) VALUES (?, ?, ?) "
            "ON CONFLICT(digest, project_id) DO UPDATE SET share_bytes = excluded.share_bytes",
            (digest, pid, share),
        )
        _apply_usage_delta(conn, pid, share - old_shares.get(pid, 0))
    _apply_usage_delta(conn, leaving_project, -leaving_share)


def _usage_snapshot(conn: sqlite3.Connection, project_id: str) -> dict[str, Any]:
    project = conn.execute(
        "SELECT quota_bytes FROM projects WHERE id = ?", (project_id,)
    ).fetchone()
    if project is None:
        raise ProjectNotFound(f"project {project_id!r} is not registered")
    shares = conn.execute(
        "SELECT s.digest AS digest, b.length AS length, s.share_bytes AS share_bytes, "
        "(SELECT COUNT(*) FROM block_sharers c WHERE c.digest = s.digest) AS sharer_count "
        "FROM block_sharers s JOIN blocks b ON b.digest = s.digest "
        "WHERE s.project_id = ? ORDER BY s.digest",
        (project_id,),
    ).fetchall()
    quota = int(project["quota_bytes"])
    used = sum(int(row["share_bytes"]) for row in shares)
    return {
        "project_id": project_id,
        "quota_bytes": quota,
        "used_bytes": used,
        "remaining_bytes": quota - used,
        "referenced_blocks": len(shares),
        "shares": [
            {
                "digest": row["digest"],
                "length": int(row["length"]),
                "sharer_count": int(row["sharer_count"]),
                "share_bytes": int(row["share_bytes"]),
            }
            for row in shares
        ],
    }


def _blocks_of(canonical: str) -> list[BlockSpec]:
    parsed = json.loads(canonical)
    return [BlockSpec(**block) for block in parsed["blocks"]]


def _validate_manifest_blocks(blocks: list[BlockSpec]) -> None:
    seen: dict[str, int] = {}
    for block in blocks:
        if block.digest in seen and seen[block.digest] != block.length:
            raise DigestLengthConflict(
                f"manifest lists digest {block.digest!r} with lengths "
                f"{seen[block.digest]} and {block.length}"
            )
        seen[block.digest] = block.length


def create_project(db: Database, project_id: str, quota_bytes: int) -> dict[str, Any]:
    with db.transaction(write=True) as conn:
        ensure_accounting(conn)
        existing = conn.execute(
            "SELECT quota_bytes FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        if existing is not None:
            raise ProjectExists(
                f"project {project_id!r} already exists",
                existing_quota_bytes=int(existing["quota_bytes"]),
            )
        conn.execute(
            "INSERT INTO projects (id, quota_bytes) VALUES (?, ?)",
            (project_id, quota_bytes),
        )
        conn.execute(
            "INSERT INTO project_usage (project_id, used_bytes) VALUES (?, 0)",
            (project_id,),
        )
    return {"project_id": project_id, "quota_bytes": quota_bytes}


def register_backup(db: Database, backup: BackupCreate) -> tuple[BackupOut, bool]:
    canonical = canonical_manifest(backup)
    hash_ = manifest_digest(canonical)
    _validate_manifest_blocks(backup.blocks)

    with db.transaction(write=True) as conn:
        ensure_accounting(conn)
        project = conn.execute(
            "SELECT quota_bytes FROM projects WHERE id = ?", (backup.project_id,)
        ).fetchone()
        if project is None:
            raise ProjectNotFound(f"project {backup.project_id!r} is not registered")

        existing = conn.execute(
            "SELECT project_id, manifest_hash, manifest_json, created_at "
            "FROM backups WHERE backup_id = ?",
            (backup.backup_id,),
        ).fetchone()

        # Replays (and rejected requests below) leave the materialised usage
        # exactly as it was: this branch performs no writes at all.
        if existing is not None:
            if existing["manifest_hash"] != hash_:
                raise BackupConflict(
                    f"backup id {backup.backup_id!r} is already registered with a different manifest",
                    existing_project_id=existing["project_id"],
                )
            replay = BackupOut(
                backup_id=backup.backup_id,
                project_id=existing["project_id"],
                blocks=_blocks_of(existing["manifest_json"]),
                created_at=existing["created_at"],
                idempotent_replay=True,
            )
            return replay, True

        # De-duplicate the manifest itself; order preserved for identity only.
        manifest_blocks: dict[str, int] = {}
        for block in backup.blocks:
            manifest_blocks.setdefault(block.digest, block.length)

        # Cross-check every manifest digest against the global block registry
        # and gather the lengths of the blocks this project newly references.
        new_blocks: dict[str, int] = {}
        for digest, length in manifest_blocks.items():
            known = conn.execute(
                "SELECT length FROM blocks WHERE digest = ?", (digest,)
            ).fetchone()
            if known is not None and int(known["length"]) != length:
                raise DigestLengthConflict(
                    f"digest {digest!r} is stored with length {int(known['length'])}, "
                    f"manifest says {length}"
                )
            if known is None:
                new_blocks[digest] = length
                continue
            sharer = conn.execute(
                "SELECT 1 FROM block_sharers WHERE digest = ? AND project_id = ?",
                (digest, backup.project_id),
            ).fetchone()
            if sharer is None:
                new_blocks[digest] = length

        # Quota check from the current total plus only the newly-referenced
        # blocks.  Unchanged blocks reuse their stored shares untouched: a
        # manifest made solely of blocks this project already references does
        # not move the total and is admitted even if the project is over quota.
        projected_used = _usage_for(conn, backup.project_id)
        if new_blocks:
            for digest, length in new_blocks.items():
                sharer_rows = conn.execute(
                    "SELECT project_id FROM block_sharers WHERE digest = ?",
                    (digest,),
                ).fetchall()
                if not sharer_rows:
                    # Brand-new block: this project pays the whole length alone.
                    projected_used += length
                else:
                    # Exact post-registration split, remainder rule included.
                    shares = _block_shares(
                        length,
                        [row["project_id"] for row in sharer_rows] + [backup.project_id],
                    )
                    projected_used += shares[backup.project_id]

        quota = int(project["quota_bytes"])
        if new_blocks and projected_used > quota:
            # No statement mutated anything yet, but roll back for uniformity.
            raise QuotaExceeded(
                f"registering {backup.backup_id!r} would use {projected_used} bytes, "
                f"over quota {quota}",
                project_id=backup.project_id,
                quota_bytes=quota,
                projected_used_bytes=projected_used,
                over_by_bytes=projected_used - quota,
            )

        created_at = now_iso()
        for digest, length in new_blocks.items():
            conn.execute(
                "INSERT OR IGNORE INTO blocks (digest, length) VALUES (?, ?)",
                (digest, length),
            )
        conn.execute(
            "INSERT INTO backups (backup_id, project_id, manifest_hash, manifest_json, created_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (backup.backup_id, backup.project_id, hash_, canonical, created_at),
        )
        conn.executemany(
            "INSERT OR IGNORE INTO refs (backup_id, digest) VALUES (?, ?)",
            [(backup.backup_id, digest) for digest in manifest_blocks],
        )

        # Only first-time blocks for this project change any apportionment.
        for digest, length in new_blocks.items():
            _add_sharer(conn, digest, length, backup.project_id)

    return (
        BackupOut(
            backup_id=backup.backup_id,
            project_id=backup.project_id,
            blocks=backup.blocks,
            created_at=created_at,
            idempotent_replay=False,
        ),
        False,
    )


def get_backup(db: Database, backup_id: str) -> BackupOut:
    with db.transaction() as conn:
        row = conn.execute(
            "SELECT project_id, manifest_json, created_at FROM backups WHERE backup_id = ?",
            (backup_id,),
        ).fetchone()
    if row is None:
        raise BackupNotFound(f"backup {backup_id!r} is not registered")
    return BackupOut(
        backup_id=backup_id,
        project_id=row["project_id"],
        blocks=_blocks_of(row["manifest_json"]),
        created_at=row["created_at"],
    )


def delete_backup(db: Database, backup_id: str) -> dict[str, Any]:
    with db.transaction(write=True) as conn:
        ensure_accounting(conn)
        row = conn.execute(
            "SELECT project_id FROM backups WHERE backup_id = ?", (backup_id,)
        ).fetchone()
        if row is None:
            raise BackupNotFound(f"backup {backup_id!r} is not registered")

        project_id = row["project_id"]
        before_used = _usage_for(conn, project_id)

        # Digests for which this backup was the project's last reference: only
        # those blocks need their shares adjusted.
        last_ref_rows = conn.execute(
            "SELECT r.digest AS digest FROM refs r "
            "WHERE r.backup_id = ? "
            "AND NOT EXISTS ( "
            "    SELECT 1 FROM refs r2 JOIN backups b2 ON b2.backup_id = r2.backup_id "
            "    WHERE r2.digest = r.digest AND b2.project_id = ? AND r2.backup_id != ? "
            ")",
            (backup_id, project_id, backup_id),
        ).fetchall()

        conn.execute("DELETE FROM refs WHERE backup_id = ?", (backup_id,))
        conn.execute("DELETE FROM backups WHERE backup_id = ?", (backup_id,))
        # Deliberately no quota re-check: remaining projects may exceed quota.

        for row_ in last_ref_rows:
            _remove_sharer(conn, row_["digest"], project_id)

        after = _usage_snapshot(conn, project_id)

    return {
        "backup_id": backup_id,
        "project_id": project_id,
        "deleted": True,
        "released_bytes": before_used - after["used_bytes"],
        "usage": after,
    }


def get_usage(db: Database, project_id: str) -> dict[str, Any]:
    with db.transaction() as conn:
        ensure_accounting(conn)
        return _usage_snapshot(conn, project_id)
