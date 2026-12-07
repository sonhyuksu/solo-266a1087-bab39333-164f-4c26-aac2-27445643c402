"""Tests for the materialised, incremental accounting tables.

These cover the new requirements directly:

* registrations of unrelated backups must not scan the whole refs ledger;
* restart against the same volume must not rebuild accounting state;
* shares change only on a project's first/last reference to a block;
* rejected manifests and idempotent replays leave usage untouched;
* deletion may push another project over quota, and later admissions use the
  new shares.
"""

from __future__ import annotations

import re
import threading

import pytest
from fastapi.testclient import TestClient

from app import service
from app.db import Database
from app.main import create_app


@pytest.fixture()
def client(tmp_path):
    db_path = tmp_path / "test.db"
    app = create_app(str(db_path))
    with TestClient(app) as c:
        yield c


def make_project(client, pid, quota=1_000_000):
    r = client.post("/projects", json={"project_id": pid, "quota_bytes": quota})
    assert r.status_code == 201, r.text


def register(client, bid, pid, blocks):
    return client.post(
        "/backups",
        json={
            "backup_id": bid,
            "project_id": pid,
            "blocks": [{"digest": d, "length": n} for d, n in blocks],
        },
    )


class TracingDatabase(Database):
    """Database that records every SQL statement executed on its connections."""

    def __init__(self, path, sink):
        super().__init__(path)
        self.sink = sink

    def connect(self):
        conn = super().connect()
        original_execute = conn.execute
        original_executemany = conn.executemany
        sink = self.sink

        def traced_execute(sql, *args, **kwargs):
            sink.append(_normalize(sql))
            return original_execute(sql, *args, **kwargs)

        def traced_executemany(sql, *args, **kwargs):
            sink.append(_normalize(sql))
            return original_executemany(sql, *args, **kwargs)

        conn.execute = traced_execute
        conn.executemany = traced_executemany
        return conn


def _normalize(sql: str) -> str:
    return re.sub(r"\s+", " ", sql).strip().lower()


def _full_refs_scans(statements: list[str]) -> list[str]:
    """Statements that read the refs ledger without a point lookup."""
    return [
        sql
        for sql in statements
        if re.search(r"\bfrom refs\b", sql)
        and not re.search(r"\bwhere\b.*backup_id\s*=\s*\?", sql)
    ]


def test_registration_reads_do_not_grow_with_registry_size(tmp_path):
    """A small manifest in a big registry performs no whole-refs scan."""
    db_path = tmp_path / "trace.db"
    statements: list[str] = []
    database = TracingDatabase(db_path, statements)
    app = create_app(str(db_path))
    app.state.db = database  # lifespan.initialize() then uses the tracer

    with TestClient(app) as c:
        make_project(c, "small", 10_000)
        make_project(c, "other", 10_000_000)

        # Grow the registry: many unrelated projects, backups and references.
        for i in range(40):
            make_project(c, f"bulk-{i}", 10_000_000)
            r = register(
                c,
                f"bulk-b-{i}",
                f"bulk-{i}",
                [(f"bulk-d-{i}-{k}", 100) for k in range(10)],
            )
            assert r.status_code == 201, r.text

        # Small registry baseline: one small backup referencing one block.
        statements.clear()
        r = register(c, "small-1", "small", [("small-a", 100)])
        assert r.status_code == 201, r.text
        small_scans = _full_refs_scans(statements)
        assert small_scans == []  # no ledger-wide scan at all
        small_statement_count = len(statements)

        # Add a lot more unrelated history, then register another equally
        # small manifest.  The set of statements must stay identical in shape.
        for i in range(40, 90):
            make_project(c, f"bulk-{i}", 10_000_000)
            r = register(
                c,
                f"bulk-b-{i}",
                f"bulk-{i}",
                [(f"bulk-d-{i}-{k}", 100) for k in range(10)],
            )
            assert r.status_code == 201, r.text

        statements.clear()
        r = register(c, "small-2", "small", [("small-b", 100)])
        assert r.status_code == 201, r.text
        large_scans = _full_refs_scans(statements)
        assert large_scans == []
        # Same number of SQL round-trips: nothing O(registry-size) was read.
        assert len(statements) == small_statement_count


def test_restart_with_same_volume_does_not_rebuild(tmp_path, monkeypatch):
    db_path = tmp_path / "persist.db"

    calls = {"n": 0}
    original = service.rebuild_accounting

    def counting_rebuild(conn):
        calls["n"] += 1
        return original(conn)

    monkeypatch.setattr(service, "rebuild_accounting", counting_rebuild)

    app = create_app(str(db_path))
    with TestClient(app) as c:
        make_project(c, "p1", 1000)
        assert register(c, "b1", "p1", [("a", 100)]).status_code == 201
    assert calls["n"] == 1  # fresh volume: one build

    # Simulate a container restart: new app instance, same on-disk volume.
    app2 = create_app(str(db_path))
    with TestClient(app2) as c2:
        assert calls["n"] == 1  # no rescan on restart
        usage = c2.get("/projects/p1/usage").json()
        assert usage["used_bytes"] == 100
        assert register(c2, "b2", "p1", [("b", 50)]).status_code == 201
        assert c2.get("/projects/p1/usage").json()["used_bytes"] == 150
    assert calls["n"] == 1


def test_shares_change_only_on_first_and_last_reference(client):
    make_project(client, "p1", 10_000)
    make_project(client, "p2", 10_000)
    # p1 references block "a" in two backups.
    assert register(client, "b1", "p1", [("a", 100)]).status_code == 201
    assert register(client, "b2", "p1", [("a", 100), ("c", 30)]).status_code == 201
    assert client.get("/projects/p1/usage").json()["used_bytes"] == 130

    # p2 joins block "a": p1's share drops 100 -> 50 (c stays 30).
    assert register(client, "b3", "p2", [("a", 100)]).status_code == 201
    u1 = client.get("/projects/p1/usage").json()
    assert u1["used_bytes"] == 80
    a_share = next(s for s in u1["shares"] if s["digest"] == "a")
    assert a_share["share_bytes"] == 50 and a_share["sharer_count"] == 2

    # p2 deletes its only backup referencing "a": it was its last reference,
    # p1 goes back to paying the full block.
    assert client.delete("/backups/b3").status_code == 200
    u1 = client.get("/projects/p1/usage").json()
    assert u1["used_bytes"] == 130

    # Deleting one of p1's two backups that both reference "a" changes nothing
    # for the apportionment: the project still references the block.
    assert client.delete("/backups/b1").status_code == 200
    u1 = client.get("/projects/p1/usage").json()
    assert u1["used_bytes"] == 130
    a_share = next(s for s in u1["shares"] if s["digest"] == "a")
    assert a_share["sharer_count"] == 1 and a_share["share_bytes"] == 100

    # Removing the last reference drops the block from every share set.
    assert client.delete("/backups/b2").status_code == 200
    u1 = client.get("/projects/p1/usage").json()
    assert u1["used_bytes"] == 0 and u1["shares"] == []


def test_rejected_manifest_and_replay_leave_usage_untouched(client):
    make_project(client, "p1", 100)
    make_project(client, "p2", 10_000)
    assert register(client, "b1", "p1", [("a", 60)]).status_code == 201

    # Rejected registration: nothing is stored, usage stays at 60.
    rejected = register(client, "b2", "p1", [("b", 50)])
    assert rejected.status_code == 409
    assert client.get("/backups/b2").status_code == 404
    assert client.get("/projects/p1/usage").json()["used_bytes"] == 60

    # Replay of the same id+manifest: no writes, usage still 60.
    replay = register(client, "b1", "p1", [("a", 60)])
    assert replay.status_code == 200
    assert replay.json()["idempotent_replay"] is True
    assert client.get("/projects/p1/usage").json()["used_bytes"] == 60

    # A rejected request must also leave other projects' shares intact.
    assert register(client, "b3", "p2", [("a", 60)]).status_code == 201
    assert client.get("/projects/p1/usage").json()["used_bytes"] == 30
    rejected2 = register(client, "b4", "p1", [("b", 90)])
    assert rejected2.status_code == 409
    assert client.get("/projects/p1/usage").json()["used_bytes"] == 30
    u2 = client.get("/projects/p2/usage").json()
    assert next(s for s in u2["shares"] if s["digest"] == "a")["share_bytes"] == 30


def test_deletion_overquota_admission_uses_new_shares(client):
    make_project(client, "p1", 10_000)
    make_project(client, "p2", 100)
    make_project(client, "x1", 10_000)
    make_project(client, "x2", 10_000)
    for bid, pid in [("b1", "p1"), ("b2", "p2"), ("b3", "x1"), ("b4", "x2")]:
        assert register(client, bid, pid, [("a", 100)]).status_code == 201
    assert register(client, "b5", "p2", [("z", 70)]).status_code == 201
    assert client.get("/projects/p2/usage").json()["used_bytes"] == 95

    # x2 leaves: p2's share of "a" grows 25 -> 33, total 103 > quota 100.
    assert client.delete("/backups/b4").status_code == 200
    over = client.get("/projects/p2/usage").json()
    assert over["used_bytes"] == 103 and over["remaining_bytes"] == -3

    # A zero-byte block the project already references again is still refused:
    # any new usage is judged against the negative headroom.
    assert register(client, "b6", "p2", [("z2", 0)]).status_code == 409
    # Re-referencing an already-shared block adds nothing: still accepted.
    replay_like = register(client, "b7", "p2", [("a", 100), ("z", 70)])
    assert replay_like.status_code == 201
    assert client.get("/projects/p2/usage").json()["used_bytes"] == 103

    # Another sharer leaving can only make it worse, never reset the overshoot.
    assert client.delete("/backups/b3").status_code == 200
    u = client.get("/projects/p2/usage").json()
    assert u["used_bytes"] == 50 + 70  # "a" split p1/p2 -> 50/50
    assert register(client, "b8", "p2", [("z3", 1)]).status_code == 409


def test_block_shares_remain_consistent_under_concurrency(client):
    make_project(client, "p1", 10_000)
    for i in range(6):
        make_project(client, f"q{i}", 10_000)
    barrier = threading.Barrier(7)

    def attempt(i):
        barrier.wait()
        if i == 0:
            return register(client, "shared", "p1", [("hot", 100)])
        return register(client, f"q-b-{i}", f"q{i-1}", [("hot", 100)])

    import concurrent.futures

    with concurrent.futures.ThreadPoolExecutor(max_workers=7) as pool:
        results = list(pool.map(attempt, range(7)))
    assert all(r.status_code == 201 for r in results), [r.text for r in results]

    # 7 sharers of a 100-byte block: shares must sum exactly to 100.
    total = 0
    counts = set()
    for pid in ["p1", *[f"q{i}" for i in range(6)]]:
        usage = client.get(f"/projects/{pid}/usage").json()
        share = next(s for s in usage["shares"] if s["digest"] == "hot")
        counts.add(share["sharer_count"])
        total += share["share_bytes"]
    assert counts == {7}
    assert total == 100


def test_usage_snapshot_matches_materialised_total(client):
    make_project(client, "p1", 10_000)
    make_project(client, "p2", 10_000)
    register(client, "b1", "p1", [("a", 101), ("b", 50)])
    register(client, "b2", "p2", [("a", 101)])
    snapshot = client.get("/projects/p1/usage").json()
    # a: 101 split 2 ways -> p1 gets 51 (lowest id takes the remainder); b: 50.
    assert snapshot["used_bytes"] == 51 + 50
    assert sum(s["share_bytes"] for s in snapshot["shares"]) == snapshot["used_bytes"]
