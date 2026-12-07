"""Cross-check incremental materialised accounting against the pure full-scan
apportionment function over randomised register/delete sequences."""

from __future__ import annotations

import random

from fastapi.testclient import TestClient

from app.accounting import apportion
from app.main import create_app


class ShadowRegistry:
    """Reference model: keep the raw ledger and recompute everything from it."""

    def __init__(self) -> None:
        self.lengths: dict[str, int] = {}
        self.refs: list[tuple[str, str]] = []  # (digest, project_id)
        self.backup_project: dict[str, str] = {}
        self.backup_digests: dict[str, list[str]] = {}

    def usage(self, project_id: str) -> int:
        shares = apportion(self.refs, self.lengths).get(project_id, [])
        return sum(s.share_bytes for s in shares)

    def detail(self, project_id: str):
        return {
            s.digest: (s.share_bytes, s.sharer_count)
            for s in apportion(self.refs, self.lengths).get(project_id, [])
        }


def test_randomised_matches_pure_apportionment(tmp_path):
    app = create_app(str(tmp_path / "shadow.db"))
    rng = random.Random(20261207)
    projects = [f"p{i}" for i in range(5)]
    shadow = ShadowRegistry()

    with TestClient(app) as c:
        for pid in projects:
            assert c.post("/projects", json={"project_id": pid, "quota_bytes": 10_000}).status_code == 201

        backup_seq = 0
        live_backups: list[str] = []

        def assert_matches(pid: str) -> None:
            got = c.get(f"/projects/{pid}/usage").json()
            assert got["used_bytes"] == shadow.usage(pid), (pid, got, shadow.usage(pid))
            expected_detail = shadow.detail(pid)
            got_detail = {s["digest"]: (s["share_bytes"], s["sharer_count"]) for s in got["shares"]}
            assert got_detail == expected_detail

        for step in range(120):
            action = rng.random()
            if action < 0.75 or not live_backups:
                backup_seq += 1
                bid = f"b{backup_seq}"
                pid = rng.choice(projects)
                n_blocks = rng.randint(1, 4)
                blocks = []
                for _ in range(n_blocks):
                    digest = f"d{rng.randint(0, 12)}"
                    length = rng.randint(0, 200)
                    if digest in shadow.lengths:
                        length = shadow.lengths[digest]  # global length stays consistent
                    blocks.append((digest, length))
                # Reject manifest-internal digest/length contradictions to match API.
                lengths_seen: dict[str, int] = {}
                consistent = True
                for digest, length in blocks:
                    if digest in lengths_seen and lengths_seen[digest] != length:
                        consistent = False
                    lengths_seen[digest] = length
                if not consistent:
                    continue

                r = c.post(
                    "/backups",
                    json={
                        "backup_id": bid,
                        "project_id": pid,
                        "blocks": [{"digest": d, "length": n} for d, n in blocks],
                    },
                )
                if r.status_code == 201:
                    for digest, length in blocks:
                        shadow.lengths.setdefault(digest, length)
                    uniq = list(dict.fromkeys(d for d, _ in blocks))
                    shadow.backup_project[bid] = pid
                    shadow.backup_digests[bid] = uniq
                    shadow.refs.extend((digest, pid) for digest in uniq)
                    live_backups.append(bid)
                else:
                    assert r.status_code == 409, (step, r.text)
            else:
                bid = rng.choice(live_backups)
                live_backups.remove(bid)
                assert c.delete(f"/backups/{bid}").status_code == 200
                pid = shadow.backup_project.pop(bid)
                for digest in shadow.backup_digests.pop(bid):
                    shadow.refs.remove((digest, pid))

            for pid in projects:
                assert_matches(pid)

        # Tear everything down; both models must reach zero together.
        for bid in list(live_backups):
            pid = shadow.backup_project[bid]
            c.delete(f"/backups/{bid}")
            for digest in shadow.backup_digests[bid]:
                shadow.refs.remove((digest, pid))
        for pid in projects:
            got = c.get(f"/projects/{pid}/usage").json()
            assert got["used_bytes"] == 0 and got["shares"] == []
            assert shadow.usage(pid) == 0
