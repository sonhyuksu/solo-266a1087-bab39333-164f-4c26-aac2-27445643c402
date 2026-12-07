#!/usr/bin/env python3
"""Runnable API example for incremental quota accounting.

Demonstrates, against a live server:

1. registrations made only of blocks the project already references cost no
   extra quota (unchanged blocks reuse their stored apportionment);
2. a project's first reference to a block reapportions it, while extra
   backups referencing the same block change nothing;
3. deleting one of several same-project backups keeps the block's shares,
   deleting the last reference reapportions among the remaining projects;
4. deletion can drive another project over quota; later admissions are then
   judged against the new (smaller) shares.

Usage:
    BASE_URL=http://127.0.0.1:8000 python3 examples/incremental_check.py
"""

from __future__ import annotations

import json
import os
import sys

import httpx

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000").rstrip("/")
RUN = os.environ.get("RUN_ID", "incr")


def show(label: str, response: httpx.Response) -> httpx.Response:
    print(f"\n--- {label} -> HTTP {response.status_code}")
    try:
        print(json.dumps(response.json(), indent=2, ensure_ascii=False))
    except Exception:
        print(response.text)
    return response


def block(digest: str, length: int) -> dict:
    return {"digest": digest, "length": length}


def main() -> int:
    failures: list[str] = []

    def check(condition: bool, label: str) -> None:
        print(f"[{'PASS' if condition else 'FAIL'}] {label}")
        if not condition:
            failures.append(label)

    with httpx.Client(base_url=BASE, timeout=30) as c:
        p1, p2, px, px2 = f"p1-{RUN}", f"p2-{RUN}", f"x-{RUN}", f"x2-{RUN}"
        for pid, quota in ((p1, 1000), (p2, 100), (px, 1000), (px2, 1000)):
            r = c.post("/projects", json={"project_id": pid, "quota_bytes": quota})
            show(f"create project {pid} (quota {quota})", r)

        shared = block(f"sha256:shared-{RUN}", 100)
        solo = block(f"sha256:solo-{RUN}", 70)

        # 1) Four sharers of a 100-byte block -> 25 bytes each.
        for bid, pid in ((f"b1-{RUN}", p1), (f"b2-{RUN}", p2),
                         (f"bx-{RUN}", px), (f"bx2-{RUN}", px2)):
            r = c.post("/backups",
                       json={"backup_id": bid, "project_id": pid, "blocks": [shared]})
            show(f"register {bid} for {pid} referencing the shared block", r)
            check(r.status_code == 201, f"{bid} accepted")

        u2 = show("p2 usage: 25 bytes of the shared block",
                  c.get(f"/projects/{p2}/usage")).json()
        check(u2["used_bytes"] == 25, "p2 pays 25 of the 4-way split block")

        # 2) p2 also keeps a 70-byte block alone: 25 + 70 = 95 <= 100.
        r = c.post("/backups",
                   json={"backup_id": f"b5-{RUN}", "project_id": p2, "blocks": [solo]})
        show("p2 registers a private 70-byte block", r)
        check(r.status_code == 201, "private 70-byte block accepted (95 <= 100)")

        # 3) Another p2 backup referencing only already-referenced blocks is
        #    free: unchanged blocks are reused, nothing is added to usage.
        before = c.get(f"/projects/{p2}/usage").json()["used_bytes"]
        r = c.post("/backups", json={
            "backup_id": f"b6-{RUN}",
            "project_id": p2,
            "blocks": [shared, solo, shared],
        })
        show("p2 re-references only blocks it already shares", r)
        after = c.get(f"/projects/{p2}/usage").json()["used_bytes"]
        check(r.status_code == 201 and before == after == 95,
              "re-referencing unchanged blocks adds zero usage")

        # 4) A genuinely new block must pass the quota check against headroom.
        r = c.post("/backups", json={
            "backup_id": f"b7-{RUN}", "project_id": p2,
            "blocks": [block(f"sha256:new-{RUN}", 10)]})
        show("p2 tries a new 10-byte block (would reach 105)", r)
        check(r.status_code == 409 and r.json()["code"] == "QUOTA_EXCEEDED",
              "new block rejected with QUOTA_EXCEEDED")
        check(c.get(f"/backups/b7-{RUN}").status_code == 404,
              "rejected manifest left no trace")

        # 5) A sharer leaves: p2's share grows 25 -> 33, total 103 > quota.
        show("x2 deletes its backup (last reference from x2)",
             c.delete(f"/backups/bx2-{RUN}"))
        u2 = c.get(f"/projects/{p2}/usage").json()
        check(u2["used_bytes"] == 103 and u2["remaining_bytes"] == -3,
              "deletion drives p2 over quota (103/100, remaining -3)")

        # 6) Over-quota project can still register unchanged-only manifests;
        #    any block new to it is refused against the new shares.
        r = c.post("/backups", json={
            "backup_id": f"b8-{RUN}", "project_id": p2, "blocks": [shared]})
        show("over-quota p2 re-references existing blocks", r)
        check(r.status_code == 201, "unchanged-only manifest still admitted while over quota")
        r = c.post("/backups", json={
            "backup_id": f"b9-{RUN}", "project_id": p2,
            "blocks": [block(f"sha256:zero-{RUN}", 0)]})
        show("over-quota p2 tries a zero-byte brand-new block", r)
        check(r.status_code == 409, "brand-new block refused while over quota")

        # 7) Deleting one of p1's backups while another still references the
        #    block leaves every share of that block untouched.
        show("p1 registers a second backup on the same shared block",
             c.post("/backups", json={
                 "backup_id": f"b1b-{RUN}", "project_id": p1, "blocks": [shared]}))
        u_before = c.get(f"/projects/{p2}/usage").json()
        show("p1 deletes the first backup (still has another reference)",
             c.delete(f"/backups/b1-{RUN}"))
        u_after = c.get(f"/projects/{p2}/usage").json()
        check(u_before["used_bytes"] == u_after["used_bytes"] == 103,
              "non-last deletion leaves other projects' shares unchanged")

        # 8) Same-id same-manifest replay never changes usage.
        before = c.get(f"/projects/{p2}/usage").json()["used_bytes"]
        r = c.post("/backups", json={
            "backup_id": f"b5-{RUN}", "project_id": p2, "blocks": [solo]})
        show("idempotent replay of b5", r)
        after = c.get(f"/projects/{p2}/usage").json()["used_bytes"]
        check(r.status_code == 200 and r.json()["idempotent_replay"] and before == after,
              "idempotent replay performs no accounting writes")

    print("\nINCREMENTAL CHECK:", "PASS" if not failures else f"FAIL ({len(failures)} checks)")
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
