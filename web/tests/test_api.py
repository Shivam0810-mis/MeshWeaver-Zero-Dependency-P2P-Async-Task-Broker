
import json
import time
import sqlite3

import pytest
from fastapi.testclient import TestClient

from meshweaver.broker import ALLOWED_TRANSITIONS, TaskStatus
from meshweaver.storage.database import Database
from web.app import create_app


def make(tmp_path, **kw):
    return TestClient(create_app(str(tmp_path / "t.db"), **kw))


def wait(c, tid, timeout=8):
    end = time.time() + timeout

    while time.time() < end:
        t = c.get(f"/api/tasks/{tid}").json()

        if t["status"] in ("COMPLETED", "FAILED"):
            return t

        time.sleep(0.02)

    raise AssertionError("timeout")


def legal(history):
    s = [TaskStatus(h["status"]) for h in history]
    return all(
        b in ALLOWED_TRANSITIONS[a]
        for a, b in zip(s, s[1:])
    )


def test_health_and_cors(tmp_path):
    with make(tmp_path) as c:
        h = c.get("/api/health").json()
        assert h["status"] == "ok"
        assert "not implemented" in h["transport"]

        ok = c.options(
            "/api/tasks",
            headers={
                "Origin": "http://localhost:5173",
                "Access-Control-Request-Method": "POST"
            }
        )

        assert ok.headers["access-control-allow-origin"] == "http://localhost:5173"

        bad = c.options(
            "/api/tasks",
            headers={
                "Origin": "http://evil.example",
                "Access-Control-Request-Method": "POST"
            }
        )

        assert "access-control-allow-origin" not in bad.headers


def test_real_execution_and_lifecycle(tmp_path):
    with make(tmp_path) as c:
        r = c.post(
            "/api/tasks",
            json={
                "task_name": "add_numbers",
                "args": [10, 20]
            }
        )

        assert r.status_code == 202

        t = wait(c, r.json()["task_id"])

        assert t["status"] == "COMPLETED"
        assert t["result"] == 30

        assert [
            h["status"] for h in t["history"]
        ] == [
            "QUEUED",
            "ASSIGNING",
            "ASSIGNED",
            "RUNNING",
            "COMPLETED"
        ]

        assert legal(t["history"])
        assert c.get("/api/dashboard/stats").json()["completed"] == 1

        for name, args, want in [
            ("multiply_numbers", [3, 4], 12),
            ("echo", ["hi"], "hi"),
            ("calculate_average", [2, 4], 3)
        ]:
            response = c.post(
                "/api/tasks",
                json={
                    "task_name": name,
                    "args": args
                }
            )

            task = wait(c, response.json()["task_id"])
            assert task["result"] == want


def test_failure_and_validation(tmp_path):
    with make(tmp_path) as c:
        response = c.post(
            "/api/tasks",
            json={
                "task_name": "calculate_average",
                "args": []
            }
        )

        t = wait(c, response.json()["task_id"])

        assert t["status"] == "FAILED"
        assert "at least one number" in t["error"].lower()
        assert legal(t["history"])

        assert c.get("/api/dashboard/stats").json()["failed"] == 1

        for body in [
            {"task_name": "nope", "args": []},
            {"task_name": "add_numbers", "args": [True, 1]},
            {"task_name": "wait_and_echo", "args": [11]}
        ]:
            assert c.post("/api/tasks", json=body).status_code == 422

        assert c.get("/api/tasks/missing").status_code == 404


def test_five_tasks_two_workers_never_exceed_concurrency(tmp_path):
    with make(tmp_path, max_concurrency=2) as c:
        ids = [
            c.post(
                "/api/tasks",
                json={
                    "task_name": "wait_and_echo",
                    "args": [0.4, f"t{i}"]
                }
            ).json()["task_id"]
            for i in range(5)
        ]

        peak, saw_queued, end = 0, False, time.time() + 10

        while time.time() < end:
            ts = c.get("/api/tasks").json()
            st = [t["status"] for t in ts]

            peak = max(peak, st.count("RUNNING"))
            saw_queued |= "QUEUED" in st

            assert (
                st.count("RUNNING")
                + st.count("ASSIGNED")
                + st.count("ASSIGNING")
            ) <= 2

            if st.count("COMPLETED") == 5:
                break

            time.sleep(0.03)

        assert peak == 2
        assert saw_queued

        assert (
            c.get("/api/workers").json()[0]["peak_concurrent_running"]
            == 2
        )

        for task_id in ids:
            task = wait(c, task_id)
            assert task["status"] == "COMPLETED"
            assert legal(task["history"])


def test_restart_recovery_respects_state_machine(tmp_path):
    db = Database(str(tmp_path / "t.db"))
    db.initialize()

    for tid, st in [
        ("a", "RUNNING"),
        ("b", "QUEUED"),
        ("c", "COMPLETED"),
        ("d", "WEIRD")
    ]:
        db.add_task(
            task_id=tid,
            task_type="echo",
            payload=json.dumps({
                "args": ["x"],
                "kwargs": {}
            }),
            status=st
        )

    with make(tmp_path) as c:
        a, b, cc, d = (
            c.get(f"/api/tasks/{i}").json()
            for i in "abcd"
        )

        assert a["status"] == "FAILED"
        assert "Interrupted by server restart while RUNNING" in a["error"]
        assert a["history"][-1]["status"] == "FAILED"

        assert b["status"] == "FAILED"
        assert "while QUEUED" in b["error"]

        assert cc["status"] == "COMPLETED"
        assert d["status"] == "WEIRD"

        assert c.get("/api/dashboard/stats").json()["failed"] == 2


def test_keyword_argument_execution_and_validation(tmp_path):
    with make(tmp_path) as c:

        # Successful keyword argument execution
        response = c.post(
            "/api/tasks",
            json={
                "task_name": "wait_and_echo",
                "args": [1],
                "kwargs": {
                    "message": "Hello MeshWeaver"
                }
            }
        )

        assert response.status_code == 202

        task_id = response.json()["task_id"]
        task = wait(c, task_id)

        assert task["status"] == "COMPLETED"
        assert task["result"] == "Hello MeshWeaver"
        assert task["kwargs"] == {"message": "Hello MeshWeaver"}
        assert legal(task["history"])

        # Invalid keyword argument type
        invalid_type = c.post(
            "/api/tasks",
            json={
                "task_name": "wait_and_echo",
                "args": [1],
                "kwargs": {
                    "message": 123
                }
            }
        )

        assert invalid_type.status_code == 422

        # Unsupported keyword argument
        invalid_key = c.post(
            "/api/tasks",
            json={
                "task_name": "wait_and_echo",
                "args": [1],
                "kwargs": {
                    "unknown": "value"
                }
            }
        )

        assert invalid_key.status_code == 422

        # Duplicate positional and keyword message
        duplicate = c.post(
            "/api/tasks",
            json={
                "task_name": "wait_and_echo",
                "args": [1, "Hello"],
                "kwargs": {
                    "message": "World"
                }
            }
        )

        assert duplicate.status_code == 422


# Day 18: Report generation test
def test_generate_report_task(tmp_path):
    with make(tmp_path) as c:
        response = c.post(
            "/api/tasks",
            json={
                "task_name": "generate_report",
                "args": [],
                "kwargs": {
                    "title": "MeshWeaver Report",
                    "content": "Worker execution is successful."
                }
            }
        )

        assert response.status_code == 202

        task_id = response.json()["task_id"]
        task = wait(c, task_id)

        assert task["status"] == "COMPLETED"
        assert "MeshWeaver Report" in task["result"]
        assert "Worker execution is successful." in task["result"]
        assert task["error"] is None
        assert legal(task["history"])
