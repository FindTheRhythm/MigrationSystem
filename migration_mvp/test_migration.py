"""Regression tests for the MVP's HTTP workflow and commit/checkpoint boundary."""

import concurrent.futures
import json
import threading
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from demo import DEMO_TOKENS, demo_config, initialize_demo
from main import create_server
from migration_core import Problem, opened
from migration_service import MigrationService


class LocalMigrationTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        home = Path(self.temp.name)
        self.source, self.target = home / "source.sqlite", home / "target.sqlite"
        initialize_demo(self.source, self.target)
        self.service = MigrationService(home, self.source, self.target)
        self.server = create_server(self.service, 0, DEMO_TOKENS, True)
        self.listener = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.02})
        self.listener.start()
        self.addCleanup(self.stop_server)

    def stop_server(self):
        self.server.shutdown()
        self.listener.join(timeout=3)
        self.server.server_close()

    def api(self, path, body=None, role="engineer", method=None, key=None):
        headers = {"Authorization": "Bearer " + DEMO_TOKENS[role]} if role else {}
        if body is not None:
            headers["Content-Type"] = "application/json"
        if key:
            headers["Idempotency-Key"] = key
        uri = f"http://127.0.0.1:{self.server.server_port}/api/v1/{path}"
        req = Request(uri, data=json.dumps(body).encode() if body is not None else None, headers=headers, method=method)
        try:
            response = urlopen(req, timeout=4)
        except HTTPError as error:
            response = error
        with response:
            return response.status, json.load(response), response.headers

    def request(self, config=None):
        status, request, _ = self.api("migration-requests", {
            "title": "Проверка", "owner": "Владелец справочника", "configuration": config or demo_config()
        })
        self.assertEqual(status, 201, request)
        return request["requestId"]

    def approve(self, rid):
        path = f"migration-requests/{rid}"
        self.assertEqual(self.api(path + "/submit", {"version": 1})[1]["status"], "quality_review")
        self.assertEqual(self.api(path + "/approve", {"version": 1}, "analyst")[1]["status"], "approved")

    def start(self, rid, key="key-1"):
        return self.api(f"migration-requests/{rid}/start", {}, key=key)

    def run_once(self):
        sid = self.service.claim()
        self.assertIsNotNone(sid)
        self.service.execute(sid, threading.Event())
        return sid

    def test_quality_preview_is_read_only(self):
        rid = self.request()
        status, body, _ = self.api("validations", {"mappingSchemaId": rid, "mappingVersion": 1, "sampleLimit": 1000})
        self.assertEqual((status, body["total"], body["valid"], body["invalid"]), (200, 12, 8, 4))
        self.assertEqual({e["code"] for e in body["errors"]},
                         {"REQUIRED", "EMAIL_FORMAT", "TYPE_CONVERSION", "OUT_OF_RANGE"})
        with opened(self.target) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM customers").fetchone()[0], 0)

    def test_invalid_mapping_and_batch(self):
        cfg = demo_config()
        cfg["mappings"][3]["transform"] = "identity"
        self.assertEqual(self.api("migration-requests", {
            "title": "Ошибка", "owner": "Тест", "configuration": cfg
        })[0], 422)
        rid = self.request()
        body = {"mappingSchemaId": rid, "mappingVersion": 1, "records": [{}] * 1001}
        self.assertEqual(self.api("validations", body)[1]["code"], "BATCH_LIMIT")

    def test_roles_and_optimistic_version(self):
        rid = self.request()
        path = f"migration-requests/{rid}"
        self.assertEqual(self.api(path, role=None)[0], 401)
        self.assertEqual(self.start(rid)[1]["code"], "INVALID_STATE")
        self.assertEqual(self.api(path + "/submit", {"version": 1})[0], 200)
        self.assertEqual(self.api(path + "/approve", {"version": 1})[0], 403)
        self.assertEqual(self.api(path + "/rework", {"version": 1}, "analyst")[1]["status"], "validating")
        edit = {"title": "Версия 2", "owner": "Тест", "configuration": demo_config(), "version": 1}
        self.assertEqual(self.api(path, edit, method="PUT")[1]["version"], 2)
        self.assertEqual(self.api(path, edit, method="PUT")[1]["code"], "VERSION_CONFLICT")
        self.assertEqual(self.api(path + "/submit", {"version": 2})[0], 200)

    def test_concurrent_retry_creates_one_session(self):
        rid = self.request()
        self.approve(rid)
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            responses = list(pool.map(lambda _: self.start(rid), range(6)))
        for status, body, headers in responses:
            self.assertEqual(status, 202)
            self.assertEqual(body, responses[0][1])
            self.assertTrue(headers["Location"].endswith(body["sessionId"]))
        self.assertEqual(self.start(rid, "different")[1]["code"], "ALREADY_LAUNCHED")
        other = self.request()
        self.assertEqual(self.start(other)[1]["code"], "IDEMPOTENCY_CONFLICT")
        with opened(self.service.db) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM outbox").fetchone()[0], 1)
            db_uri = self.service.db
        with opened(db_uri, "rw") as db:
            db.execute("UPDATE idempotency SET expires_at=0")
        self.assertEqual(self.start(rid)[1]["code"], "ALREADY_LAUNCHED")

    def test_actual_migration_and_quarantine(self):
        rid = self.request()
        self.approve(rid)
        sid = self.start(rid)[1]["sessionId"]
        path = f"migration-sessions/{sid}"
        self.assertEqual(self.api(path + "/quality-report")[1]["code"], "REPORT_NOT_READY")
        self.assertEqual(str(self.run_once()), sid)
        body = self.api(path + "/quality-report")[1]
        self.assertEqual((body["total"], body["success"], body["quarantine"], body["qualityScore"]), (12, 8, 4, 66.67))
        self.assertEqual(self.api(path + "/quarantine")[0], 403)
        a = self.api(path + "/quarantine?limit=2", role="analyst")[1]
        b = self.api(path + "/quarantine?limit=2&cursor=" + a["nextCursor"], role="analyst")[1]
        keys = [x["recordId"] for x in a["items"] + b["items"]]
        self.assertEqual(keys, ["9", "10", "11", "12"])
        self.assertTrue(all(x["payload"] == {} for x in a["items"] + b["items"]))
        self.assertIsNone(b["nextCursor"])
        with opened(self.target) as db:
            rec = db.execute("SELECT * FROM customers WHERE customer_id=1").fetchone()
            self.assertEqual((rec["full_name"], rec["email"], rec["points"]), ("Клиент 001", "client001@example.test", 11))

    def test_worker_recovers_after_target_commit(self):
        rid = self.request()
        self.approve(rid)
        self.start(rid)

        def simulate_process_loss(*_args):
            raise KeyboardInterrupt

        self.service.save_checkpoint = simulate_process_loss
        with self.assertRaises(KeyboardInterrupt):
            self.run_once()
        with opened(self.target) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM customers").fetchone()[0], 8)
            self.assertEqual(db.execute("SELECT count(*) FROM _migration_receipts").fetchone()[0], 1)
        with opened(self.service.db) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM data_batches").fetchone()[0], 0)
        self.service = MigrationService(self.service.home, self.source, self.target)
        sid = self.run_once()
        self.assertEqual(self.service.report(sid)["quarantine"], 4)
        with opened(self.target) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM customers").fetchone()[0], 8)

    def test_multiple_batches_and_target_conflict(self):
        with opened(self.source, "rw") as db:
            db.executemany("INSERT INTO legacy_load VALUES (?, ?, ?, ?)",
                           [(i, f"Клиент {i}", f"x{i}@example.test", "90") for i in range(1001, 1004)])
        with opened(self.target, "rw") as db:
            db.execute("INSERT INTO load_customers VALUES(1,'Существующая строка','first@example.test',10)")
        rid = self.request(demo_config(load=True))
        self.approve(rid)
        self.start(rid)
        sid = self.run_once()
        report = self.service.report(sid)
        self.assertEqual((report["total"], report["success"], report["quarantine"]), (1003, 982, 21))
        self.assertEqual(report["reasons"], {"REQUIRED": 20, "TARGET_CONSTRAINT": 1})
        with opened(self.service.db) as db:
            self.assertEqual([r[0] for r in db.execute("SELECT total FROM data_batches ORDER BY seq")], [1000, 3])
        with opened(self.target) as db:
            self.assertEqual(db.execute("SELECT full_name FROM load_customers WHERE customer_id=1").fetchone()[0],
                             "Существующая строка")

    def test_empty_source_returns_null_score(self):
        with opened(self.source, "rw") as db:
            db.execute("DELETE FROM legacy_customers")
        rid = self.request()
        self.approve(rid)
        self.start(rid)
        sid = self.run_once()
        report = self.service.report(sid)
        self.assertIsNone(report["qualityScore"])
        self.assertEqual(report["total"], 0)

    def test_state_directory_is_bound_to_database_pair(self):
        replacement = self.target.with_name("another_target.sqlite")
        initialize_demo(self.source, replacement)
        with self.assertRaisesRegex(RuntimeError, "другой паре баз"):
            MigrationService(self.service.home, self.source, replacement)

    def test_schema_drift_blocks_start(self):
        rid = self.request()
        self.approve(rid)
        with opened(self.target, "rw") as db:
            db.execute("ALTER TABLE customers ADD COLUMN notes TEXT")
        self.assertEqual(self.start(rid)[1]["code"], "SCHEMA_CHANGED")

    def test_schema_drift_marks_running_session_failed(self):
        rid = self.request()
        self.approve(rid)
        sid = self.start(rid)[1]["sessionId"]
        with opened(self.target, "rw") as db:
            db.execute("ALTER TABLE customers ADD COLUMN notes TEXT")
        stop = threading.Event()
        worker = threading.Thread(target=self.service.work, args=(stop,))
        worker.start()
        try:
            for _ in range(100):
                session = self.service.session(int(sid))
                if session["status"] == "failed":
                    break
                time.sleep(0.02)
            self.assertEqual((session["status"], session.get("errorCode")), ("failed", "SCHEMA_CHANGED"))
            self.assertEqual(self.service.events(int(sid))[0]["kind"], "failed")
        finally:
            stop.set()
            worker.join(timeout=3)


if __name__ == "__main__":
    unittest.main(verbosity=2)
