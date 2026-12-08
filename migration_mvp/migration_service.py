"""Persistent request workflow, read API and asynchronous migration worker."""

import base64
import collections
import json
import logging
import re
import sqlite3
import time
import uuid
from datetime import datetime, timezone

from migration_core import (
    BATCH_SIZE, Problem, catalog, check_schema, digest, json_text, load_batch,
    mapping_config, opened, prepare_ledger, read_batch, receipt_exists, snapshot,
    transaction, transform_row, validate_object,
)

ACTIVE_LIMIT = 20
IDEMPOTENCY_SECONDS = 24 * 60 * 60
REQUEST_CONFIG = ("sourceTable", "targetTable", "mappings", "rules")
LOG = logging.getLogger("migration")
SCHEMA = """
CREATE TABLE IF NOT EXISTS instance_config (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1), source_path TEXT NOT NULL, target_path TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS migration_requests (
    id INTEGER PRIMARY KEY, title TEXT NOT NULL, owner TEXT NOT NULL,
    config_json TEXT NOT NULL, version INTEGER NOT NULL CHECK(version > 0),
    status TEXT NOT NULL CHECK(status IN ('registered','validating','quality_review','approved','launching','launched')),
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS request_history (
    id INTEGER PRIMARY KEY, request_id INTEGER NOT NULL REFERENCES migration_requests(id),
    status TEXT NOT NULL, actor TEXT NOT NULL, happened_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS migration_sessions (
    id INTEGER PRIMARY KEY, run_key TEXT NOT NULL UNIQUE,
    request_id INTEGER NOT NULL UNIQUE REFERENCES migration_requests(id),
    config_json TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('queued','running','completed','failed')),
    total INTEGER NOT NULL DEFAULT 0, success INTEGER NOT NULL DEFAULT 0, quarantine INTEGER NOT NULL DEFAULT 0,
    checkpoint INTEGER, updated_at TEXT NOT NULL, error_code TEXT,
    CHECK(total >= 0 AND success >= 0 AND quarantine >= 0 AND total=success+quarantine)
);
CREATE TABLE IF NOT EXISTS outbox (
    session_id INTEGER PRIMARY KEY REFERENCES migration_sessions(id),
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS idempotency (
    actor TEXT NOT NULL, request_key TEXT NOT NULL, request_hash TEXT NOT NULL,
    response TEXT NOT NULL, expires_at REAL NOT NULL, PRIMARY KEY(actor, request_key)
);
CREATE TABLE IF NOT EXISTS data_batches (
    session_id INTEGER NOT NULL REFERENCES migration_sessions(id), seq INTEGER NOT NULL,
    payload_hash TEXT NOT NULL, total INTEGER NOT NULL, success INTEGER NOT NULL, quarantine INTEGER NOT NULL,
    checkpoint INTEGER NOT NULL, PRIMARY KEY(session_id,seq), CHECK(total=success+quarantine)
);
CREATE TABLE IF NOT EXISTS quarantine (
    id INTEGER PRIMARY KEY, session_id INTEGER NOT NULL REFERENCES migration_sessions(id),
    source_key INTEGER NOT NULL, reasons TEXT NOT NULL, UNIQUE(session_id,source_key)
);
CREATE INDEX IF NOT EXISTS quarantine_page ON quarantine(session_id,id);
CREATE TABLE IF NOT EXISTS session_events (
    id INTEGER PRIMARY KEY, session_id INTEGER NOT NULL REFERENCES migration_sessions(id),
    kind TEXT NOT NULL, message TEXT NOT NULL, happened_at TEXT NOT NULL
);
"""


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def roles(role, allowed):
    if role not in allowed:
        raise Problem(403, "FORBIDDEN", "Эта операция недоступна для выбранной роли.")


def need_row(row):
    if row is None:
        raise Problem(404, "NOT_FOUND", "Объект не найден.")
    return row


def version_matches(value, row):
    if type(value) is not int or value != row["version"]:
        raise Problem(409, "VERSION_CONFLICT", "Версия конфигурации изменилась. Откройте свежий снимок.")


def expect(row, *states):
    if row["status"] not in states:
        raise Problem(409, "INVALID_STATE", "Действие недоступно в текущем состоянии заявки.")


def request_row(db, rid):
    return need_row(db.execute("SELECT * FROM migration_requests WHERE id=?", (rid,)).fetchone())


def get_session(db, sid):
    return need_row(db.execute("SELECT * FROM migration_sessions WHERE id=?", (sid,)).fetchone())


def session_response(row):
    response = {
        "sessionId": str(row["id"]), "requestId": str(row["request_id"]), "status": row["status"],
        "total": row["total"], "success": row["success"], "quarantine": row["quarantine"],
        "updatedAt": row["updated_at"],
    }
    if row["checkpoint"] is not None:
        response["checkpoint"] = str(row["checkpoint"])
    if row["error_code"]:
        response["errorCode"] = row["error_code"]
    return response


def transition(db, request_id, status, actor):
    when = utc_now()
    db.execute("UPDATE migration_requests SET status=?,updated_at=? WHERE id=?", (status, when, request_id))
    db.execute("INSERT INTO request_history(request_id,status,actor,happened_at) VALUES (?,?,?,?)",
               (request_id, status, actor, when))


def event(db, sid, kind, message):
    db.execute("INSERT INTO session_events(session_id,kind,message,happened_at) VALUES (?,?,?,?)",
               (sid, kind, message, utc_now()))


class MigrationService:
    def __init__(self, state_dir, source, target):
        self.home = state_dir
        self.source = source
        self.target = target
        self.db = state_dir / "service.sqlite"
        with opened(self.db, "rwc") as db:
            db.execute("PRAGMA journal_mode = WAL")
            db.executescript(SCHEMA)
        paths = (str(source.resolve()), str(target.resolve()))
        with transaction(self.db) as db:
            row = db.execute("SELECT source_path,target_path FROM instance_config WHERE singleton=1").fetchone()
            if row and tuple(row) != paths:
                raise RuntimeError("Эта папка состояния привязана к другой паре баз. Выберите отдельную --data-dir.")
            db.execute("INSERT OR IGNORE INTO instance_config VALUES (1,?,?)", paths)
        prepare_ledger(target)

    def metadata(self):
        return catalog(self.source, self.target)

    def list_requests(self):
        with opened(self.db) as db:
            result = db.execute("""
                SELECT r.id,r.title,r.status,s.id AS sid,s.status AS session_status,r.updated_at
                FROM migration_requests r LEFT JOIN migration_sessions s ON s.request_id=r.id
                ORDER BY r.id DESC LIMIT 100
            """)
            return [{"requestId": str(r["id"]), "title": r["title"], "status": r["status"],
                     "sessionId": str(r["sid"]) if r["sid"] is not None else None,
                     "sessionStatus": r["session_status"], "updatedAt": r["updated_at"]} for r in result]

    def request(self, rid):
        with opened(self.db) as db:
            r = request_row(db, rid)
            s = db.execute("SELECT id FROM migration_sessions WHERE request_id=?", (rid,)).fetchone()
            history = db.execute(
                "SELECT status,actor,happened_at AS happenedAt FROM request_history WHERE request_id=? ORDER BY id",
                (rid,),
            )
            result = {
                "requestId": str(rid), "title": r["title"], "status": r["status"], "version": r["version"],
                "configuration": {k: v for k, v in json.loads(r["config_json"]).items() if k in REQUEST_CONFIG},
                "owner": r["owner"], "updatedAt": r["updated_at"], "history": list(map(dict, history)),
            }
            if s:
                result["sessionId"] = str(s["id"])
            return result

    def save_request(self, role, payload, rid=None):
        roles(role, ("engineer",))
        fields = ("title", "owner", "configuration") + (("version",) if rid else ())
        validate_object(payload, fields, fields)
        title, owner = payload["title"], payload["owner"]
        if not all(isinstance(s, str) and 1 <= len(s.strip()) <= 120 for s in (title, owner)):
            raise Problem(422, "INVALID_REQUEST", "Название заявки и инициатор должны содержать от 1 до 120 символов.")
        cfg = mapping_config(self.source, self.target, payload["configuration"])
        when = utc_now()
        with transaction(self.db) as db:
            if rid is None:
                rid = db.execute("""
                    INSERT INTO migration_requests(title, owner, config_json, version, status, created_at, updated_at)
                    VALUES (?,?,?,1,'registered',?,?)
                """, (title.strip(), owner.strip(), json_text(cfg), when, when)).lastrowid
                transition(db, rid, "registered", role)
            else:
                r = request_row(db, rid)
                expect(r, "registered", "validating")
                version_matches(payload["version"], r)
                db.execute("""
                    UPDATE migration_requests SET title=?,owner=?,config_json=?,version=version+1,updated_at=?
                    WHERE id=?
                """, (title.strip(), owner.strip(), json_text(cfg), when, rid))
        return self.request(rid)

    def review(self, role, rid, action, payload):
        roles(role, ("engineer",) if action == "submit" else ("analyst",))
        validate_object(payload, ("version",), ("version",))
        with transaction(self.db) as db:
            row = request_row(db, rid)
            version_matches(payload["version"], row)
            if action == "submit":
                expect(row, "registered", "validating")
                check_schema(self.source, self.target, json.loads(row["config_json"]))
                if row["status"] == "registered":
                    transition(db, rid, "validating", "system")
                transition(db, rid, "quality_review", role)
            else:
                expect(row, "quality_review")
                transition(db, rid, "approved" if action == "approve" else "validating", role)
        return self.request(rid)

    def validate(self, payload):
        fields = ("mappingSchemaId", "mappingVersion", "records", "sampleLimit")
        validate_object(payload, fields, ("mappingSchemaId", "mappingVersion"))
        rid = parse_id(payload["mappingSchemaId"])
        with opened(self.db) as db:
            row = request_row(db, rid)
            version_matches(payload["mappingVersion"], row)
            cfg = json.loads(row["config_json"])
        check_schema(self.source, self.target, cfg)
        if ("records" in payload) == ("sampleLimit" in payload):
            raise Problem(400, "INVALID_BODY", "Передайте массив records или размер выборки sampleLimit.")
        if "records" in payload:
            records = payload["records"]
            if (not isinstance(records, list) or not 1 <= len(records) <= BATCH_SIZE
                    or any(not isinstance(item, dict) for item in records)
                    or any(type(v) not in (str, int, float, bool, type(None))
                           for item in records for v in item.values())):
                raise Problem(422, "BATCH_LIMIT", "Пакет должен содержать от 1 до 1000 объектов со скалярными значениями.")
        else:
            limit = payload["sampleLimit"]
            if type(limit) is not int or not 1 <= limit <= BATCH_SIZE:
                raise Problem(422, "BATCH_LIMIT", "Размер выборки от 1 до 1000 строк.")
            records = read_batch(self.source, cfg, limit)
        errors, invalid = [], 0
        for index, record in enumerate(records):
            _, row_errors = transform_row(record, cfg)
            if row_errors:
                invalid += 1
                errors.extend({"row": index, **e} for e in row_errors)
        return {"total": len(records), "valid": len(records) - invalid, "invalid": invalid, "errors": errors}

    def start(self, role, rid, key, payload):
        roles(role, ("engineer",))
        validate_object(payload, ())
        if not isinstance(key, str) or not re.fullmatch(r"[!-~]{1,128}", key):
            raise Problem(400, "IDEMPOTENCY_KEY_REQUIRED", "Передайте заголовок Idempotency-Key из 1–128 ASCII-символов.")
        stamp = digest({"requestId": str(rid), "body": payload})
        with transaction(self.db) as db:
            time_now = time.time()
            db.execute("DELETE FROM idempotency WHERE expires_at<=?", (time_now,))
            saved = db.execute("SELECT * FROM idempotency WHERE actor=? AND request_key=?", (role, key)).fetchone()
            if saved:
                if saved["request_hash"] != stamp:
                    raise Problem(409, "IDEMPOTENCY_CONFLICT", "Ключ уже использован для другой заявки.")
                return json.loads(saved["response"])
            r = request_row(db, rid)
            old_session = db.execute("SELECT id FROM migration_sessions WHERE request_id=?", (rid,)).fetchone()
            if old_session:
                raise Problem(409, "ALREADY_LAUNCHED", "Сессия этой заявки уже существует.",
                              details={"sessionId": str(old_session["id"])})
            expect(r, "approved")
            cfg = json.loads(r["config_json"])
            check_schema(self.source, self.target, cfg)
            active = db.execute("SELECT count(*) FROM migration_sessions WHERE status IN ('queued','running')").fetchone()[0]
            if active >= ACTIVE_LIMIT:
                raise Problem(429, "CAPACITY_LIMIT", "Лимит активных сессий исчерпан.", retry_after=2)
            transition(db, rid, "launching", role)
            sid = db.execute("""
                INSERT INTO migration_sessions(run_key,request_id,config_json,status,updated_at)
                VALUES (?,?,?,'queued',?)
            """, (uuid.uuid4().hex, rid, r["config_json"], utc_now())).lastrowid
            db.execute("INSERT INTO outbox VALUES (?,?)", (sid, utc_now()))
            event(db, sid, "queued", "Команда запуска сохранена.")
            transition(db, rid, "launched", "system")
            response = {"requestId": str(rid), "sessionId": str(sid), "requestStatus": "launched",
                        "sessionStatus": "queued"}
            db.execute("INSERT INTO idempotency VALUES (?,?,?,?,?)",
                       (role, key, stamp, json_text(response), time_now + IDEMPOTENCY_SECONDS))
            return response

    def session(self, sid):
        with opened(self.db) as db:
            return session_response(get_session(db, sid))

    def events(self, sid):
        with opened(self.db) as db:
            get_session(db, sid)
            return list(map(dict, db.execute("""
                SELECT kind,message,happened_at AS happenedAt FROM session_events WHERE session_id=?
                ORDER BY id DESC LIMIT 100
            """, (sid,))))

    def quarantine(self, role, sid, params):
        roles(role, ("analyst",))
        if set(params) - {"limit", "cursor"}:
            raise Problem(400, "INVALID_QUERY", "Неизвестный параметр страницы.")
        if "cursor" in params and "limit" not in params:
            raise Problem(400, "INVALID_QUERY", "Для курсора требуется размер страницы.")
        limit, after = None, 0
        if "limit" in params:
            limit = parse_id(params["limit"])
            if limit > 100:
                raise Problem(400, "INVALID_LIMIT", "Размер страницы от 1 до 100.")
        if "cursor" in params:
            cursor = params["cursor"]
            try:
                if len(cursor) > 512:
                    raise ValueError()
                decoded = base64.urlsafe_b64decode(cursor.encode("ascii")).decode("ascii").split("/")
                if len(decoded) != 2 or parse_id(decoded[0]) != sid:
                    raise ValueError()
                after = parse_id(decoded[1])
            except (Problem, ValueError, UnicodeError) as err:
                raise Problem(400, "INVALID_CURSOR", "Курсор не принадлежит этой сессии.") from err

        with opened(self.db) as db:
            get_session(db, sid)
            sql = "SELECT * FROM quarantine WHERE session_id=? AND id>? ORDER BY id"
            rows = db.execute(sql + " LIMIT ?", (sid, after, limit + 1)).fetchall() if limit else db.execute(sql, (sid, after)).fetchall()
        next_cursor = None
        if limit and len(rows) > limit:
            rows = rows[:limit]
            next_cursor = base64.urlsafe_b64encode(f"{sid}/{rows[-1]['id']}".encode("ascii")).decode("ascii")
        items = []
        for r in rows:
            reasons = json.loads(r["reasons"])
            items.append({"recordId": str(r["source_key"]), "reason": reasons[0]["code"],
                          "reasons": reasons, "payload": {}})
        result = {"items": items}
        if limit:
            result["nextCursor"] = next_cursor
        return result

    def report(self, sid):
        with opened(self.db) as db:
            row = get_session(db, sid)
            if row["status"] != "completed":
                raise Problem(409, "REPORT_NOT_READY", "Итоговый отчёт доступен после завершения сессии.")
            reasons = collections.Counter()
            for item in db.execute("SELECT reasons FROM quarantine WHERE session_id=?", (sid,)):
                reasons.update({error["code"] for error in json.loads(item["reasons"])})
            fields = session_response(row)
            fields.update(
                qualityScore=round(row["success"] * 100 / row["total"], 2) if row["total"] else None,
                generatedAt=row["updated_at"], reasons=dict(reasons),
            )
            return fields

    def claim(self):
        with transaction(self.db) as db:
            row = db.execute("SELECT session_id FROM outbox ORDER BY session_id LIMIT 1").fetchone()
            if not row:
                return None
            sid = row["session_id"]
            s = get_session(db, sid)
            if s["status"] == "queued":
                db.execute("UPDATE migration_sessions SET status='running',updated_at=? WHERE id=?", (utc_now(), sid))
                event(db, sid, "running", "Исполнитель принял команду.")
            elif s["status"] == "running":
                event(db, sid, "recovered", "Исполнение продолжено с сохранённой позиции.")
            else:
                raise RuntimeError("Terminal session in outbox")
            return sid

    def save_checkpoint(self, sid, seq, stamp, last_key, batch_size, written, rejected):
        if written + len(rejected) != batch_size:
            raise RuntimeError("Batch counters are inconsistent")
        with transaction(self.db) as db:
            db.execute("INSERT INTO data_batches VALUES (?,?,?,?,?,?,?)",
                       (sid, seq, stamp, batch_size, written, len(rejected), last_key))
            db.executemany("INSERT INTO quarantine(session_id,source_key,reasons) VALUES (?,?,?)",
                           [(sid, int(key), json_text(errors)) for key, errors in rejected.items()])
            db.execute("""
                UPDATE migration_sessions SET total=total+?,success=success+?,quarantine=quarantine+?,
                checkpoint=?,updated_at=? WHERE id=?
            """, (batch_size, written, len(rejected), last_key, utc_now(), sid))
            event(db, sid, "batch", f"Пакет {seq}: записано {written}, в карантине {len(rejected)}.")

    def finish(self, sid, status, code=None):
        with transaction(self.db) as db:
            db.execute("UPDATE migration_sessions SET status=?,updated_at=?,error_code=? WHERE id=?",
                       (status, utc_now(), code, sid))
            db.execute("DELETE FROM outbox WHERE session_id=?", (sid,))
            event(db, sid, status, ("Сформирован отчёт о качестве." if code is None else f"Сессия остановлена: {code}."))

    def execute(self, sid, stop):
        with opened(self.db) as db:
            row = get_session(db, sid)
            seq = db.execute("SELECT coalesce(max(seq),0) FROM data_batches WHERE session_id=?", (sid,)).fetchone()[0]
        cfg, run_key, last_key = json.loads(row["config_json"]), row["run_key"], row["checkpoint"]
        copy = self.home / "snapshots" / (run_key + ".sqlite")
        if not copy.exists() and (seq or receipt_exists(self.target, run_key)):
            raise Problem(409, "SNAPSHOT_MISSING", "Снимок источника утрачен. Требуется сверка результатов.")
        snapshot(self.source, copy)
        check_schema(copy, self.target, cfg)
        while not stop.is_set():
            packet = read_batch(copy, cfg, BATCH_SIZE, last_key)
            if not packet:
                self.finish(sid, "completed")
                return
            seq += 1
            clean, rejected = [], {}
            for record in packet:
                key = record[cfg["sourceKey"]]
                projected, errors = transform_row(record, cfg)
                if errors:
                    rejected[str(key)] = errors
                else:
                    clean.append((key, projected))
            stamp = digest({"rows": packet, "configuration": cfg})
            result = load_batch(self.target, run_key, seq, stamp, cfg, clean)
            rejected.update(result["rejects"])
            last_key = packet[-1][cfg["sourceKey"]]
            self.save_checkpoint(sid, seq, stamp, last_key, len(packet), result["written"], rejected)

    def work(self, stop):
        while not stop.is_set():
            sid = None
            try:
                sid = self.claim()
                if sid is None:
                    stop.wait(0.35)
                    continue
                self.execute(sid, stop)
            except sqlite3.OperationalError as err:
                sqlite_code = getattr(err, "sqlite_errorcode", 0) & 255
                if sqlite_code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                    stop.wait(0.75)
                    continue
                if sid is not None:
                    self.finish(sid, "failed", "STORAGE_ERROR")
                else:
                    LOG.error("Queue read failed (%s)", type(err).__name__)
                    stop.wait(1)
            except (Problem, sqlite3.Error, OSError, RuntimeError) as err:
                if sid is not None:
                    code = err.code if isinstance(err, Problem) else "EXECUTION_ERROR"
                    self.finish(sid, "failed", code)
                    LOG.error("Session %s failed: %s", sid, code)
                else:
                    LOG.error("Worker error (%s)", type(err).__name__)
                    stop.wait(1)


def parse_id(raw):
    if not isinstance(raw, str) or not re.fullmatch(r"[1-9][0-9]{0,18}", raw) or int(raw) >= 2 ** 63:
        raise Problem(400, "INVALID_ID", "Ожидается положительный десятичный идентификатор.")
    return int(raw)
