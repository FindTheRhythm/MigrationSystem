"""SQLite adapters, mapping validation, and atomic target receipts."""

import hashlib
import json
import math
import os
import re
import sqlite3
from contextlib import contextmanager
from pathlib import Path

BATCH_SIZE = 1000
LEDGER = "_migration_receipts"
TRANSFORMS = {
    "trim": ("TEXT", {"TEXT"}),
    "lower": ("TEXT", {"TEXT"}),
    "text": ("TEXT", {"TEXT", "INTEGER", "REAL", "NUMERIC"}),
    "integer": ("INTEGER", {"TEXT", "INTEGER", "REAL", "NUMERIC"}),
    "real": ("REAL", {"TEXT", "INTEGER", "REAL", "NUMERIC"}),
}
EMAIL = re.compile(r"[^@\s]+@[^@\s]+\.[^@\s]+")
WHOLE = re.compile(r"[+-]?[0-9]+")
LIMIT_INT = 2 ** 63


class Problem(Exception):
    def __init__(self, status, code, message, *, details=None, retry_after=None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.details = details
        self.retry_after = retry_after


def connect(path, mode):
    db = sqlite3.connect(Path(path).resolve().as_uri() + "?mode=" + mode,
                         uri=True, isolation_level=None, timeout=1.5)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys = ON")
    db.execute("PRAGMA trusted_schema = OFF")
    if mode == "ro":
        db.execute("PRAGMA query_only = ON")
    return db


@contextmanager
def opened(path, mode="ro"):
    db = connect(path, mode)
    try:
        yield db
    finally:
        db.close()


@contextmanager
def transaction(path):
    with opened(path, "rw") as db:
        db.execute("BEGIN IMMEDIATE")
        try:
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise


def json_text(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(value):
    return hashlib.sha256(json_text(value).encode("utf-8")).hexdigest()


def validate_object(value, allowed, required=()):
    if not isinstance(value, dict) or set(value) - set(allowed) or set(required) - set(value):
        raise Problem(400, "INVALID_BODY", "Проверьте состав полей запроса.")


def ident(name):
    return '"' + name.replace('"', '""') + '"'


def affinity(declaration):
    typename = declaration.upper()
    if "INT" in typename:
        return "INTEGER"
    if any(part in typename for part in ("CHAR", "CLOB", "TEXT")):
        return "TEXT"
    if any(part in typename for part in ("REAL", "FLOA", "DOUB")):
        return "REAL"
    return "BLOB" if not typename or "BLOB" in typename else "NUMERIC"


def tables(db):
    result = []
    for row in db.execute("PRAGMA main.table_list").fetchall():
        name = row["name"]
        if row["type"] != "table" or name.startswith(("sqlite_", "_migration_")):
            continue
        vector = db.execute("SELECT * FROM pragma_table_xinfo(?)", (name,)).fetchall()
        columns = [
            {"name": c["name"], "type": affinity(c["type"]), "declaration": c["type"],
             "required": bool(c["notnull"] or c["pk"]), "key": c["pk"],
             "hasDefault": c["dflt_value"] is not None, "generated": bool(c["hidden"])}
            for c in vector
        ]
        definition = db.execute(
            "SELECT name, sql FROM sqlite_schema WHERE name=? OR (tbl_name=? AND type IN ('index','trigger')) ORDER BY name",
            (name, name),
        ).fetchall()
        result.append({"name": name, "columns": columns, "fingerprint": digest([list(x) for x in definition])})
    return sorted(result, key=lambda x: x["name"])


def select_table(path, name):
    with opened(path) as db:
        for table in tables(db):
            if table["name"] == name:
                return table
    raise Problem(422, "TABLE_NOT_FOUND", "Таблица не найдена в каталоге подключённой базы.")


def catalog(source, target):
    with opened(source) as s, opened(target) as t:
        return {"source": tables(s), "target": tables(t), "batchSize": BATCH_SIZE}


def mapping_config(source, target, payload):
    fields = ("sourceTable", "targetTable", "mappings", "rules")
    validate_object(payload, fields, fields)
    st = select_table(source, payload["sourceTable"])
    tt = select_table(target, payload["targetTable"])
    keys = [c for c in st["columns"] if c["key"]]
    if len(keys) != 1 or keys[0]["declaration"].upper() != "INTEGER":
        raise Problem(422, "SOURCE_KEY_REQUIRED", "Таблице источника нужен один ключ INTEGER PRIMARY KEY.")

    s_columns = {c["name"]: c for c in st["columns"]}
    t_columns = {c["name"]: c for c in tt["columns"] if not c["generated"]}
    mappings = payload["mappings"]
    if not isinstance(mappings, list) or not 1 <= len(mappings) <= 64:
        raise Problem(422, "MAPPING_REQUIRED", "Задайте от 1 до 64 соответствий.")
    used = set()
    for mapping in mappings:
        fields = ("source", "target", "transform")
        validate_object(mapping, fields, fields)
        src, dst, op = (mapping[k] for k in fields)
        if not all(isinstance(v, str) for v in (src, dst, op)) or src not in s_columns or dst not in t_columns or dst in used:
            raise Problem(422, "MAPPING_INCOMPATIBLE", "Проверьте имена полей и уникальность целевого столбца.")
        source_type, target_type = s_columns[src]["type"], t_columns[dst]["type"]
        compatible = (source_type == target_type if op == "identity" else
                      op in TRANSFORMS and TRANSFORMS[op][0] == target_type
                      and source_type in TRANSFORMS[op][1])
        if target_type not in {"TEXT", "INTEGER", "REAL"} or not compatible:
            raise Problem(422, "MAPPING_INCOMPATIBLE", f"Укажите допустимое преобразование для поля {dst}.")
        used.add(dst)
    needed = {c["name"] for c in t_columns.values() if c["required"] and not c["hasDefault"]}
    if not needed <= used:
        raise Problem(422, "MAPPING_INCOMPATIBLE", "Сопоставьте обязательные поля приёмника.",
                      details=sorted(needed - used))

    rules = payload["rules"]
    if not isinstance(rules, list) or len(rules) > 64:
        raise Problem(422, "INVALID_RULE", "Можно задать до 64 правил.")
    for rule in rules:
        validate_object(rule, ("field", "kind", "min", "max"), ("field", "kind"))
        kind, field = rule["kind"], rule["field"]
        if not isinstance(field, str) or field not in used or kind not in ("required", "email", "range"):
            raise Problem(422, "INVALID_RULE", "Правило должно относиться к сопоставленному полю.")
        target_type = t_columns[field]["type"]
        if kind == "email" and target_type != "TEXT":
            raise Problem(422, "INVALID_RULE", "Проверка формата адреса применяется к тексту.")
        if kind == "range":
            bounds = [rule.get("min"), rule.get("max")]
            if (target_type not in ("INTEGER", "REAL")
                    or not all(type(n) in (int, float) and abs(n) <= LIMIT_INT for n in bounds)
                    or bounds[0] > bounds[1]):
                raise Problem(422, "INVALID_RULE", "Введите допустимые границы числового интервала.")
        elif "min" in rule or "max" in rule:
            raise Problem(422, "INVALID_RULE", "Границы применяются только к числовому интервалу.")

    return {
        **payload, "sourceKey": keys[0]["name"], "sourceFingerprint": st["fingerprint"],
        "targetFingerprint": tt["fingerprint"],
        "targetTypes": {name: t_columns[name]["type"] for name in sorted(used)},
        "requiredTarget": sorted(c["name"] for c in t_columns.values() if c["required"] and c["name"] in used),
    }


def check_schema(source, target, cfg):
    for path, kind in ((source, "source"), (target, "target")):
        if select_table(path, cfg[kind + "Table"])["fingerprint"] != cfg[kind + "Fingerprint"]:
            raise Problem(409, "SCHEMA_CHANGED", "Структура базы изменилась. Согласуйте новую конфигурацию.")


def serial_value(value):
    if isinstance(value, bytes):
        return {"binaryHex": value.hex()}
    if type(value) is float and not math.isfinite(value):
        return {"nonFinite": str(value)}
    return value


def read_batch(source, cfg, limit, after=None):
    columns = list(dict.fromkeys([cfg["sourceKey"], *(m["source"] for m in cfg["mappings"])]))
    fields = ", ".join(ident(c) for c in columns)
    table, key = ident(cfg["sourceTable"]), ident(cfg["sourceKey"])
    where = f" WHERE {key}>?" if after is not None else ""
    params = (after, limit) if after is not None else (limit,)
    with opened(source) as db:
        sql = f"SELECT {fields} FROM {table}{where} ORDER BY {key} LIMIT ?"
        return [{k: serial_value(row[k]) for k in columns} for row in db.execute(sql, params)]


def project(value, operation, typename):
    if value is None:
        return None
    if isinstance(value, (dict, list)):
        raise ValueError("non-scalar")
    if operation in ("trim", "lower"):
        if not isinstance(value, str):
            raise ValueError("non-text")
        value = value.strip()
        if operation == "lower":
            value = value.lower()
    elif operation == "text":
        value = str(value)
    elif operation == "integer":
        if type(value) is float and not value.is_integer():
            raise ValueError("fractional")
        if isinstance(value, str) and not WHOLE.fullmatch(value.strip()):
            raise ValueError("non-integer")
        value = int(value)
    elif operation == "real":
        value = float(value)
    if typename == "INTEGER" and (type(value) is not int or not -LIMIT_INT <= value < LIMIT_INT):
        raise ValueError("integer type or overflow")
    if typename == "REAL" and (type(value) not in (int, float) or not math.isfinite(value)):
        raise ValueError("non-finite or non-numeric")
    if typename == "TEXT" and not isinstance(value, str):
        raise ValueError("non-text")
    return value


def transform_row(row, cfg):
    mapped, errors = {}, []
    invalid = set()
    for m in cfg["mappings"]:
        field = m["target"]
        try:
            mapped[field] = project(row.get(m["source"]), m["transform"], cfg["targetTypes"][field])
        except (ValueError, TypeError, OverflowError):
            errors.append({"field": field, "code": "TYPE_CONVERSION"})
            invalid.add(field)
    explicit_required = {rule["field"] for rule in cfg["rules"] if rule["kind"] == "required"}
    rules = cfg["rules"] + [
        {"field": field, "kind": "required"} for field in cfg["requiredTarget"] if field not in explicit_required
    ]
    for rule in rules:
        field, kind = rule["field"], rule["kind"]
        if field in invalid:
            continue
        value = mapped[field]
        if kind == "required" and (value is None or value == ""):
            errors.append({"field": field, "code": "REQUIRED"})
        elif value not in (None, ""):
            if kind == "email" and not EMAIL.fullmatch(value):
                errors.append({"field": field, "code": "EMAIL_FORMAT"})
            if kind == "range" and not rule["min"] <= value <= rule["max"]:
                errors.append({"field": field, "code": "OUT_OF_RANGE"})
    return mapped, errors


def snapshot(source, path):
    if path.exists():
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    with opened(source) as db, opened(temporary, "rwc") as copy:
        db.backup(copy)
    os.replace(temporary, path)


def load_batch(target, run_key, batch_no, payload_hash, cfg, valid_rows):
    cols = list(cfg["targetTypes"])
    placeholders = ", ".join("?" for _ in cols)
    names = ", ".join(ident(c) for c in cols)
    sql = f"INSERT OR ABORT INTO {ident(cfg['targetTable'])} ({names}) VALUES ({placeholders})"
    with transaction(target) as db:
        data = db.execute(
            f"SELECT payload_hash, outcome FROM {LEDGER} WHERE run_key=? AND batch_no=?",
            (run_key, batch_no),
        ).fetchone()
        if data:
            if data["payload_hash"] != payload_hash:
                raise Problem(409, "RECEIPT_CONFLICT", "Содержимое пакета отличается от зафиксированной квитанции.")
            return json.loads(data["outcome"])

        target_definition = next((t for t in tables(db) if t["name"] == cfg["targetTable"]), None)
        if not target_definition or target_definition["fingerprint"] != cfg["targetFingerprint"]:
            raise Problem(409, "SCHEMA_CHANGED", "Схема приёмника изменилась при исполнении.")
        written = 0
        rejects = {}
        for key, row in valid_rows:
            try:
                db.execute(sql, tuple(row[c] for c in cols))
                written += 1
            except sqlite3.IntegrityError:
                rejects[str(key)] = [{"field": "", "code": "TARGET_CONSTRAINT"}]
        outcome = {"written": written, "rejects": rejects}
        db.execute(f"INSERT INTO {LEDGER} VALUES (?,?,?,?)", (run_key, batch_no, payload_hash, json_text(outcome)))
        return outcome


def prepare_ledger(target):
    with opened(target, "rw") as db:
        db.execute(f"""CREATE TABLE IF NOT EXISTS {LEDGER}(
            run_key TEXT NOT NULL, batch_no INTEGER NOT NULL,
            payload_hash TEXT NOT NULL, outcome TEXT NOT NULL, PRIMARY KEY(run_key, batch_no))""")


def receipt_exists(target, run_key):
    with opened(target) as db:
        return db.execute(f"SELECT 1 FROM {LEDGER} WHERE run_key=? LIMIT 1", (run_key,)).fetchone() is not None
