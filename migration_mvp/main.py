"""Run the browser client, JSON API and isolated migration worker on loopback."""

import argparse
import hmac
import json
import logging
import os
import re
import secrets
import sqlite3
import threading
import uuid
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from demo import DEMO_TOKENS, demo_config, initialize_demo
from migration_core import Problem, json_text
from migration_service import MigrationService, parse_id

WEB = Path(__file__).with_name("web")
STATIC = {"/": ("index.html", "text/html; charset=utf-8"),
          "/ui.js": ("ui.js", "text/javascript; charset=utf-8"),
          "/ui.css": ("ui.css", "text/css; charset=utf-8")}
REQUEST_ROUTE = re.compile(r"/api/v1/migration-requests/([^/]+)(?:/(submit|approve|rework|start))?")
SESSION_ROUTE = re.compile(r"/api/v1/migration-sessions/([^/]+)(?:/(quarantine|quality-report|events))?")
API = "/api/v1/"
BODY_LIMIT = 2 * 1024 * 1024
logger = logging.getLogger("migration")


@contextmanager
def worker_lock(path):
    with path.open("a+b") as lockfile:
        if lockfile.tell() == 0:
            lockfile.write(b"\0")
            lockfile.flush()
        lockfile.seek(0)
        if os.name == "nt":
            import msvcrt
            try:
                msvcrt.locking(lockfile.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError as err:
                raise RuntimeError("В этой папке уже работает экземпляр приложения.") from err
        else:
            import fcntl
            try:
                fcntl.flock(lockfile, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as err:
                raise RuntimeError("В этой папке уже работает экземпляр приложения.") from err
        yield


def reject_constant(_):
    raise ValueError("Non-standard numeric constant")


class ApiHandler(BaseHTTPRequestHandler):
    def setup(self):
        super().setup()
        self.connection.settimeout(8)

    def correlation(self):
        value = self.headers.get("X-Correlation-Id", "")
        try:
            return str(uuid.UUID(value))
        except ValueError:
            return str(uuid.uuid4())

    def send_bytes(self, status, content, mime, headers=None, head=False):
        self.send_response(status)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(content)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'; base-uri 'none'")
        self.send_header("Referrer-Policy", "no-referrer")
        if headers:
            for name, value in headers.items():
                self.send_header(name, value)
        self.end_headers()
        if not head:
            self.wfile.write(content)

    def body(self):
        if self.headers.get_content_type() != "application/json":
            raise Problem(415, "JSON_REQUIRED", "Передайте тело с типом application/json.")
        try:
            length = int(self.headers.get("Content-Length", ""))
        except ValueError as err:
            raise Problem(411, "LENGTH_REQUIRED", "Обязателен заголовок Content-Length.") from err
        if not 0 < length <= BODY_LIMIT:
            raise Problem(413, "BODY_LIMIT", "Размер тела запроса должен быть от 1 байта до 2 МиБ.")
        raw = self.rfile.read(length)
        try:
            parsed = json.loads(raw.decode("utf-8"), parse_constant=reject_constant)
            json_text(parsed).encode("utf-8")
            return parsed
        except (ValueError, RecursionError, UnicodeError) as err:
            raise Problem(400, "INVALID_JSON", "Передайте корректный JSON в UTF-8.") from err

    def authenticate(self):
        raw = self.headers.get("Authorization", "")
        candidate = raw.removeprefix("Bearer ").encode("utf-8")
        for role, token in self.server.tokens.items():
            if raw.startswith("Bearer ") and hmac.compare_digest(token.encode("utf-8"), candidate):
                return role
        raise Problem(401, "UNAUTHORIZED", "Выберите роль или введите действующий ключ доступа.")

    def do_GET(self):
        self.handle_method("GET")

    def do_HEAD(self):
        self.handle_method("HEAD")

    def do_POST(self):
        self.handle_method("POST")

    def do_PUT(self):
        self.handle_method("PUT")

    def log_message(self, _format, *_args):
        return

    def handle_method(self, method):
        correlation = self.correlation()
        request_headers = {"X-Correlation-Id": correlation}
        try:
            location = urlsplit(self.path)
            path = location.path
            host = self.headers.get("Host", "").partition(":")[0].lower()
            if host not in ("127.0.0.1", "localhost"):
                raise Problem(400, "LOCAL_ONLY", "Используйте локальный адрес приложения.")
            if method in ("GET", "HEAD") and path in STATIC:
                name, mime = STATIC[path]
                self.send_bytes(200, (WEB / name).read_bytes(), mime, request_headers, method == "HEAD")
                return
            if len(location.query) > 1024:
                raise Problem(400, "INVALID_QUERY", "Слишком длинная строка параметров.")
            parsed = parse_qs(location.query, keep_blank_values=True, max_num_fields=16)
            if any(len(values) != 1 for values in parsed.values()):
                raise Problem(400, "INVALID_QUERY", "Параметр передан несколько раз.")
            params = {name: values[0] for name, values in parsed.items()}
            status, result, additional = self.dispatch(method, path, params)
            self.send_bytes(status, json_text(result).encode("utf-8"), "application/json; charset=utf-8",
                            {**request_headers, **additional}, method == "HEAD")
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            return
        except Problem as err:
            self.write_problem(err, correlation, method == "HEAD")
        except ValueError:
            self.write_problem(Problem(400, "INVALID_QUERY", "Проверьте адрес и параметры."), correlation)
        except sqlite3.Error as err:
            code = getattr(err, "sqlite_errorcode", 0) & 255
            if code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                problem = Problem(503, "STORAGE_BUSY", "Хранилище занято. Повторите запрос.", retry_after=1)
            else:
                logger.error("Request %s: %s", correlation, type(err).__name__)
                problem = Problem(503, "STORAGE_ERROR", "Проверьте доступность файлов баз данных.")
            self.write_problem(problem, correlation)

    def write_problem(self, err, correlation, head=False):
        document = {"code": err.code, "message": str(err), "correlationId": correlation,
                    "retryable": err.retry_after is not None}
        headers = {"X-Correlation-Id": correlation}
        if err.details is not None:
            document["details"] = err.details
        if err.retry_after is not None:
            headers["Retry-After"] = str(err.retry_after)
        if err.status == 401:
            headers["WWW-Authenticate"] = "Bearer"
        try:
            self.send_bytes(err.status, json_text(document).encode("utf-8"),
                            "application/json; charset=utf-8", headers, head)
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            return

    def dispatch(self, method, path, params):
        if method == "GET" and path == API + "demo":
            if not self.server.demo:
                raise Problem(404, "NOT_FOUND", "Демонстрационные учётные записи отключены.")
            return 200, {"tokens": DEMO_TOKENS, "configuration": demo_config()}, {}
        role = self.authenticate()
        service = self.server.service
        session_match = SESSION_ROUTE.fullmatch(path)
        if params and not (session_match and session_match[2] == "quarantine"):
            raise Problem(400, "INVALID_QUERY", "Эта операция не принимает параметры URL.")

        if method == "GET":
            if path == API + "me":
                return 200, {"role": role}, {}
            if path == API + "capabilities":
                return 200, {"quarantinePagination": True}, {}
            if path == API + "catalog":
                return 200, service.metadata(), {}
            if path == API + "migration-requests":
                return 200, {"items": service.list_requests()}, {}
            if session_match:
                sid, action = parse_id(session_match[1]), session_match[2]
                if action == "quarantine":
                    return 200, service.quarantine(role, sid, params), {}
                if action == "quality-report":
                    return 200, service.report(sid), {}
                if action == "events":
                    return 200, {"items": service.events(sid)}, {}
                return 200, service.session(sid), {}

        if method == "POST":
            if path == API + "migration-requests":
                request = service.save_request(role, self.body())
                return 201, request, {"Location": API + "migration-requests/" + request["requestId"]}
            if path == API + "validations":
                return 200, service.validate(self.body()), {}

        request_match = REQUEST_ROUTE.fullmatch(path)
        if request_match:
            rid, action = parse_id(request_match[1]), request_match[2]
            if method == "GET" and action is None:
                return 200, service.request(rid), {}
            if method == "PUT" and action is None:
                return 200, service.save_request(role, self.body(), rid), {}
            if method == "POST" and action == "start":
                result = service.start(role, rid, self.headers.get("Idempotency-Key"), self.body())
                return 202, result, {"Location": API + "migration-sessions/" + result["sessionId"]}
            if method == "POST" and action in ("submit", "approve", "rework"):
                return 200, service.review(role, rid, action, self.body()), {}
        raise Problem(404, "NOT_FOUND", "Операция API не найдена.")


def create_server(service, port, tokens, demo):
    server = ThreadingHTTPServer(("127.0.0.1", port), ApiHandler)
    server.service = service
    server.tokens = tokens
    server.demo = demo
    return server


def main():
    parser = argparse.ArgumentParser(description="Стенд управляемой миграции данных")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--data-dir", type=Path, default=Path(__file__).with_name("demo-data"))
    parser.add_argument("--source", type=Path)
    parser.add_argument("--target", type=Path)
    args = parser.parse_args()
    if not 0 <= args.port <= 65535:
        parser.error("--port должен быть в диапазоне от 0 до 65535.")
    if (args.source is None) != (args.target is None):
        parser.error("Передайте оба аргумента --source и --target.")
    is_demo = args.source is None
    home = args.data_dir.resolve()
    source = (args.source or home / "source.sqlite").resolve()
    target = (args.target or home / "target.sqlite").resolve()
    if len({source, target, home / "service.sqlite"}) != 3:
        parser.error("Укажите отдельные файлы источника, приёмника и хранилища приложения.")
    if not is_demo and not (source.is_file() and target.is_file()):
        parser.error("Для собственных данных оба файла SQLite должны существовать.")
    home.mkdir(parents=True, exist_ok=True)
    tokens = DEMO_TOKENS if is_demo else {
        role: os.environ.get("MIGRATION_" + role.upper() + "_TOKEN") or secrets.token_urlsafe(24)
        for role in DEMO_TOKENS
    }
    if not is_demo and (len(set(tokens.values())) != 2 or any(len(token) < 16 for token in tokens.values())):
        parser.error("Ключи ролей должны различаться и иметь длину не менее 16 символов.")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    with worker_lock(home / "worker.lock"):
        if is_demo:
            initialize_demo(source, target)
        service = MigrationService(home, source, target)
        with create_server(service, args.port, tokens, is_demo) as server:
            stop = threading.Event()
            worker = threading.Thread(target=service.work, args=(stop,), name="migration-worker", daemon=True)
            worker.start()
            print(f"Миграция данных: http://127.0.0.1:{server.server_port}", flush=True)
            if not is_demo:
                for role, token in tokens.items():
                    if not os.environ.get("MIGRATION_" + role.upper() + "_TOKEN"):
                        print(f"Ключ {role} на этот запуск: {token}", flush=True)
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass
            finally:
                stop.set()
                worker.join()


if __name__ == "__main__":
    main()
