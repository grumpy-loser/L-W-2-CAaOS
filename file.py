import json
import os
import uuid   
import time
from contextlib import contextmanager
from pathlib import Path

DATA_FILE = Path(__file__).resolve().with_name("ipc_data.json")
LOCK_FILE = Path(__file__).resolve().with_name("ipc_data.lock")
HEARTBEAT_TTL = 6.0
PONG_POLL_INTERVAL = 0.05  
REQUEST_TTL = 60.0

@contextmanager
def file_lock():
    LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)

    with open(LOCK_FILE, "a+b") as lock_fp:
        lock_fp.seek(0, os.SEEK_END)
        if lock_fp.tell() == 0:
            lock_fp.write(b"\0")
            lock_fp.flush()
        lock_fp.seek(0)

        if os.name == "nt":
            import msvcrt
            while True:
                try:
                    lock_fp.seek(0)
                    msvcrt.locking(lock_fp.fileno(), msvcrt.LK_NBLCK, 1)
                    break
                except OSError:
                    time.sleep(0.05)

            try:
                yield
            finally:
                lock_fp.seek(0)
                msvcrt.locking(lock_fp.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl
            fcntl.flock(lock_fp.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(lock_fp.fileno(), fcntl.LOCK_UN)


def empty_state():
    return {"servers": {}, "clients": {}, "requests": {}}


def read_state_unlocked():
    if not DATA_FILE.exists():
        return empty_state()

    try:
        with open(DATA_FILE, "r", encoding="utf-8") as file:
            state = json.load(file)
        if not isinstance(state, dict):
            raise ValueError("Корень файла данных должен быть объектом JSON")
        for key in ("servers", "clients", "requests"):
            if not isinstance(state.get(key), dict):
                state[key] = {}
        return state
    except (json.JSONDecodeError, OSError, ValueError) as exc:
        raise RuntimeError(f"Не удалось прочитать общий файл {DATA_FILE}: {exc}") from exc


def write_state_unlocked(state):
    with open(DATA_FILE, "w", encoding="utf-8") as file:
        json.dump(state, file, ensure_ascii=False, indent=2)
        file.flush()
        os.fsync(file.fileno())


def update_client_heartbeat(client_id):
    with file_lock():
        state = read_state_unlocked()
        client = state["clients"].get(client_id)
        if client:
            client["heartbeat"] = time.time()
            write_state_unlocked(state)


def get_available_servers():
    now = time.time()
    with file_lock():
        state = read_state_unlocked()
        return [
            (server_id, item.get("name", server_id))
            for server_id, item in state["servers"].items()
            if item.get("status") == "running"
            and now - item.get("heartbeat", 0) <= HEARTBEAT_TTL]


def register_client(client_id):

    with file_lock():
        state = read_state_unlocked()
        state["clients"][client_id] = {
            "heartbeat": time.time(),
            "registered": time.time(),
        }
        write_state_unlocked(state)

        def send_ping(client_id, server_id):

    request_id = uuid.uuid4().hex
    with file_lock():
        state = read_state_unlocked()
        server = state["servers"].get(server_id)
        if not server or server.get("status") != "running":
            raise RuntimeError(f"Сервер {server_id} недоступен")

        state["requests"][request_id] = {
            "client_id": client_id,
            "server_id": server_id,
            "type": "ping",
            "status": "pending",    
            "response": None,
            "created": time.time(),
            "answered": None,
        }
        write_state_unlocked(state)
    return request_id

def wait_for_pong(request_id, timeout=5.0):

    deadline = time.time() + timeout
    while time.time() < deadline:
        with file_lock():
            state = read_state_unlocked()
            req = state["requests"].get(request_id)
            if req is None:           # запрос уже убрали (например, чужой cleanup)
                return None
            if req.get("status") == "answered":
                return req.get("response")
        time.sleep(PONG_POLL_INTERVAL)
    return None

def cleanup_request(request_id):

    with file_lock():
        state = read_state_unlocked()
        state["requests"].pop(request_id, None)
        write_state_unlocked(state)

        

def _gc_requests(state, now=None):
    now = now or time.time()
    stale = [
        rid for rid, r in state["requests"].items()
        if now - r.get("created", now) > REQUEST_TTL
    ]
    for rid in stale:
        del state["requests"][rid]