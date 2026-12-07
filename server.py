#!/usr/bin/env python3
import time
import signal
import sys
import uuid
from file import (
    file_lock, read_state_unlocked, write_state_unlocked,
    register_server, update_server_heartbeat
)

SERVER_ID = f"server-{uuid.uuid4().hex[:6]}"
POLL_INTERVAL = 0.1
HEARTBEAT_INTERVAL = 2.0

def process_requests():
    with file_lock():
        state = read_state_unlocked()
        requests = state.get("requests", {})
        
        # Ищем запросы, адресованные нашему серверу
        for req_id, req in list(requests.items()):
            if req.get("server_id") == SERVER_ID and req.get("type") == "ping":
                # Формируем ответ
                state["responses"][req_id] = {
                    "status": "ok",
                    "message": "pong",
                    "timestamp": time.time()
                }
                # Удаляем обработанный запрос
                del state["requests"][req_id]
        
        write_state_unlocked(state)

def run_server():
    print(f"[{SERVER_ID}] Сервер запущен.")
    register_server(SERVER_ID)
    
    stop_flag = {"stop": False}
    def signal_handler(signum, frame):
        print(f"\n[{SERVER_ID}] Завершение работы...")
        stop_flag["stop"] = True
        
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    last_heartbeat = time.time()

    while not stop_flag["stop"]:
        try:
            # Обновляем heartbeat, чтобы клиенты знали, что мы живы
            if time.time() - last_heartbeat >= HEARTBEAT_INTERVAL:
                update_server_heartbeat(SERVER_ID)
                last_heartbeat = time.time()
            
            process_requests()
            
        except Exception as e:
            print(f"[{SERVER_ID}] Ошибка: {e}", file=sys.stderr)
            
        time.sleep(POLL_INTERVAL)

    # При выходе помечаем сервер как остановленный
    with file_lock():
        state = read_state_unlocked()
        if SERVER_ID in state["servers"]:
            state["servers"][SERVER_ID]["status"] = "stopped"
            write_state_unlocked(state)
            
    print(f"[{SERVER_ID}] Остановлен.")

if __name__ == "__main__":
    run_server()
