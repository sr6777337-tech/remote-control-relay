#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
═══════════════════════════════════════════════════════════════
  RELAY SERVER - Центральный сервер-посредник
  Для соединения компьютеров через интернет БЕЗ настройки
═══════════════════════════════════════════════════════════════

Этот сервер должен работать на облачном VPS с публичным IP.
Он соединяет клиентов между собой через интернет.

Бесплатные варианты размещения:
  • Railway.app (500 часов/месяц бесплатно)
  • Render.com (750 часов/месяц бесплатно)  
  • Fly.io (бесплатный тариф)
  • Oracle Cloud (всегда бесплатно)

"""

import socket
import threading
import time
import json
import random
import hashlib
from datetime import datetime
from http.server import HTTPServer, BaseHTTPRequestHandler
import os

# Конфигурация
RELAY_HOST = '0.0.0.0'  # Слушать на всех интерфейсах
HTTP_PORT = int(os.environ.get('PORT', 10000))  # HTTP порт для Render
RELAY_PORT = HTTP_PORT   # Используем тот же порт что и HTTP (Render требует)
HEARTBEAT_TIMEOUT = 30   # Таймаут для отключения клиента (секунды)

# Хранилище подключенных клиентов
# Формат: {client_id: {'socket': sock, 'type': 'server'/'client', 'last_heartbeat': time, 'info': {}}}
clients = {}
clients_lock = threading.Lock()

# Хранилище активных сессий
# Формат: {session_id: {'server_id': id, 'client_id': id}}
sessions = {}
sessions_lock = threading.Lock()


def generate_client_id():
    """Генерирует уникальный 9-значный ID для клиента"""
    while True:
        client_id = str(random.randint(100000000, 999999999))
        with clients_lock:
            if client_id not in clients:
                return client_id


def log(message):
    """Логирование с временной меткой"""
    timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    print(f"[{timestamp}] {message}")


def send_message(sock, msg_type, data):
    """Отправка JSON сообщения клиенту"""
    try:
        message = {
            'type': msg_type,
            'data': data,
            'timestamp': time.time()
        }
        json_data = json.dumps(message).encode('utf-8')
        length = len(json_data)
        
        # Отправляем длину (4 байта) + данные
        sock.sendall(length.to_bytes(4, byteorder='big'))
        sock.sendall(json_data)
        return True
    except Exception as e:
        log(f"Ошибка отправки сообщения: {e}")
        return False


def receive_message(sock):
    """Получение JSON сообщения от клиента"""
    try:
        # Получаем длину сообщения (4 байта)
        length_bytes = sock.recv(4)
        if not length_bytes or len(length_bytes) != 4:
            return None
        
        length = int.from_bytes(length_bytes, byteorder='big')
        
        # Получаем данные
        data = b''
        while len(data) < length:
            chunk = sock.recv(min(length - len(data), 65536))
            if not chunk:
                return None
            data += chunk
        
        message = json.loads(data.decode('utf-8'))
        return message
    except Exception as e:
        log(f"Ошибка получения сообщения: {e}")
        return None


def handle_register(sock, addr, message):
    """Обработка регистрации нового клиента"""
    client_type = message['data'].get('client_type', 'unknown')
    client_info = message['data'].get('info', {})
    
    # Генерируем ID
    client_id = generate_client_id()
    
    # Сохраняем клиента
    with clients_lock:
        clients[client_id] = {
            'socket': sock,
            'type': client_type,
            'last_heartbeat': time.time(),
            'info': client_info,
            'address': addr
        }
    
    log(f"✅ Новый клиент зарегистрирован: ID={client_id}, Тип={client_type}, Адрес={addr}")
    
    # Отправляем ID клиенту
    send_message(sock, 'registered', {
        'client_id': client_id,
        'message': 'Успешная регистрация на relay-сервере'
    })
    
    return client_id


def handle_heartbeat(client_id):
    """Обработка heartbeat от клиента"""
    with clients_lock:
        if client_id in clients:
            clients[client_id]['last_heartbeat'] = time.time()
            return True
    return False


def handle_list_servers(sock, client_id):
    """Отправка списка доступных серверов"""
    servers_list = []
    
    with clients_lock:
        for cid, client in clients.items():
            if client['type'] == 'server':
                # Проверяем что сервер активен
                if time.time() - client['last_heartbeat'] < HEARTBEAT_TIMEOUT:
                    servers_list.append({
                        'id': cid,
                        'info': client['info']
                    })
    
    send_message(sock, 'servers_list', {'servers': servers_list})
    log(f"📋 Отправлен список серверов клиенту {client_id}: {len(servers_list)} серверов")


def handle_connect_request(sock, client_id, target_server_id):
    """Обработка запроса на подключение к серверу"""
    log(f"🔗 Клиент {client_id} хочет подключиться к серверу {target_server_id}")
    
    with clients_lock:
        if target_server_id not in clients:
            send_message(sock, 'error', {'message': 'Сервер не найден'})
            log(f"❌ Сервер {target_server_id} не найден")
            return
        
        if clients[target_server_id]['type'] != 'server':
            send_message(sock, 'error', {'message': 'Указанный ID не является сервером'})
            return
        
        server_socket = clients[target_server_id]['socket']
    
    # Создаем сессию
    session_id = hashlib.md5(f"{client_id}{target_server_id}{time.time()}".encode()).hexdigest()[:16]
    
    with sessions_lock:
        sessions[session_id] = {
            'server_id': target_server_id,
            'client_id': client_id,
            'created_at': time.time()
        }
    
    # Уведомляем сервер о новом подключении
    send_message(server_socket, 'new_connection', {
        'session_id': session_id,
        'client_id': client_id
    })
    
    # Уведомляем клиента об успехе
    send_message(sock, 'connected', {
        'session_id': session_id,
        'server_id': target_server_id
    })
    
    log(f"✅ Установлено соединение: Клиент {client_id} <-> Сервер {target_server_id} (Сессия {session_id})")


def relay_data(from_id, to_id, data):
    """Пересылка данных между клиентом и сервером"""
    with clients_lock:
        if to_id not in clients:
            return False
        
        to_socket = clients[to_id]['socket']
    
    try:
        # Пересылаем данные как есть
        return send_message(to_socket, 'relay_data', {
            'from': from_id,
            'payload': data
        })
    except Exception as e:
        log(f"❌ Ошибка пересылки данных от {from_id} к {to_id}: {e}")
        return False


def handle_data(client_id, message):
    """Обработка данных для пересылки"""
    session_id = message['data'].get('session_id')
    payload = message['data'].get('payload')
    
    with sessions_lock:
        if session_id not in sessions:
            log(f"❌ Сессия {session_id} не найдена")
            return
        
        session = sessions[session_id]
    
    # Определяем получателя
    if client_id == session['server_id']:
        target_id = session['client_id']
    elif client_id == session['client_id']:
        target_id = session['server_id']
    else:
        log(f"❌ Клиент {client_id} не принадлежит к сессии {session_id}")
        return
    
    # Пересылаем данные
    relay_data(client_id, target_id, payload)


def handle_disconnect(client_id):
    """Обработка отключения клиента"""
    # Закрываем все сессии клиента
    sessions_to_remove = []
    
    with sessions_lock:
        for session_id, session in sessions.items():
            if session['server_id'] == client_id or session['client_id'] == client_id:
                sessions_to_remove.append(session_id)
                
                # Уведомляем другого участника сессии
                other_id = session['server_id'] if session['client_id'] == client_id else session['client_id']
                with clients_lock:
                    if other_id in clients:
                        send_message(clients[other_id]['socket'], 'peer_disconnected', {
                            'session_id': session_id
                        })
        
        for session_id in sessions_to_remove:
            del sessions[session_id]
    
    # Удаляем клиента
    with clients_lock:
        if client_id in clients:
            try:
                clients[client_id]['socket'].close()
            except:
                pass
            client_type = clients[client_id]['type']
            del clients[client_id]
            log(f"🔌 Клиент отключен: ID={client_id}, Тип={client_type}")


def client_handler(sock, addr):
    """Обработчик клиентского подключения"""
    client_id = None
    
    try:
        log(f"🌐 Новое подключение: {addr}")
        
        # Ожидаем регистрацию
        message = receive_message(sock)
        if not message or message['type'] != 'register':
            log(f"❌ Неверное сообщение регистрации от {addr}")
            return
        
        client_id = handle_register(sock, addr, message)
        
        # Основной цикл обработки сообщений
        while True:
            message = receive_message(sock)
            if not message:
                break
            
            msg_type = message['type']
            
            if msg_type == 'heartbeat':
                handle_heartbeat(client_id)
            
            elif msg_type == 'list_servers':
                handle_list_servers(sock, client_id)
            
            elif msg_type == 'connect':
                target_id = message['data'].get('target_id')
                handle_connect_request(sock, client_id, target_id)
            
            elif msg_type == 'data':
                handle_data(client_id, message)
            
            elif msg_type == 'disconnect':
                break
            
            else:
                log(f"⚠️ Неизвестный тип сообщения: {msg_type} от {client_id}")
    
    except Exception as e:
        log(f"❌ Ошибка обработки клиента {client_id}: {e}")
    
    finally:
        if client_id:
            handle_disconnect(client_id)


def cleanup_inactive_clients():
    """Фоновая задача для очистки неактивных клиентов"""
    while True:
        time.sleep(10)  # Проверяем каждые 10 секунд
        
        current_time = time.time()
        inactive_clients = []
        
        with clients_lock:
            for client_id, client in clients.items():
                if current_time - client['last_heartbeat'] > HEARTBEAT_TIMEOUT:
                    inactive_clients.append(client_id)
        
        # Отключаем неактивных клиентов
        for client_id in inactive_clients:
            log(f"⏰ Таймаут клиента {client_id}")
            handle_disconnect(client_id)


def print_status():
    """Периодический вывод статуса сервера"""
    while True:
        time.sleep(60)  # Каждую минуту
        
        with clients_lock:
            servers_count = sum(1 for c in clients.values() if c['type'] == 'server')
            clients_count = sum(1 for c in clients.values() if c['type'] == 'client')
        
        with sessions_lock:
            sessions_count = len(sessions)
        
        log(f"📊 Статус: Серверов={servers_count}, Клиентов={clients_count}, Активных сессий={sessions_count}")


class HealthCheckHandler(BaseHTTPRequestHandler):
    """HTTP handler для health-check Render"""
    
    def do_GET(self):
        """Обработка GET запросов"""
        self.send_response(200)
        self.send_header('Content-type', 'text/html')
        self.end_headers()
        
        with clients_lock:
            servers_count = sum(1 for c in clients.values() if c['type'] == 'server')
            clients_count = sum(1 for c in clients.values() if c['type'] == 'client')
        
        with sessions_lock:
            sessions_count = len(sessions)
        
        html = f"""
        <html>
        <head><title>Relay Server Status</title></head>
        <body>
            <h1>🚀 Relay Server is Running!</h1>
            <p><strong>Status:</strong> ✅ Online</p>
            <p><strong>Relay Port:</strong> {RELAY_PORT}</p>
            <p><strong>HTTP Port:</strong> {HTTP_PORT}</p>
            <hr>
            <h2>📊 Statistics</h2>
            <p><strong>Connected Servers:</strong> {servers_count}</p>
            <p><strong>Connected Clients:</strong> {clients_count}</p>
            <p><strong>Active Sessions:</strong> {sessions_count}</p>
            <hr>
            <p><em>Remote Control Relay Server v1.0</em></p>
        </body>
        </html>
        """
        self.wfile.write(html.encode())
    
    def log_message(self, format, *args):
        """Отключаем логи HTTP запросов"""
        pass


def start_http_server():
    """Запуск HTTP сервера для Render health-check"""
    try:
        http_server = HTTPServer((RELAY_HOST, HTTP_PORT), HealthCheckHandler)
        log(f"🌐 HTTP сервер запущен на порту {HTTP_PORT}")
        http_server.serve_forever()
    except Exception as e:
        log(f"❌ Ошибка HTTP сервера: {e}")


def main():
    """Главная функция relay-сервера"""
    print("""
═══════════════════════════════════════════════════════════════
  
         RELAY SERVER - Центральный сервер-посредник
         Версия 1.0
  
═══════════════════════════════════════════════════════════════
    """)
    
    # Создаем серверный сокет
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    
    try:
        server_socket.bind((RELAY_HOST, RELAY_PORT))
        server_socket.listen(100)  # Максимум 100 подключений в очереди
        
        log(f"🚀 Relay-сервер запущен на {RELAY_HOST}:{RELAY_PORT}")
        log(f"🌐 HTTP сервер запущен на {RELAY_HOST}:{HTTP_PORT}")
        log(f"⏰ Heartbeat timeout: {HEARTBEAT_TIMEOUT} секунд")
        log(f"✅ Готов принимать подключения...")
        
        # Запускаем фоновые задачи
        threading.Thread(target=cleanup_inactive_clients, daemon=True).start()
        threading.Thread(target=print_status, daemon=True).start()
        threading.Thread(target=start_http_server, daemon=True).start()
        
        # Принимаем подключения
        while True:
            try:
                client_sock, client_addr = server_socket.accept()
                # Обрабатываем каждого клиента в отдельном потоке
                threading.Thread(target=client_handler, args=(client_sock, client_addr), daemon=True).start()
            except KeyboardInterrupt:
                log("⚠️ Получен сигнал остановки")
                break
            except Exception as e:
                log(f"❌ Ошибка при принятии подключения: {e}")
    
    except Exception as e:
        log(f"❌ Критическая ошибка: {e}")
    
    finally:
        log("🔌 Завершение работы relay-сервера...")
        server_socket.close()


if __name__ == '__main__':
    main()
