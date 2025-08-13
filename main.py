import mimetypes
import pathlib
from http.server import HTTPServer, BaseHTTPRequestHandler
import urllib.parse
import socket
import json
from concurrent import futures as cf
from datetime import datetime
from multiprocessing import Process, set_start_method
import multiprocessing as mp
from multiprocessing.synchronize import Event as MpEvent
from pymongo import MongoClient
from pymongo.server_api import ServerApi
import os

SOCKET_SERVER_TCP_IP = "127.0.0.1"
SOCKET_SERVER_TCP_PORT = 5000  
HTTP_HOST = "" 
HTTP_PORT = 3000 

# --- DB ---
MONGO_URI = os.getenv("MONGO_URI", "mongodb://admin:adminpassword@localhost:27017/hw06?authSource=admin")

client = MongoClient(MONGO_URI, server_api=ServerApi("1"))
db = client.hw06


def run_socket_server(ip: str, port: int, stop_event: MpEvent):
    def handle(sock: socket.socket, address: tuple):
        print(f"[TCP] Connection established {address}")
        with sock:
            while True:
                received = sock.recv(1024)
                if not received:
                    break
                data = received.decode("utf-8", errors="replace")
                print(f"[TCP] Received raw string: {data!r}")
                try:
                    data_dict = json.loads(data)
                    data_dict["date"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")
                    db.message.insert_one(data_dict)
                    print(f"[TCP] Saved to MongoDB: {data_dict}")
                except json.JSONDecodeError as e:
                    print(f"[TCP] JSON error: {e}  (data={data!r})")
        print(f"[TCP] Socket connection closed {address}")

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((ip, port))
    srv.listen(10)
    print(f"[TCP] Start socket server on {srv.getsockname()}")
    try:
        with cf.ThreadPoolExecutor(max_workers=10) as pool:
            srv.settimeout(0.5)
            while not stop_event.is_set():
                try:
                    new_sock, address = srv.accept()
                except TimeoutError:
                    continue
                pool.submit(handle, new_sock, address)
    finally:
        srv.close()
        print("[TCP] Server stopped")


def send_to_socket_server(data: dict[str, str]):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        server = (SOCKET_SERVER_TCP_IP, SOCKET_SERVER_TCP_PORT)
        sock.connect(server)
        print(f"[TCP->] Connected {server}, sending: {data}")
        sock.sendall(json.dumps(data).encode("utf-8"))
    print("[TCP->] Done")


class HttpHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        data = self.rfile.read(length)
        data_parse = urllib.parse.unquote_plus(data.decode("utf-8", errors="replace"))
        try:
            data_dict = dict(
                el.split("=", 1) for el in data_parse.split("&") if "=" in el
            )
        except ValueError:
            data_dict = {"raw": data_parse}
        send_to_socket_server(data_dict)
        self.send_response(302)
        self.send_header("Location", "/")
        self.end_headers()

    def do_GET(self):
        pr_url = urllib.parse.urlparse(self.path)
        if pr_url.path == "/":
            self.send_html_file("index.html")
        elif pr_url.path == "/contact":
            self.send_html_file("contact.html")
        else:
            path = pathlib.Path(pr_url.path.lstrip("/"))
            if path.exists() and path.is_file():
                self.send_static(path)
            else:
                self.send_html_file("error.html", 404)

    def send_html_file(self, filename: str, status: int = 200):
        self.send_response(status)
        self.send_header("Content-type", "text/html; charset=utf-8")
        self.end_headers()
        with open(filename, "rb") as fd:
            self.wfile.write(fd.read())

    def send_static(self, path: pathlib.Path):
        self.send_response(200)
        mt, _ = mimetypes.guess_type(str(path))
        self.send_header("Content-type", mt or "application/octet-stream")
        self.end_headers()
        with open(path, "rb") as f:
            self.wfile.write(f.read())


def run_http(
    server_class=HTTPServer, handler_class=HttpHandler, stop_event: MpEvent = None
):
    http = server_class((HTTP_HOST, HTTP_PORT), handler_class)
    print(f"[HTTP] Start HTTP on {HTTP_HOST or '0.0.0.0'}:{HTTP_PORT}")
    try:
        if stop_event is None:
            http.serve_forever()
        else:
            while not stop_event.is_set():
                http.handle_request()
    finally:
        http.server_close()
        print("[HTTP] Server stopped")


if __name__ == "__main__":
    try:
        set_start_method("spawn", force=True)
    except RuntimeError:
        pass

    stop = mp.Event()

    p_tcp = Process(
        target=run_socket_server,
        args=(SOCKET_SERVER_TCP_IP, SOCKET_SERVER_TCP_PORT, stop),
        daemon=True,
    )
    p_http = Process(target=run_http, kwargs={"stop_event": stop}, daemon=True)

    p_tcp.start()
    p_http.start()
    print("[MAIN] Started TCP and HTTP in separate processes")

    try:
        p_tcp.join()
        p_http.join()
    except KeyboardInterrupt:
        print("\n[MAIN] Stopping...")
        stop.set()
        p_tcp.terminate()
        p_http.terminate()
        p_tcp.join(timeout=3)
        p_http.join(timeout=3)
        client.close()
        print("[MAIN] Done")
