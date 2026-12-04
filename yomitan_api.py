#!/usr/bin/env -S python3 -u

import datetime
import http.server
import json
import os
import queue
import signal
import struct
import sys
import threading
import time
import traceback
import urllib

ADDR = "127.0.0.1"
PORT = 19633
PROCESS_STARTUP_WAIT = 5
# "@" = system default, ">" = big endian, "<" = little endian (most common)
ENDIANNESS_MARKER = "@"

YOMITAN_API_NATIVE_MESSAGING_VERSION = 1
BLACKLISTED_PATHS = ["favicon.ico"]
REPLY_TIMEOUT_SECONDS = 30

script_path = os.path.realpath(os.path.dirname(__file__))
crowbarfile_path = script_path + "/.crowbar"
# Lookup events from Yomitan are appended here, one JSON object per line.
events_path = os.environ.get("YOMITAN_API_EVENTS_PATH", script_path + "/events.jsonl")

# Replies from Yomitan to forwarded HTTP requests. Events never go in here.
replies: queue.Queue = queue.Queue()

def error_log(message: str, error: str = "") -> None:
    try:
        utc_time = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d_%H-%M-%S")
        with open(script_path + "/error.log", "a", encoding = "utf8") as log_file:
            log_file.write(utc_time + ", " + str(message).replace("\r", r"\r").replace("\n", r"\n") + ", " + str(error).replace("\r", r"\r").replace("\n", r"\n") + "\n")
    except Exception:
        # This exception cannot be "last resort" printed due to stdout being used for nativemessaging
        pass

def ensure_single_instance() -> None:
    wait_time = 0
    try:
        with open(crowbarfile_path, "r") as crowbarfile:
            os.kill(int(crowbarfile.read()), signal.SIGTERM)
            wait_time = PROCESS_STARTUP_WAIT
    except Exception:
        error_log(traceback.format_exc())

    with open(crowbarfile_path, "w") as crowbarfile:
        crowbarfile.write(str(os.getpid()))

    time.sleep(wait_time)

def delete_crowbarfile() -> None:
    os.remove(crowbarfile_path)

def get_message() -> dict:
    raw_length = sys.stdin.buffer.read(4)
    if not raw_length:
        return None
    message_length = struct.unpack(ENDIANNESS_MARKER + "I", raw_length)[0]
    message = sys.stdin.buffer.read(message_length).decode("utf-8")
    return json.loads(message)

def send_message(message_content: dict) -> None:
    encoded_content = json.dumps(message_content).encode("utf-8")
    encoded_length = struct.pack(ENDIANNESS_MARKER + "I", len(encoded_content))
    sys.stdout.buffer.write(encoded_length)
    sys.stdout.buffer.write(encoded_content)
    sys.stdout.buffer.flush()

def write_event(event: dict) -> None:
    try:
        with open(events_path, "a", encoding = "utf8") as events_file:
            events_file.write(json.dumps(event, ensure_ascii = False) + "\n")
    except Exception:
        error_log("Failed to write event", traceback.format_exc())

def stdin_reader() -> None:
    """Single reader of stdin: routes unsolicited events to the event log and replies to do_POST."""
    try:
        while True:
            message = get_message()
            if message is None:
                # Browser closed the native messaging port
                replies.put(None)
                try:
                    delete_crowbarfile()
                except Exception:
                    pass
                os._exit(0)
            if not isinstance(message, dict):
                continue
            if "event" in message:
                write_event(message["event"])
            elif "action" in message:
                replies.put(message)
            # Anything else is dropped. An unpatched Yomitan answers the hello message
            # with an action-less 400 reply; queueing it would desync later requests.
    except Exception:
        error_log("stdin reader crashed", traceback.format_exc())
        os._exit(1)

def send_response(request_handler: http.server.BaseHTTPRequestHandler, status_code: int, content_type: str, data: str) -> None:
    request_handler.send_response(status_code)
    request_handler.send_header("Content-type", content_type)
    request_handler.send_header("Access-Control-Allow-Origin", "*")
    request_handler.send_header("Access-Control-Allow-Methods", "*")
    request_handler.send_header("Access-Control-Allow-Headers", "*")
    request_handler.send_header("Cache-Control", "no-store, no-cache, must-revalidate")
    request_handler.end_headers()
    request_handler.wfile.write(bytes(data, "utf-8"))

def handle_invalid_method(request_handler: http.server.BaseHTTPRequestHandler) -> None:
    request_handler.send_error(405, str(request_handler.command) + " method not allowed, only POST is accepted") # Method Not Allowed
    request_handler.send_header("Allow", "POST")
    request_handler.end_headers()

class RequestHandler(http.server.BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        parsed_url = urllib.parse.urlparse(self.path)
        path = parsed_url.path[1:]
        params = urllib.parse.parse_qs(parsed_url.query)
        content_length = int(self.headers["Content-Length"] or 0)
        body = self.rfile.read(content_length).decode("utf-8")

        if path in BLACKLISTED_PATHS:
            send_response(self, 400, "", "")
            return

        if path in ["serverVersion", ""]:
            send_response(self, 200, "application/json", json.dumps({"version": YOMITAN_API_NATIVE_MESSAGING_VERSION}))
            return

        send_message({"action": path, "params": params, "body": body})
        try:
            yomitan_response = replies.get(timeout = REPLY_TIMEOUT_SECONDS)
        except queue.Empty:
            send_response(self, 504, "application/json", json.dumps({"error": "Timed out waiting for Yomitan"}))
            return
        if yomitan_response is None:
            send_response(self, 503, "application/json", json.dumps({"error": "Yomitan disconnected"}))
            return

        send_response(self, yomitan_response["responseStatusCode"], "application/json", json.dumps(yomitan_response["data"], ensure_ascii = False))

    # override all standard HTTP request methods
    do_GET = handle_invalid_method
    do_HEAD = handle_invalid_method
    do_PUT = handle_invalid_method
    do_DELETE = handle_invalid_method
    do_CONNECT = handle_invalid_method
    do_OPTIONS = handle_invalid_method
    do_TRACE = handle_invalid_method
    do_PATCH = handle_invalid_method

try:
    ensure_single_instance()
    threading.Thread(target = stdin_reader, daemon = True).start()
    # Tell the extension this host understands {"event": ...} messages.
    # Older hosts never send this, so the extension won't push events to them.
    send_message({"hello": {"version": YOMITAN_API_NATIVE_MESSAGING_VERSION, "events": True}})
    httpd = http.server.HTTPServer((ADDR, PORT), RequestHandler)
    httpd.serve_forever()
    delete_crowbarfile()
except Exception:  # noqa: BLE001
    error_log(traceback.format_exc())
