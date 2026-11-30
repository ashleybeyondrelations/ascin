"""Exercise the standalone static client against the same scoped API as a direct client."""
from contextlib import contextmanager
from hashlib import sha256
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import tempfile
import threading
import time
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

from git_pin import PROJECT, hub


@contextmanager
def gateway(base):
    upstream = urlsplit(base)

    class Gateway(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def handle_request(self):
            if self.path == "/portal" and self.command == "GET":
                status, data, mime = 200, (PROJECT/"examples/portal.html").read_bytes(), "text/html"
            else:
                conn = HTTPConnection(upstream.hostname, upstream.port, timeout=5)
                try:
                    conn.request(self.command, self.path,
                                 body=self.rfile.read(int(self.headers.get("Content-Length", "0"))),
                                 headers={"Authorization": self.headers.get("Authorization", ""),
                                          "Content-Type": "application/json"})
                    response = conn.getresponse()
                    status, data, mime = response.status, response.read(), response.getheader("Content-Type")
                finally:
                    conn.close()
            self.send_response(status)
            if mime:
                self.send_header("Content-Type", mime)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        do_GET = do_PUT = handle_request

    server = ThreadingHTTPServer(("127.0.0.1", 0), Gateway)
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/portal"
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


def browser(page, token):
    driver = os.environ.get("CHROMEDRIVER") or shutil.which("chromedriver") or shutil.which("chromium.chromedriver")
    if not driver:
        raise RuntimeError("enroll a Chromium WebDriver for this browser acceptance test")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    service = subprocess.Popen([driver, f"--port={port}"], stdout=subprocess.DEVNULL)

    def api(path, body=None, method=None):
        data = None if body is None else json.dumps(body).encode()
        req = Request(f"http://127.0.0.1:{port}"+path, data=data, method=method,
                      headers={"Content-Type": "application/json"})
        with urlopen(req, timeout=40) as r:
            return json.load(r)["value"]

    session = None
    try:
        for _ in range(100):
            try:
                if api("/status")["ready"]:
                    break
            except OSError:
                if service.poll() is not None:
                    raise RuntimeError("browser driver exited")
            time.sleep(.1)
        options = {"args":["--headless", "--disable-gpu", "--disable-dev-shm-usage"]}
        if os.environ.get("CHROMIUM_BIN"):
            options["binary"] = os.environ["CHROMIUM_BIN"]
        session = "/session/"+api("/session", {"capabilities":{"alwaysMatch":{
            "browserName":"chrome", "goog:chromeOptions":options}}})["sessionId"]
        api(session+"/url", {"url":page})
        def js(script, *args):
            return api(session+"/execute/sync", {"script":script, "args":args})
        def until(script):
            for _ in range(60):
                if js(script):
                    return
                time.sleep(.1)
            raise AssertionError(js("return document.getElementById('status').textContent"))

        js("document.getElementById('token').value=arguments[0];document.querySelector('#login button').click()",token)
        until("return !document.querySelector('main').hidden")
        js("document.getElementById('objectId').value='browser';document.querySelector('[data-field=name]').value='UI';document.querySelector('#object button').click()")
        until("return document.getElementById('status').textContent.includes('revision 1')")
        js("document.getElementById('requestId').value='first';document.querySelector('#decision [value=approve]').click()")
        until("return document.getElementById('record').textContent.includes('approved')")
    finally:
        try:
            if session:
                api(session, method="DELETE")
        finally:
            if service.poll() is None:
                api("/shutdown")
                service.wait(timeout=10)


def run(root):
    repo = root/"repo"
    repo.mkdir()
    with hub(repo,root/"state") as admin:
        admin("/connectors/site/1", {"endpoint":"https://example.invalid","credential_ref":"test","expected_site":"test"})
        def enroll(name):
            token = secrets.token_hex(32)
            admin("/participants/"+name, {"token_sha256":sha256(token.encode()).hexdigest(),"receiver":"site","role":"monitor.v1"})
            def call(path, body=None):
                req = Request(admin.url+path, data=None if body is None else json.dumps(body).encode(),
                              method="GET" if body is None else "PUT",
                              headers={"Authorization":"Bearer "+token,"Content-Type":"application/json"})
                with urlopen(req,timeout=5) as r:
                    return None if r.status==204 else json.load(r)
            return token,call
        token,manager = enroll("manager")
        _,requester = enroll("requester")
        admin("/kinds/SiteNote/1", {"schema":{"type":"object","required":["name"],
              "properties":{"name":{"type":"string"}}},"writer_role":"monitor.v1"})
        tool = "monitor.interval.v1"
        admin("/grant-managers/manager", {"role":"monitor.v1","receiver":"site","tool":tool,"participant":"manager"})
        requester("/jobs/request", {"receiver":"site","job_type":"ascin.monitor.v1"})
        spec = {"recipient":"requester","tool":tool,"job":"request"}
        requester("/grant-requests/first",spec)
        with gateway(admin.url) as page:
            browser(page,token)
        assert manager("/objects/browser")["fields"]=={"name":"UI"}
        assert requester("/grant-requests/first")["decision"]=="approved"
        manager("/objects/direct", {"kind":"SiteNote","expected_revision":0,"fields":{"name":"API"}})
        requester("/grant-requests/second",spec)
        manager("/grant-requests/second/decision",{"approve":False})
        assert requester("/grant-requests/second")["decision"]=="declined"
        assert [x["id"] for x in manager("/objects?kind=SiteNote")]==["browser","direct"]
        print("Verified standalone browser registration and approval, followed by direct writes with the portal offline.")


if __name__=="__main__":
    scratch = PROJECT/".ascin/scratch"
    scratch.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="external-portal-", dir=scratch) as work:
        run(Path(work))
