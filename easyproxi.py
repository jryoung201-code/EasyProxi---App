# ── Registry ──────────────────────────────────────────────────────────────────

import urllib.request, json, time
_registry_lock = __import__('threading').Lock()
REGISTRY_BIN = "547ca84771627a3f05b4"

def _registry_get():
    url = f"https://api.npoint.io/{REGISTRY_BIN}"
    try:
        req = urllib.request.Request(url, headers={"User-Agent":"Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=8) as r:
            data = json.loads(r.read())
        return data.get("proxies", []), None
    except Exception as e:
        return None, str(e)

def _registry_put(proxies):
    url = f"https://api.npoint.io/{REGISTRY_BIN}"
    body = json.dumps({"proxies": proxies}).encode()
    req = urllib.request.Request(url, data=body, method="POST",
        headers={"Content-Type":"application/json","User-Agent":"Mozilla/5.0"})
    try:
        with urllib.request.urlopen(req, timeout=8): pass
        return True, None
    except Exception as e:
        return False, str(e)

def registry_add(entry):
    with _registry_lock:
        proxies, err = _registry_get()
        if proxies is None: return False, err
        now = int(time.time())
        proxies = [p for p in proxies if p.get("ws_url") != entry.get("ws_url") and now - p.get("ts",0) < 7200]
        entry["ts"] = now
        proxies.append(entry)
        return _registry_put(proxies)

def registry_remove(ws_url):
    with _registry_lock:
        proxies, err = _registry_get()
        if proxies is None: return
        proxies = [p for p in proxies if p.get("ws_url") != ws_url]
        _registry_put(proxies)

def registry_scan():
    proxies, err = _registry_get()
    if proxies is None: return [], err
    now = int(time.time())
    return [p for p in proxies if now - p.get("ts",0) < 7200], None

#!/usr/bin/env python3
"""
proxy_app.py — EasyProxi
  - Host: runs HTTP/HTTPS proxy + WebSocket tunnel server
  - Connect: connects to host via WebSocket tunnel, creates local proxy
  - Cloudflare tunnel exposes the WebSocket to the internet
Run: python3 proxy_app.py
Requires: pip3 install websockets --break-system-packages
"""

import tkinter as tk
from tkinter import scrolledtext
import socket, threading, select, ssl, sys, re, subprocess, shutil, struct
import urllib.request, json, time, base64, asyncio
from urllib.parse import urlparse
from datetime import datetime

try:
    import websockets
    import websockets.server
    import websockets.client
except ImportError:
    print("Missing: pip3 install websockets --break-system-packages")
    sys.exit(1)

try:
    from tkinterweb import HtmlFrame
    HAS_BROWSER = True
except ImportError:
    HAS_BROWSER = False

# ── Config ────────────────────────────────────────────────────────────────────
REGISTRY_BIN    = "547ca84771627a3f05b4"
TUNNEL_DOMAIN   = "tunnels.easyproxi.online"
PROXY_PORT      = 8081
WS_PORT         = 8082   # WebSocket tunnel server port

BG       = "#1e1e2e"
BG2      = "#2a2a3d"
BG3      = "#313145"
ACCENT   = "#4f8ef7"
GREEN    = "#4ec994"
RED      = "#f76f72"
YELLOW   = "#f7c948"
ORANGE   = "#f7934c"
TEXT     = "#e0e0f0"
TEXT_DIM = "#8888aa"
BORDER   = "#3a3a55"
MONO  = ("Consolas",10) if sys.platform=="win32" else ("Menlo",10) if sys.platform=="darwin" else ("DejaVu Sans Mono",10)
SANS  = ("Segoe UI",10) if sys.platform=="win32" else ("SF Pro Text",10) if sys.platform=="darwin" else ("DejaVu Sans",10)
SANS_B = (SANS[0],10,"bold")
SANS_L = (SANS[0],13,"bold")
SANS_S = (SANS[0],9)


# ── Auth ──────────────────────────────────────────────────────────────────────

def make_auth_header(password):
    if not password: return b""
    token = base64.b64encode(("user:" + password).encode())
    return b"Proxy-Authorization: Basic " + token + b"\r\n"

def check_auth(raw, password):
    if not password: return True
    for line in raw.split(b"\r\n"):
        if line.lower().startswith(b"proxy-authorization:"):
            val = line.split(b":", 1)[1].strip()
            if val.lower().startswith(b"basic "):
                try:
                    decoded = base64.b64decode(val[6:]).decode(errors="replace")
                    if ":" in decoded and decoded.split(":", 1)[1] == password:
                        return True
                except: pass
    return False


# ── Proxy core ────────────────────────────────────────────────────────────────

def tunnel(a, b):
    try:
        while True:
            r,_,_ = select.select([a,b],[],[],5)
            if not r: break
            for s in r:
                data = s.recv(4096)
                if not data: return
                (b if s is a else a).sendall(data)
    except: pass
    finally:
        for s in (a,b):
            try: s.close()
            except: pass

def handle_client(conn, addr, log_fn, verbose, password=""):
    try:
        raw = b""
        while b"\r\n\r\n" not in raw:
            chunk = conn.recv(4096)
            if not chunk: return
            raw += chunk

        if not check_auth(raw, password):
            conn.sendall(
                b"HTTP/1.1 407 Proxy Authentication Required\r\n"
                b"Proxy-Authenticate: Basic realm=\"Proxy\"\r\n"
                b"Content-Length: 0\r\n\r\n"
            )
            if verbose: log_fn(f"AUTH FAIL  {addr[0]}", "red")
            conn.close(); return

        first = raw.split(b"\r\n")[0].decode(errors="replace")
        parts = first.split()
        if len(parts) < 3: return
        method, target = parts[0], parts[1]
        # Strip any proxy-authorization headers so host doesn't get confused
        raw = b"\r\n".join([l for l in raw.split(b"\r\n")
                              if not l.lower().startswith(b"proxy-authorization")])

        if method == "CONNECT":
            host, port = target.rsplit(":",1); port=int(port)
            if verbose: log_fn(f"TUNNEL  {host}:{port}  <- {addr[0]}", "green")
            remote = socket.create_connection((host,port), timeout=10)
            conn.sendall(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            t1=threading.Thread(target=tunnel,args=(conn,remote),daemon=True)
            t2=threading.Thread(target=tunnel,args=(remote,conn),daemon=True)
            t1.start(); t2.start(); t1.join(); t2.join()
        else:
            parsed=urlparse(target); host=parsed.hostname; port=parsed.port or 80
            path=(parsed.path or "/")+(("?"+parsed.query) if parsed.query else "")
            if verbose: log_fn(f"HTTP    {method} {host}{path}", "accent")
            p2=raw.split(b"\r\n\r\n",1); hdrs=p2[0]; body=p2[1] if len(p2)>1 else b""
            lines=hdrs.split(b"\r\n"); lines[0]=(method+" "+path+" HTTP/1.1").encode()
            clean=[l for l in lines[1:] if not l.lower().startswith(b"proxy-")]
            remote=socket.create_connection((host,port),timeout=10)
            remote.sendall(b"\r\n".join([lines[0]]+clean)+b"\r\n\r\n"+body)
            while True:
                data=remote.recv(4096)
                if not data: break
                conn.sendall(data)
            remote.close(); conn.close()
    except Exception as e:
        if verbose: log_fn(f"ERR  {addr[0]}: {e}", "red")
        try: conn.close()
        except: pass


# ── WebSocket tunnel server (runs on host) ────────────────────────────────────
# Each WebSocket connection = one proxied TCP connection
# Protocol: client sends raw proxy request bytes over WS, host forwards to internet

class WSTunnelServer:
    """Runs on the host. Accepts WebSocket connections and proxies them."""
    def __init__(self):
        self._loop = None
        self._server = None
        self._running = False
        self._log_fn = None
        self._password = ""

    def start(self, port, password, log_fn):
        self._password = password
        self._log_fn = log_fn
        self._running = True
        threading.Thread(target=self._run_loop, args=(port,), daemon=True).start()

    def stop(self):
        self._running = False
        if self._loop:
            self._loop.call_soon_threadsafe(self._loop.stop)

    def _run_loop(self, port):
        self._loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self._loop)
        try:
            self._loop.run_until_complete(self._serve(port))
        except: pass

    async def _serve(self, port):
        async with websockets.server.serve(self._handle_ws, "0.0.0.0", port):
            while self._running:
                await asyncio.sleep(0.5)

    async def _handle_ws(self, ws):
        """Each WS connection = one proxied TCP stream."""
        try:
            # First message = connect target "host:port" or "DIRECT"
            msg = await asyncio.wait_for(ws.recv(), timeout=10)
            if isinstance(msg, str):
                parts = msg.split(":")
                host = parts[0]; port = int(parts[1])
            else:
                return

            # Check password if set (sent as second message)
            if self._password:
                pw_msg = await asyncio.wait_for(ws.recv(), timeout=5)
                if pw_msg != self._password:
                    await ws.send("AUTH_FAIL")
                    return
            await ws.send("OK")

            if self._log_fn:
                self._log_fn(f"WS TUNNEL  {host}:{port}", "green")

            # Connect to target
            remote = socket.create_connection((host, port), timeout=10)
            remote.setblocking(False)

            loop = asyncio.get_event_loop()

            async def ws_to_remote():
                try:
                    async for data in ws:
                        if isinstance(data, bytes):
                            await loop.run_in_executor(None, remote.sendall, data)
                except: pass

            async def remote_to_ws():
                try:
                    while True:
                        data = await loop.run_in_executor(None, self._recv, remote)
                        if not data: break
                        await ws.send(data)
                except: pass

            await asyncio.gather(ws_to_remote(), remote_to_ws())
            remote.close()
        except Exception as e:
            pass

    def _recv(self, sock):
        try:
            return sock.recv(4096)
        except: return b""


# ── WebSocket tunnel client (runs on connecting machine) ──────────────────────

class WSTunnelClient:
    """
    Runs on the client. Listens on a local port, for each connection:
    - Reads the CONNECT/HTTP request
    - Opens a WebSocket to the host tunnel server
    - Tells host which host:port to connect to
    - Pipes data back and forth
    """
    def __init__(self):
        self._running = False
        self._srv_sock = None
        self._log_fn = None
        self._ws_url = ""
        self._password = ""
        self._local_port = 0

    def start(self, ws_url, local_port, password, log_fn):
        self._ws_url = ws_url
        self._local_port = local_port
        self._password = password
        self._log_fn = log_fn
        self._running = True
        threading.Thread(target=self._listen, daemon=True).start()

    def stop(self):
        self._running = False
        if self._srv_sock:
            try: self._srv_sock.close()
            except: pass

    def _listen(self):
        self._srv_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv_sock.bind(("127.0.0.1", self._local_port))
        self._srv_sock.listen(50)
        self._srv_sock.settimeout(1)
        if self._log_fn:
            self._log_fn(f"✓ Local proxy on 127.0.0.1:{self._local_port}", "green")
            self._log_fn(f"  Set your browser proxy to: 127.0.0.1:{self._local_port}", "dim")
            self._log_fn(f"  No password needed locally — auth handled by tunnel.", "dim")
        while self._running:
            try:
                conn, addr = self._srv_sock.accept()
                # No password on local proxy — password only used for WS handshake
                threading.Thread(target=self._handle, args=(conn,), daemon=True).start()
            except socket.timeout: continue
            except: break

    def _handle(self, conn):
        loop = asyncio.new_event_loop()
        try:
            loop.run_until_complete(self._proxy_via_ws(conn))
        except: pass
        finally:
            loop.close()
            try: conn.close()
            except: pass

    async def _proxy_via_ws(self, conn):
        # Read initial request
        raw = b""
        conn.settimeout(5)
        try:
            while b"\r\n\r\n" not in raw:
                chunk = conn.recv(4096)
                if not chunk: return
                raw += chunk
        except: return

        first = raw.split(b"\r\n")[0].decode(errors="replace")
        parts = first.split()
        if len(parts) < 3: return
        method, target = parts[0], parts[1]
        # Strip any proxy-authorization headers so host doesn't get confused
        raw = b"\r\n".join([l for l in raw.split(b"\r\n")
                              if not l.lower().startswith(b"proxy-authorization")])

        # Parse target
        if method == "CONNECT":
            host, port = target.rsplit(":", 1); port = int(port)
        else:
            parsed = urlparse(target)
            host = parsed.hostname; port = parsed.port or 80

        # Connect to WS tunnel server
        try:
            async with websockets.client.connect(self._ws_url, open_timeout=10) as ws:
                # Send target
                await ws.send(f"{host}:{port}")
                # Send password if needed
                if self._password:
                    await ws.send(self._password)
                # Wait for OK
                resp = await asyncio.wait_for(ws.recv(), timeout=10)
                if resp == "AUTH_FAIL":
                    conn.sendall(b"HTTP/1.1 407 Proxy Authentication Required\r\n\r\n")
                    return
                if resp != "OK":
                    return

                if method == "CONNECT":
                    conn.sendall(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                else:
                    # For plain HTTP, send the original request to remote via WS
                    await ws.send(raw)

                loop = asyncio.get_event_loop()

                async def local_to_ws():
                    try:
                        while True:
                            data = await loop.run_in_executor(None, self._recv_sock, conn)
                            if not data: break
                            await ws.send(data)
                    except: pass

                async def ws_to_local():
                    try:
                        async for data in ws:
                            if isinstance(data, bytes):
                                conn.sendall(data)
                    except: pass

                await asyncio.gather(local_to_ws(), ws_to_local())
        except Exception as e:
            if self._log_fn:
                self._log_fn(f"WS error: {e}", "red")

    def _recv_sock(self, sock):
        try:
            return sock.recv(4096)
        except: return b""


# ── PAC file server ───────────────────────────────────────────────────────────

class PACServer:
    """
    Serves a PAC file over HTTP so any device (iPhone, Android, etc)
    can auto-configure to use the proxy just by entering one URL.
    PAC URL: http://YOUR_IP:8888/proxy.pac
    """
    def __init__(self):
        self._sock = None
        self._running = False
        self._proxy_host = ""
        self._proxy_port = 8081

    def start(self, proxy_host, proxy_port, pac_port=8888):
        self._proxy_host = proxy_host
        self._proxy_port = proxy_port
        self._pac_port = pac_port
        self._running = True
        threading.Thread(target=self._serve, daemon=True).start()

    def stop(self):
        self._running = False
        if self._sock:
            try: self._sock.close()
            except: pass

    def _pac_content(self):
        return f"""function FindProxyForURL(url, host) {{
    // Direct for localhost
    if (isPlainHostName(host) || host === "localhost" || host === "127.0.0.1") {{
        return "DIRECT";
    }}
    // Use proxy for everything else
    return "PROXY {self._proxy_host}:{self._proxy_port}";
}}""".encode()

    def _serve(self):
        try:
            self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self._sock.bind(("0.0.0.0", self._pac_port))
            self._sock.listen(10)
            self._sock.settimeout(1)
            while self._running:
                try:
                    conn, addr = self._sock.accept()
                    threading.Thread(target=self._handle, args=(conn,), daemon=True).start()
                except socket.timeout: continue
        except Exception as e:
            pass

    def _handle(self, conn):
        try:
            conn.recv(4096)
            body = self._pac_content()
            header = "HTTP/1.1 200 OK\r\nContent-Type: application/x-ns-proxy-autoconfig\r\nContent-Length: " + str(len(body)) + "\r\nConnection: close\r\n\r\n"
            conn.sendall(header.encode() + body)
        except: pass
        finally:
            try: conn.close()
            except: pass


class App(tk.Tk):
    def __init__(self):
        super().__init__()
        self.title("EasyProxi")
        self.configure(bg=BG)
        self.geometry("680x760")
        self.minsize(560, 640)
        self._srv_sock       = None
        self._srv_running    = False
        self._proxy_password = ""
        self._ws_server      = WSTunnelServer()
        self._ws_client      = WSTunnelClient()
        self._pac_server     = PACServer()
        self._client_running = False
        self._published_url  = None
        self._build()

    def _lbl(self, p, t, dim=False, small=False):
        return tk.Label(p, text=t, font=SANS_S if small else SANS,
                        bg=BG, fg=TEXT_DIM if dim else TEXT)
    def _divider(self, p):
        tk.Frame(p, bg=BORDER, height=1).pack(fill="x", pady=(12,12))
    def _big_btn(self, p, t, color, cmd, fg="white"):
        b = tk.Button(p, text=t, font=SANS_B, bg=color, fg=fg,
                      activebackground=color, activeforeground=fg,
                      relief="flat", pady=10, cursor="hand2", command=cmd)
        b.pack(fill="x", pady=(4,0)); return b
    def _log(self, box, msg, color=""):
        ts = datetime.now().strftime("%H:%M:%S")
        box.config(state="normal")
        box.insert("end", f"[{ts}] ", "dim")
        box.insert("end", msg+"\n", color)
        box.see("end"); box.config(state="disabled")
    def _log_box(self, p, h=6):
        box = scrolledtext.ScrolledText(p, font=MONO, bg=BG2, fg=TEXT, relief="flat",
            bd=0, wrap="word", height=h, state="disabled",
            highlightthickness=1, highlightbackground=BORDER)
        box.pack(fill="both", expand=True, pady=(8,0))
        for tag,col in [("green",GREEN),("red",RED),("accent",ACCENT),
                        ("yellow",YELLOW),("orange",ORANGE),("dim",TEXT_DIM)]:
            box.tag_config(tag, foreground=col)
        return box
    def _text_input(self, p, v=""):
        e = tk.Entry(p, font=MONO, bg=BG3, fg=TEXT, insertbackground=TEXT, relief="flat",
                     highlightthickness=1, highlightbackground=BORDER, highlightcolor=ACCENT)
        e.insert(0, v); e.pack(fill="x", ipady=8, pady=(3,8)); return e
    def _pass_input(self, p):
        e = tk.Entry(p, font=MONO, bg=BG3, fg=TEXT, insertbackground=TEXT, relief="flat",
                     highlightthickness=1, highlightbackground=BORDER, highlightcolor=ACCENT, show="●")
        e.pack(fill="x", ipady=8, pady=(3,8)); return e
    def _port_input(self, p, v="8081"):
        fr = tk.Frame(p, bg=BG); fr.pack(fill="x", pady=(3,8))
        var = tk.StringVar(value=v)
        vcmd = (self.register(lambda P: P=="" or (P.isdigit() and len(P)<=5)), "%P")
        e = tk.Entry(fr, textvariable=var, font=MONO, bg=BG3, fg=TEXT, insertbackground=TEXT,
                     relief="flat", width=10, highlightthickness=1, highlightbackground=BORDER,
                     highlightcolor=ACCENT, validate="key", validatecommand=vcmd, justify="left")
        e.pack(side="left", ipady=8)
        tk.Label(fr, text="  (1–65535)", font=SANS, bg=BG, fg=TEXT_DIM).pack(side="left")
        return var

    def _build(self):
        tk.Label(self, text="EasyProxi", font=SANS_L, bg=BG, fg=TEXT).pack(
            anchor="w", padx=24, pady=(18,0))
        tk.Label(self, text="  HTTP/HTTPS proxy with built-in tunnel",
            font=SANS_S, bg=BG, fg=TEXT_DIM).pack(anchor="w", padx=24)

        tabs = tk.Frame(self, bg=BG, padx=24); tabs.pack(fill="x", pady=(12,0))
        self._t_host = tk.Button(tabs, text=" Host a proxy ", font=SANS, bg=BG2, fg=TEXT,
            relief="flat", padx=10, pady=7, cursor="hand2", command=lambda: self._switch("host"))
        self._t_host.pack(side="left", padx=(0,4))
        self._t_conn = tk.Button(tabs, text=" Connect to proxy ", font=SANS, bg=BG, fg=TEXT_DIM,
            relief="flat", padx=10, pady=7, cursor="hand2", command=lambda: self._switch("connect"))
        self._t_conn.pack(side="left", padx=(0,4))
        self._t_browser = tk.Button(tabs, text=" 🌐 Browser ", font=SANS, bg=BG, fg=TEXT_DIM,
            relief="flat", padx=10, pady=7, cursor="hand2", command=lambda: self._switch("browser"))
        self._t_browser.pack(side="left")

        tk.Frame(self, bg=BORDER, height=1).pack(fill="x", padx=24, pady=(10,0))
        pages = tk.Frame(self, bg=BG); pages.pack(fill="both", expand=True, padx=24, pady=14)
        self._ph = self._host_page(pages)
        self._pc = self._conn_page(pages)
        self._pb = self._browser_page(pages)
        self._switch("host")

    def _switch(self, tab):
        self._ph.pack_forget(); self._pc.pack_forget(); self._pb.pack_forget()
        self._t_host.config(bg=BG2 if tab=="host" else BG, fg=TEXT if tab=="host" else TEXT_DIM)
        self._t_conn.config(bg=BG2 if tab=="connect" else BG, fg=TEXT if tab=="connect" else TEXT_DIM)
        self._t_browser.config(bg=BG2 if tab=="browser" else BG, fg=TEXT if tab=="browser" else TEXT_DIM)
        {"host":self._ph,"connect":self._pc,"browser":self._pb}[tab].pack(fill="both", expand=True)

    # ── Host page ─────────────────────────────────────────────────────────────
    def _host_page(self, parent):
        f = tk.Frame(parent, bg=BG)

        self._lbl(f, "Proxy port", dim=True).pack(anchor="w")
        self._host_port_var = self._port_input(f, str(PROXY_PORT))

        self._lbl(f, "Tunnel port (WebSocket)", dim=True).pack(anchor="w")
        self._ws_port_var = self._port_input(f, str(WS_PORT))

        self._lbl(f, "Password  (optional)", dim=True).pack(anchor="w")
        self._host_pass_e = self._pass_input(f)

        tog = tk.Frame(f, bg=BG); tog.pack(fill="x", pady=(4,8))
        self._lbl(tog, "Show request log", dim=True).pack(side="left")
        self._verbose = tk.BooleanVar(value=True)
        tk.Checkbutton(tog, variable=self._verbose, bg=BG, fg=TEXT,
            activebackground=BG, selectcolor=BG3, highlightthickness=0).pack(side="left", padx=6)

        self._srv_btn = self._big_btn(f, "▶  Start proxy server", ACCENT, self._toggle_server)

        self._divider(f)

        # Tunnel section
        tk.Label(f, text="⚡ Cloudflare Tunnel", font=SANS_B, bg=BG, fg=ORANGE).pack(anchor="w")
        tk.Label(f, text="  Run tunnel_manager.py then click Publish below",
            font=SANS_S, bg=BG, fg=TEXT_DIM).pack(anchor="w", pady=(2,8))

        info = tk.Frame(f, bg=BG2, pady=8, padx=12); info.pack(fill="x", pady=(0,8))
        tk.Label(info, text="Public WS URL:", font=SANS, bg=BG2, fg=TEXT_DIM).pack(side="left")
        tk.Label(info, text=f"  wss://{TUNNEL_DOMAIN}/ws",
            font=MONO, bg=BG2, fg=GREEN).pack(side="left")

        self._pub_btn = self._big_btn(f, "📋  Publish to Registry", ORANGE, self._publish)

        # PAC file section
        tk.Frame(f, bg=BORDER, height=1).pack(fill="x", pady=(12,6))
        pac_hdr = tk.Frame(f, bg=BG); pac_hdr.pack(fill="x")
        tk.Label(pac_hdr, text="📱 PAC file", font=SANS_B, bg=BG, fg=ACCENT).pack(side="left")
        tk.Label(pac_hdr, text="  for iPhone/Android — no app needed",
            font=SANS_S, bg=BG, fg=TEXT_DIM).pack(side="left")
        self._pac_frame = tk.Frame(f, bg=BG2, pady=8, padx=12)
        self._pac_frame.pack(fill="x", pady=(6,0))
        tk.Label(self._pac_frame, text="Start proxy server to see PAC URL",
            font=SANS_S, bg=BG2, fg=TEXT_DIM).pack(anchor="w")

        self._host_log = self._log_box(f, h=4)
        return f

    def _toggle_server(self):
        self._stop_server() if self._srv_running else self._start_server()

    def _start_server(self):
        ps = self._host_port_var.get().strip()
        ws = self._ws_port_var.get().strip()
        if not ps: self._log(self._host_log, "✗ Enter proxy port.", "red"); return
        if not ws: self._log(self._host_log, "✗ Enter tunnel port.", "red"); return
        proxy_port = int(ps); ws_port = int(ws)
        self._proxy_password = self._host_pass_e.get().strip()

        # Start proxy server
        self._srv_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            self._srv_sock.bind(("0.0.0.0", proxy_port))
        except OSError as e:
            self._log(self._host_log, f"✗ Cannot bind port {proxy_port} — {e}", "red"); return
        self._srv_sock.listen(100); self._srv_running = True

        # Start WebSocket tunnel server
        self._ws_server.start(ws_port, self._proxy_password,
            lambda m, c="accent": self.after(0, self._log, self._host_log, m, c))

        self._srv_btn.config(text="■  Stop server", bg=RED, activebackground=RED)
        # Start PAC server
        pac_port = 8888
        self._pac_server.start("68.193.28.79", proxy_port, pac_port)

        self._srv_btn.config(text="■  Stop server", bg=RED, activebackground=RED)
        self._log(self._host_log, f"✓ Proxy running on 0.0.0.0:{proxy_port}", "green")
        self._log(self._host_log, f"✓ WS tunnel server on 0.0.0.0:{ws_port}", "green")
        self._log(self._host_log, f"✓ PAC server on port {pac_port}", "green")
        if self._proxy_password:
            self._log(self._host_log, "  Password protection: ON 🔒", "green")
        self._log(self._host_log, "  Now run tunnel_manager.py and click Publish.", "dim")

        # Update PAC UI
        for w in self._pac_frame.winfo_children(): w.destroy()
        local_ip = socket.gethostbyname(socket.gethostname())
        pac_url = f"http://{local_ip}:{pac_port}/proxy.pac"
        tk.Label(self._pac_frame, text="PAC URL (same network):",
            font=SANS_S, bg=BG2, fg=TEXT_DIM).pack(anchor="w")
        url_row = tk.Frame(self._pac_frame, bg=BG2); url_row.pack(fill="x", pady=(2,0))
        tk.Label(url_row, text=pac_url, font=MONO, bg=BG2, fg=GREEN).pack(side="left")
        tk.Button(url_row, text="Copy", font=SANS_S, bg=BG3, fg=TEXT_DIM, relief="flat",
            padx=8, pady=2, cursor="hand2",
            command=lambda u=pac_url: (self.clipboard_clear(), self.clipboard_append(u))).pack(side="left", padx=6)
        tk.Label(self._pac_frame,
            text="On iPhone: Settings → WiFi → your network → Configure Proxy → Automatic → paste URL",
            font=SANS_S, bg=BG2, fg=TEXT_DIM, wraplength=480, justify="left").pack(anchor="w", pady=(4,0))

        threading.Thread(target=self._accept_loop, daemon=True).start()

    def _accept_loop(self):
        pw = self._proxy_password
        while self._srv_running:
            try:
                self._srv_sock.settimeout(1)
                conn, addr = self._srv_sock.accept()
                threading.Thread(target=handle_client,
                    args=(conn, addr,
                          lambda m,c="accent": self.after(0,self._log,self._host_log,m,c),
                          self._verbose.get(), pw),
                    daemon=True).start()
            except socket.timeout: continue
            except: break

    def _stop_server(self):
        self._ws_server.stop()
        self._pac_server.stop()
        self._srv_running = False
        try: self._srv_sock.close()
        except: pass
        if self._published_url:
            threading.Thread(target=registry_remove, args=(self._published_url,), daemon=True).start()
        self._srv_btn.config(text="▶  Start proxy server", bg=ACCENT, activebackground=ACCENT)
        for w in self._pac_frame.winfo_children(): w.destroy()
        tk.Label(self._pac_frame, text="Start proxy server to see PAC URL",
            font=SANS_S, bg=BG2, fg=TEXT_DIM).pack(anchor="w")
        self._log(self._host_log, "■ Server stopped.", "yellow")

    def _publish(self):
        if not self._srv_running:
            self._log(self._host_log, "✗ Start the proxy server first.", "yellow"); return
        ws_port = self._ws_port_var.get().strip() or str(WS_PORT)
        ws_url = f"wss://{TUNNEL_DOMAIN}/ws"
        self._published_url = ws_url
        entry = {"ws_url": ws_url, "label": TUNNEL_DOMAIN}
        self._log(self._host_log, f"· Publishing to registry...", "dim")
        def do():
            ok, err = registry_add(entry)
            if ok:
                self.after(0, self._log, self._host_log,
                    f"✓ Published! Others can now find and connect to your proxy.", "green")
            else:
                self.after(0, self._log, self._host_log, f"✗ Registry error: {err}", "red")
        threading.Thread(target=do, daemon=True).start()

    # ── Connect page ──────────────────────────────────────────────────────────
    def _conn_page(self, parent):
        f = tk.Frame(parent, bg=BG)

        # Scan section
        hdr = tk.Frame(f, bg=BG); hdr.pack(fill="x", pady=(0,6))
        tk.Label(hdr, text="Find app proxies", font=SANS_B, bg=BG, fg=TEXT).pack(side="left")
        tk.Label(hdr, text="  (scans shared registry)", font=SANS_S, bg=BG, fg=TEXT_DIM).pack(side="left")

        scan_row = tk.Frame(f, bg=BG); scan_row.pack(fill="x", pady=(0,4))
        self._scan_btn = tk.Button(scan_row, text="⟳  Scan", font=SANS_B, bg=BG2, fg=TEXT,
            relief="flat", padx=14, pady=8, cursor="hand2", command=self._start_scan)
        self._scan_btn.pack(side="left")
        self._browser_btn = tk.Button(scan_row, text="🌐  Please connect to a proxy",
            font=SANS_B, bg=BG2, fg=TEXT_DIM, activebackground=BG2, activeforeground=TEXT_DIM,
            relief="flat", padx=14, pady=8, cursor="hand2",
            command=self._open_browser, state="disabled")
        self._browser_btn.pack(side="left", padx=(8,0))
        self._scan_status = tk.Label(scan_row, text="", font=SANS_S, bg=BG, fg=TEXT_DIM)
        self._scan_status.pack(side="left", padx=10)

        self._results_frame = tk.Frame(f, bg=BG); self._results_frame.pack(fill="x", pady=(0,4))
        self._divider(f)

        # Manual / tunnel connect
        tk.Label(f, text="Connect via tunnel", font=SANS_B, bg=BG, fg=TEXT).pack(anchor="w", pady=(0,6))
        self._lbl(f, "WebSocket tunnel URL  (wss://...)", dim=True).pack(anchor="w")
        self._conn_ws_e = self._text_input(f, f"wss://{TUNNEL_DOMAIN}/ws")
        self._lbl(f, "Local proxy port  (your machine)", dim=True).pack(anchor="w")
        self._conn_local_port = self._port_input(f, "8081")
        self._lbl(f, "Password  (if required)", dim=True).pack(anchor="w")
        self._conn_pass_e = self._pass_input(f)

        self._conn_btn = self._big_btn(f, "⇌  Connect tunnel", GREEN, self._toggle_client)
        self._conn_log = self._log_box(f, h=5)

        info = tk.Frame(f, bg=BG2, pady=6, padx=10); info.pack(fill="x", pady=(8,0))
        tk.Label(info, text="Once connected, set your browser/system proxy to:",
            font=SANS_S, bg=BG2, fg=TEXT_DIM).pack(anchor="w")
        self._proxy_info_lbl = tk.Label(info, text="127.0.0.1:8081",
            font=MONO, bg=BG2, fg=GREEN)
        self._proxy_info_lbl.pack(anchor="w")
        tk.Button(info, text="Copy", font=SANS_S, bg=BG3, fg=TEXT_DIM, relief="flat",
            padx=8, pady=2, cursor="hand2",
            command=lambda: (self.clipboard_clear(),
                           self.clipboard_append(self._proxy_info_lbl.cget("text")))).pack(anchor="w", pady=(4,0))


        return f

    def _start_scan(self):
        self._scan_status.config(text="Scanning...", fg=YELLOW)
        self._scan_btn.config(state="disabled")
        for w in self._results_frame.winfo_children(): w.destroy()
        def do():
            proxies, err = registry_scan()
            self.after(0, self._show_results, proxies, err)
        threading.Thread(target=do, daemon=True).start()

    def _show_results(self, proxies, err):
        self._scan_btn.config(state="normal")
        for w in self._results_frame.winfo_children(): w.destroy()
        if err:
            self._scan_status.config(text=f"Error: {err}", fg=RED); return
        if not proxies:
            self._scan_status.config(text="No proxies found", fg=TEXT_DIM); return
        n = len(proxies)
        self._scan_status.config(text=f"{n} proxy found" if n==1 else f"{n} proxies found", fg=GREEN)
        for p in proxies:
            ws_url = p.get("ws_url",""); label = p.get("label", ws_url)
            ts = p.get("ts",0); age = int((time.time()-ts)//60)
            age_str = f"{age}m ago" if age<60 else f"{age//60}h ago"
            row = tk.Frame(self._results_frame, bg=BG3, pady=7, padx=10)
            row.pack(fill="x", pady=2)
            tk.Label(row, text="●", font=SANS, bg=BG3, fg=GREEN).pack(side="left")
            tk.Label(row, text=f"  {label}", font=MONO, bg=BG3, fg=TEXT).pack(side="left")
            tk.Label(row, text=f"  {age_str}", font=SANS_S, bg=BG3, fg=TEXT_DIM).pack(side="left", padx=4)
            def use(u=ws_url):
                self._conn_ws_e.delete(0,"end"); self._conn_ws_e.insert(0,u)
                self._log(self._conn_log, f"· Selected {u}", "accent")
            tk.Button(row, text="Use this", font=SANS_S, bg=ACCENT, fg="white",
                activebackground=ACCENT, relief="flat", padx=10, pady=3, cursor="hand2",
                command=use).pack(side="right")

    def _toggle_client(self):
        if self._client_running:
            self._stop_client()
        else:
            self._start_client()

    def _start_client(self):
        ws_url = self._conn_ws_e.get().strip()
        lp = self._conn_local_port.get().strip()
        pw = self._conn_pass_e.get().strip()
        if not ws_url: self._log(self._conn_log, "✗ Enter a WebSocket URL.", "red"); return
        if not lp:     self._log(self._conn_log, "✗ Enter a local port.", "red"); return
        local_port = int(lp)
        self._proxy_info_lbl.config(text=f"127.0.0.1:{local_port}")
        self._ws_client.start(ws_url, local_port, pw,
            lambda m,c="": self.after(0, self._log, self._conn_log, m, c))
        self._client_running = True
        self._conn_btn.config(text="■  Disconnect", bg=RED, activebackground=RED)
        self._log(self._conn_log, f"· Connecting to {ws_url}...", "dim")
        # verify connection after 2 seconds then enable browser button
        self.after(2000, self._verify_and_enable_browser, local_port)

    def _verify_and_enable_browser(self, local_port):
        def do():
            import subprocess
            result = subprocess.run(
                ["curl","-s","-o","/dev/null","-w","%{http_code}",
                 "--max-time","5","-x",f"http://127.0.0.1:{local_port}",
                 "http://example.com"],
                capture_output=True, text=True)
            code = result.stdout.strip()
            if code and code != "000" and result.returncode == 0:
                self.after(0, self._on_connected, local_port)
            else:
                self.after(0, self._log, self._conn_log, "⚠ Could not verify connection yet — try manually.", "yellow")
        threading.Thread(target=do, daemon=True).start()

    def _on_connected(self, local_port):
        self._log(self._conn_log, f"✓ Connection verified! Proxy working on 127.0.0.1:{local_port}", "green")
        self._browser_btn.config(
            text="🌐  Open Browser",
            bg=ACCENT, fg="white", activebackground=ACCENT,
            activeforeground="white", state="normal")
        self._proxy_status_lbl.config(
            text=f"✓ Proxy connected — 127.0.0.1:{local_port}", fg=GREEN)

    def _open_browser(self):
        self._switch("browser")
        self._browser_load("https://whatismyipaddress.com")

    def _stop_client(self):
        self._ws_client.stop()
        self._client_running = False
        self._conn_btn.config(text="⇌  Connect tunnel", bg=GREEN, activebackground=GREEN)
        self._browser_btn.config(
            text="🌐  Please connect to a proxy",
            bg=BG2, fg=TEXT_DIM, activebackground=BG2,
            activeforeground=TEXT_DIM, state="disabled")
        self._proxy_status_lbl.config(
            text="⚠ No proxy connected — go to Connect tab first", fg=YELLOW)
        self._log(self._conn_log, "■ Disconnected.", "yellow")

    def _browser_page(self, parent):
        f = tk.Frame(parent, bg=BG)

        # URL bar
        bar = tk.Frame(f, bg=BG2, pady=6, padx=8)
        bar.pack(fill="x")

        tk.Button(bar, text="←", font=SANS_B, bg=BG3, fg=TEXT, relief="flat",
            padx=8, pady=4, cursor="hand2",
            command=lambda: self._browser_go_back()).pack(side="left", padx=(0,4))
        tk.Button(bar, text="→", font=SANS_B, bg=BG3, fg=TEXT, relief="flat",
            padx=8, pady=4, cursor="hand2",
            command=lambda: self._browser_go_forward()).pack(side="left", padx=(0,4))
        tk.Button(bar, text="⟳", font=SANS_B, bg=BG3, fg=TEXT, relief="flat",
            padx=8, pady=4, cursor="hand2",
            command=lambda: self._browser_reload()).pack(side="left", padx=(0,8))

        self._url_var = tk.StringVar(value="https://example.com")
        url_entry = tk.Entry(bar, textvariable=self._url_var, font=MONO, bg=BG3, fg=TEXT,
            insertbackground=TEXT, relief="flat",
            highlightthickness=1, highlightbackground=BORDER, highlightcolor=ACCENT)
        url_entry.pack(side="left", fill="x", expand=True, ipady=5)
        url_entry.bind("<Return>", lambda e: self._browser_load(self._url_var.get()))

        tk.Button(bar, text="Go", font=SANS_B, bg=ACCENT, fg="white", relief="flat",
            padx=12, pady=4, cursor="hand2",
            command=lambda: self._browser_load(self._url_var.get())).pack(side="left", padx=(8,0))

        # Proxy status bar
        self._proxy_bar = tk.Frame(f, bg=BG3, pady=4, padx=8)
        self._proxy_bar.pack(fill="x")
        self._proxy_status_lbl = tk.Label(self._proxy_bar,
            text="⚠ No proxy connected — go to Connect tab first",
            font=SANS_S, bg=BG3, fg=YELLOW)
        self._proxy_status_lbl.pack(side="left")

        # Browser frame
        if HAS_BROWSER:
            self._html_frame = HtmlFrame(f, horizontal_scrollbar="auto")
            self._html_frame.pack(fill="both", expand=True, pady=(4,0))
            self._html_frame.load_url("https://example.com")
            self._html_frame.on_url_change(self._on_url_change)
        else:
            tk.Label(f, text="tkinterweb not installed\nRun: pip3 install tkinterweb --break-system-packages",
                font=SANS, bg=BG, fg=RED).pack(expand=True)

        return f

    def _browser_load(self, url):
        if not url.startswith("http"):
            url = "https://" + url
        self._url_var.set(url)
        if HAS_BROWSER:
            self._html_frame.load_url(url)

    def _browser_go_back(self):
        if HAS_BROWSER:
            try: self._html_frame.go_back()
            except: pass

    def _browser_go_forward(self):
        if HAS_BROWSER:
            try: self._html_frame.go_forward()
            except: pass

    def _browser_reload(self):
        if HAS_BROWSER:
            try: self._html_frame.load_url(self._url_var.get())
            except: pass

    def _on_url_change(self, url):
        self._url_var.set(url)

    def on_close(self):
        self._stop_server() if self._srv_running else None
        self._stop_client() if self._client_running else None
        self.destroy()


if __name__ == "__main__":
    app = App()
    app.protocol("WM_DELETE_WINDOW", app.on_close)
    app.mainloop()
