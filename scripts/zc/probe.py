#!/usr/bin/env python3
"""Tiny stand-in "server" used only by `zc-check.sh --selftest` to prove that the assertions
parse real strace output. It accepts one loopback connection on PORT and writes a 2-part
response (head + body) in the way MODE says; a client thread reads it. Stdlib only.

usage: probe.py MODE PORT   MODE: vectored | flat | ktls | plain | zerocopy
"""
import os, socket, struct, sys, threading

mode, port = sys.argv[1], int(sys.argv[2])
SOL_TLS, TLS_TX, TLS_RX, TCP_ULP = 282, 1, 2, 31
head, body = b"HTTP/1.1 200 OK\r\ncontent-length: 20000\r\n\r\n", b"x" * 20000

srv = socket.socket()
srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(("127.0.0.1", port)); srv.listen(1)

def client():
    c = socket.create_connection(("127.0.0.1", port))
    want = len(head) + len(body)
    while want > 0:
        d = c.recv(65536)
        if not d: break
        want -= len(d)
    c.close()

t = threading.Thread(target=client); t.start()
conn, _ = srv.accept()
if mode == "vectored":
    conn.sendmsg([head, body])
elif mode == "flat":
    conn.sendall(head + body)
elif mode == "plain":
    os.writev(conn.fileno(), [head, body])
elif mode == "zerocopy":
    conn.setsockopt(socket.SOL_SOCKET, 60, 1)  # SO_ZEROCOPY
    conn.send(head + body, 0x4000000)          # MSG_ZEROCOPY
elif mode == "ktls":
    # Each step is tried even if the previous one failed (no `tls` module: ENOENT), so the trace
    # shows how strace prints it; the assertion decides on the return values.
    info = struct.pack("=HH8s16s4s8s", 0x0304, 51, b"\0" * 8, b"k" * 16, b"\0" * 4, b"\0" * 8)
    for level, opt, val in ((socket.IPPROTO_TCP, TCP_ULP, b"tls"), (SOL_TLS, TLS_TX, info), (SOL_TLS, TLS_RX, info)):
        try:
            conn.setsockopt(level, opt, val)
        except OSError as e:
            sys.stderr.write("setsockopt(%d,%d): %s\n" % (level, opt, e))
    conn.shutdown(socket.SHUT_WR)  # no payload: this MODE only proves the setsockopt lines
    t.join(timeout=2); os._exit(0)
else:
    sys.exit("unknown mode")
t.join(timeout=5); conn.close()
