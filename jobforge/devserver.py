"""An in-memory Redis emulator for machines without Redis (fakeredis over TCP).

Development and tests only: nothing is saved, and it is far slower than Redis. It runs each
Lua script under one lock, so scripts are atomic here too.
"""

import contextlib


def serve(port: int) -> int:
    try:
        from fakeredis import TcpFakeServer
    except ImportError:
        raise SystemExit("the emulator needs: pip install jobforge[emulator]") from None

    server = TcpFakeServer(("127.0.0.1", port), server_version=(7, 0))
    server.daemon_threads = True
    print(f"emulated Redis on redis://127.0.0.1:{port}/0 (in memory, not for production)")
    with contextlib.suppress(KeyboardInterrupt):
        server.serve_forever()
    return 0
