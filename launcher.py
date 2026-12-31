"""Launch a single local Prep2Predict server and open its own ready socket."""
import argparse
import os
from pathlib import Path
import sys
import threading
import time
import webbrowser

import uvicorn


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--no-browser", action="store_true")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error("Choose a port from 1 to 65535.")
    os.chdir(Path(__file__).resolve().parent)
    url = f"http://127.0.0.1:{args.port}/"
    server = uvicorn.Server(uvicorn.Config(
        "backend.main:app", host="127.0.0.1", port=args.port,
        access_log=False, proxy_headers=False, server_header=False,
    ))

    def open_when_ready():
        while not server.started:
            if server.should_exit:
                return
            time.sleep(0.1)
        print(f"Open {url} in your browser. Press Ctrl+C here to stop.", flush=True)
        if not args.no_browser:
            webbrowser.open(url)

    threading.Thread(target=open_when_ready, daemon=True).start()
    try:
        server.run()
    except KeyboardInterrupt:
        pass
    if not server.started:
        sys.exit("Startup failed. Close any other instance or try python launcher.py --port 8001.")


if __name__ == "__main__":
    main()
