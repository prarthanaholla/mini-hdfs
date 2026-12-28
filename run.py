"""Start the whole system on this laptop: python run.py

Runs the Namenode, Secondary Namenode, both Datanodes, and the dashboard as separate processes,
then lets you stop and restart nodes to see how the system copes with failures.
"""

import os
import subprocess
import sys
import time
import webbrowser
from pathlib import Path

from config import DATA_DIR, DATANODES, HOST, WEB_PORT

HERE = Path(__file__).parent
LOG_DIR = DATA_DIR / "logs"
COMMANDS = {
    "namenode": ["namenode.py"],
    **{name: [f"{name}.py"] for name in DATANODES},
    "secondary": ["secondary_namenode.py"],
    "dashboard": ["app.py"],
}
HELP = """
  stop 0 / start 0    stop or start datanode0 (use 1 for datanode1)
  stop namenode       any node name works too
  status              show which processes are running
  quit                stop everything
"""

processes = {}


def running(name):
    return name in processes and processes[name].poll() is None


def start(name):
    if running(name):
        return print(f"{name} is already running")
    with open(LOG_DIR / f"{name}.log", "ab") as log:
        processes[name] = subprocess.Popen(
            [sys.executable, *COMMANDS[name]], cwd=HERE, stdin=subprocess.DEVNULL,
            stdout=log, stderr=subprocess.STDOUT,
            env={**os.environ, "PYTHONUTF8": "1"})
    print(f"started {name}")


def stop(name):
    if not running(name):
        return print(f"{name} is not running")
    processes[name].kill()  # abrupt on purpose: simulates a crash
    processes[name].wait()
    print(f"stopped {name}")


def console():
    while True:
        words = input("mini-hdfs> ").lower().split()
        if not words:
            continue
        if words[0] in ("quit", "exit"):
            return
        if words[0] == "status":
            for name in COMMANDS:
                print(f"  {name:<10} {'running' if running(name) else 'STOPPED'}")
        elif words[0] in ("start", "stop") and len(words) == 2:
            name = f"datanode{words[1]}" if words[1].isdigit() else words[1]
            if name in COMMANDS:
                (start if words[0] == "start" else stop)(name)
            else:
                print(f"unknown node; choose from {', '.join(COMMANDS)}")
        else:
            print(HELP)


def main():
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    try:
        for name in COMMANDS:
            start(name)
        time.sleep(2)
        failed = [name for name in COMMANDS if not running(name)]
        if failed:
            for name in failed:
                tail = (LOG_DIR / f"{name}.log").read_text("utf-8", "replace").splitlines()[-3:]
                print(f"\n{name} did not start:\n  " + "\n  ".join(tail))
            print("\nIf an address is already in use, another copy is probably still running.")
            return 1
        url = f"http://{HOST}:{WEB_PORT}"
        print(f"\nDashboard: {url}\nLogs:      {LOG_DIR}\n{HELP}")
        if "--no-browser" not in sys.argv:
            webbrowser.open(url)
        console()
    except (KeyboardInterrupt, EOFError):
        print()
    finally:
        for name in processes:
            if running(name):
                stop(name)


if __name__ == "__main__":
    sys.exit(main())
