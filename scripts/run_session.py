from __future__ import annotations

import argparse
import datetime as dt
import os
import signal
import subprocess
import time
from pathlib import Path


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat().replace("+00:00", "Z")


def log_line(handle, message: str) -> None:
    handle.write(f"[{utc_now()}] {message}\n")
    handle.flush()


def run_and_log(cmd: list[str], log_handle) -> None:
    log_line(log_handle, f"RUN: {' '.join(cmd)}")
    proc = subprocess.run(cmd, stdout=log_handle, stderr=subprocess.STDOUT, check=False)
    log_line(log_handle, f"EXIT {proc.returncode}: {' '.join(cmd)}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Run On-Chain Radar session with one command")
    parser.add_argument("--hours", type=float, default=5.0, help="Session duration in hours")
    parser.add_argument("--monitor-hours", type=float, default=2.0, help="Monitor cadence in hours")
    parser.add_argument("--discover-hours", type=float, default=6.0, help="Discover cadence in hours")
    parser.add_argument("--no-listener", action="store_true", help="Do not run dex listener")
    parser.add_argument("--log-dir", default="logs", help="Directory for session logs")
    args = parser.parse_args()

    log_dir = Path(args.log_dir)
    log_dir.mkdir(parents=True, exist_ok=True)
    session_log_path = log_dir / "session.log"
    listener_log_path = log_dir / "listen.log"

    listener_proc: subprocess.Popen | None = None

    with session_log_path.open("a", encoding="utf-8") as session_log:
        log_line(session_log, "SESSION_START")

        if not args.no_listener:
            listener_log = listener_log_path.open("a", encoding="utf-8")
            listener_proc = subprocess.Popen(
                ["python3", "-m", "src.main", "listen"],
                stdout=listener_log,
                stderr=subprocess.STDOUT,
                preexec_fn=os.setsid,
            )
            log_line(session_log, f"LISTENER_STARTED pid={listener_proc.pid}")
        else:
            listener_log = None

        start = time.time()
        end = start + (args.hours * 3600)
        next_monitor = start
        next_discover = start

        try:
            while time.time() < end:
                now = time.time()
                if now >= next_monitor:
                    run_and_log(["python3", "-m", "src.main", "monitor"], session_log)
                    next_monitor += args.monitor_hours * 3600

                if now >= next_discover:
                    run_and_log(["python3", "-m", "src.main", "discover"], session_log)
                    next_discover += args.discover_hours * 3600

                if listener_proc is not None and listener_proc.poll() is not None:
                    log_line(session_log, f"LISTENER_EXITED code={listener_proc.returncode}")
                    listener_proc = None

                time.sleep(10)

            run_and_log(["python3", "-m", "src.main", "credit-report"], session_log)
            log_line(session_log, "SESSION_COMPLETE")
        finally:
            if listener_proc is not None:
                log_line(session_log, "LISTENER_STOPPING")
                try:
                    os.killpg(os.getpgid(listener_proc.pid), signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    listener_proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(os.getpgid(listener_proc.pid), signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                log_line(session_log, "LISTENER_STOPPED")

            if listener_log is not None:
                listener_log.close()

    print(f"Session finished. Logs: {session_log_path} and {listener_log_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
