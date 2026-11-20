"""Hard-interruption test for the recycle bin.

Starts its own server on a scratch data directory, uploads segments, switches
dictionaries so recompression starts, moves one segment into the recycle bin
while the worker is busy, SIGKILLs the process (which also leaves an orphan
blob behind), restarts it and verifies that:

* the trashed segment is still in the bin, still on its old dictionary, and
  cannot be downloaded;
* the interrupted compression's orphan blob is reclaimed at startup;
* the live segments finish converting;
* restoring the trashed segment re-queues it for the new dictionary and the
  downloaded bytes are byte-for-byte identical to the original upload.

    python3 scripts/trash_interruption_test.py
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from scripts.acceptance_walkthrough import (  # noqa: E402
    DICT_V1,
    DICT_V2,
    api,
    download,
    request,
    upload_dictionary,
    upload_segment,
)


def make_payload(index: int) -> bytes:
    return "".join(
        f"timestamp=2026-11-20T00:{i % 60:02d}:00Z severity=INFO service=api "
        f"request_id=req-{index}-{i} status=200 user_id=u{i % 97} message=ok\n"
        for i in range(12000)
    ).encode()


def main() -> int:
    port = int(os.environ.get("TRASH_TEST_PORT", "8098"))
    workdir = Path(os.environ.get("TRASH_TEST_DIR", "/tmp/logarchive-trash-interrupt"))
    workdir.mkdir(parents=True, exist_ok=True)
    data = workdir / "data"
    if data.exists():
        import shutil

        shutil.rmtree(data)
    data.mkdir(parents=True)
    log_path = workdir / "server.log"
    url = f"http://127.0.0.1:{port}"
    env = {
        **os.environ,
        "DATA_DIR": str(data),
        "PORT": str(port),
        "RECOMPRESS_DELAY_MS": "0",
        "RECOMPRESS_BATCH_SIZE": "1",
        "LOG_LEVEL": "INFO",
    }
    failures: list[str] = []

    def check(condition: bool, label: str, detail: str = "") -> None:
        print(("PASS  " if condition else "FAIL  ") + label + (f"  {detail}" if detail else ""))
        if not condition:
            failures.append(label)

    def start() -> subprocess.Popen:
        proc = subprocess.Popen(
            [sys.executable, "-m", "logarchive.app"],
            cwd=str(ROOT),
            env=env,
            stdout=open(log_path, "ab"),
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        for _ in range(200):
            try:
                urllib.request.urlopen(url + "/healthz", timeout=1).read()
                return proc
            except Exception:
                if proc.poll() is not None:
                    raise SystemExit(f"server exited early; see {log_path}")
                time.sleep(0.1)
        raise SystemExit("server did not become healthy")

    proc = start()
    try:
        upload_dictionary(url, "v1", DICT_V1, activate=True)
        payloads = {}
        for i in range(3):
            payload = make_payload(i)
            path = workdir / f"seg-{i}.log"
            path.write_bytes(payload)
            payloads[upload_segment(url, path, payload)["number"]] = payload

        v2 = upload_dictionary(url, "v2", DICT_V2, activate=True)
        print("v2 activated; waiting for the first conversion to start")

        # Wait until some segment is being converted, then recycle another one.
        target = None
        for _ in range(400):
            status = api(url, "GET", "/api/status")
            if status["states"]["running"]:
                target = status["worker"]["current_segment"]
                break
            time.sleep(0.01)
        check(target is not None, "a recompression job was in flight")
        victim = next(n for n in payloads if n != target)

        trashed = api(url, "POST", f"/api/segments/{victim}/trash")
        check(trashed["in_trash"], f"segment #{victim} trashed during recompression")

        # Plant an orphan the way a hard crash mid-conversion would leave one.
        orphan = data / "blobs" / "crashed-candidate.deflate"
        orphan.write_bytes(b"half-written deflate stream")

        print(f"SIGKILLing server while #{target} converts and #{victim} is trashed")
        os.kill(proc.pid, signal.SIGKILL)
        proc.wait(timeout=10)

        proc = start()
        print("server restarted")

        check(not orphan.exists(), "orphan compressed file reclaimed at startup")
        trash = api(url, "GET", "/api/trash")
        check(trash["total"] == 1, "trashed segment survived the restart in the bin")
        check(
            trash["items"][0]["number"] == victim,
            "same segment number kept in the recycle bin",
        )
        check(
            trash["items"][0]["dictionary_id"] != v2["id"],
            "trashed segment kept its old dictionary (recompression stayed paused)",
        )

        status_code, _, _ = request(
            url, "GET", f"/api/segments/{victim}/download"
        )
        check(status_code == 409, "download still refused after restart", f"got {status_code}")

        # Live backlog drains independently of the trashed segment.
        deadline = time.time() + 120
        while time.time() < deadline:
            status = api(url, "GET", "/api/status")
            if status["backlog"] == 0 and status["states"]["running"] == 0:
                break
            time.sleep(0.1)
        check(status["backlog"] == 0, "live segment backlog drained", json.dumps(status["states"]))

        restored = api(url, "POST", f"/api/segments/{victim}/restore")
        check(
            restored["recompress_state"] == "pending",
            "restore re-queued the segment for the active dictionary",
        )
        deadline = time.time() + 60
        while time.time() < deadline:
            row = api(url, "GET", f"/api/segments/{victim}")
            if row["recompress_state"] == "current":
                break
            time.sleep(0.1)
        check(
            row["dictionary_id"] == v2["id"] and row["recompress_state"] == "current",
            "restored segment converted to the active dictionary",
        )
        check(
            download(url, victim) == payloads[victim],
            "restored segment downloads byte-identical original bytes",
        )
    finally:
        if proc.poll() is None:
            os.kill(proc.pid, signal.SIGTERM)
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.kill(proc.pid, signal.SIGKILL)

    print("\n" + ("ALL CHECKS PASSED" if not failures else f"FAILURES: {failures}"))
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
