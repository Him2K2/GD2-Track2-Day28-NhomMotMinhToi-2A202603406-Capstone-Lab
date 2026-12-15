"""sandbox-runner: chạy mã Python lạ trong container TẠM, cứng hóa. Người gọi KHÔNG chọn được image/mount/mạng.

Rủi ro đã biết: runner mount docker.sock (ai chiếm được runner là điều khiển được Docker host) -> chỉ cho lab đơn người dùng,
không publish cổng, chỉ agent-api gọi được (mạng sandbox-net + bearer SANDBOX_TOKEN).
"""
import hmac
import os
import threading
import time

import docker
from docker.errors import ImageNotFound, NotFound
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import PlainTextResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from pydantic import BaseModel, Field

TOKEN = os.environ["SANDBOX_TOKEN"]
IMAGE = os.environ.get("SANDBOX_IMAGE", "python:3.12-slim")
TIMEOUT = float(os.environ.get("SANDBOX_TIMEOUT", "10"))
RUNS = Counter("day28_sandbox_runs_total", "Số lần chạy sandbox", ["outcome"])

client = docker.from_env()
app = FastAPI(title="sandbox-runner")


def runtime() -> str:
    """gVisor (runsc) nếu Docker host có, nếu không thì runc + cờ cứng hóa."""
    try:
        return "runsc" if "runsc" in (client.info().get("Runtimes") or {}) else "runc"
    except Exception:  # noqa: BLE001
        return "runc"


RUNTIME = runtime()


def auth(authorization: str = Header(default="")):
    tok = authorization.removeprefix("Bearer ").strip()
    if not hmac.compare_digest(tok.encode(), TOKEN.encode()):
        raise HTTPException(401, "invalid token")


class RunBody(BaseModel):
    code: str = Field(min_length=1, max_length=8000)


def _run(cmd: list[str]) -> dict:
    try:
        client.images.get(IMAGE)
    except ImageNotFound:
        client.images.pull(IMAGE)
    t0 = time.time()
    c = client.containers.create(
        IMAGE, cmd, detach=True, network_mode="none", read_only=True, cap_drop=["ALL"],
        security_opt=["no-new-privileges:true"], user="65534:65534", pids_limit=64,
        mem_limit="128m", memswap_limit="128m", nano_cpus=500_000_000,
        tmpfs={"/tmp": "rw,noexec,nosuid,nodev,size=16m"}, working_dir="/tmp",
        environment={"PYTHONDONTWRITEBYTECODE": "1", "HOME": "/tmp"}, runtime=RUNTIME,
        labels={"vin-day28.sandbox": "1"}, stdin_open=False, tty=False)
    timed_out = False
    try:
        c.start()
        result = {"StatusCode": None}
        done = threading.Event()

        def waiter():
            try:
                result.update(c.wait())
            finally:
                done.set()
        threading.Thread(target=waiter, daemon=True).start()
        if not done.wait(TIMEOUT):
            timed_out = True
            try:
                c.kill()
            except Exception:  # noqa: BLE001
                pass
            done.wait(5)
        c.reload()
        st = c.attrs["State"]
        out = c.logs(stdout=True, stderr=False).decode("utf-8", "replace")[:4000]
        err = c.logs(stdout=False, stderr=True).decode("utf-8", "replace")[:2000]
        return {"exit_code": 137 if timed_out else st.get("ExitCode"), "timed_out": timed_out, "stdout": out, "stderr": err,
                "oom_killed": bool(st.get("OOMKilled")), "runtime": c.attrs["HostConfig"].get("Runtime") or RUNTIME,
                "seconds": round(time.time() - t0, 3)}
    finally:
        try:
            c.remove(force=True)
        except NotFound:
            pass


@app.get("/health")
def health():
    return {"status": "ok", "runtime": RUNTIME, "image": IMAGE}


@app.get("/metrics")
def metrics():
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/run", dependencies=[Depends(auth)])
def run(body: RunBody):
    try:
        r = _run(["python", "-I", "-c", body.code])
    except Exception as e:  # noqa: BLE001
        RUNS.labels("error").inc()
        raise HTTPException(500, f"sandbox lỗi: {type(e).__name__}") from e
    RUNS.labels("timeout" if r["timed_out"] else ("ok" if r["exit_code"] == 0 else "error")).inc()
    return r


@app.get("/probe", dependencies=[Depends(auth)])
def probe():
    r = _run(["python", "-I", "-c", "import platform,os;print(platform.release());print(os.getuid())"])
    lines = r["stdout"].split()
    return {"kernel": lines[0] if lines else None, "uid": lines[1] if len(lines) > 1 else None, "runtime": r["runtime"],
            "network": "none", "read_only": True, "cap_drop": "ALL", "no_new_privileges": True}
