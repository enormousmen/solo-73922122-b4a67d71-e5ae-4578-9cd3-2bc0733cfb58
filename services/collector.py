#!/usr/bin/env python3
"""采集进程（模拟）。

启动期：初始化后检查共享依赖，依赖不可用则"未就绪就退出"（exit 1）；
依赖可用则向监管器上报就绪（携带本次启动的令牌）。
运行期：周期性复查依赖，失联则退出（模拟依赖故障拖垮采集进程）。

停止/崩溃采用双通道：监管器先发 SIGTERM/SIGKILL；在信号受限的环境中，
子进程轮询控制文件自行退出（stop -> exit 0，die -> exit 1 模拟崩溃）。
探活请求在 socket 等待期间也会每 0.25s 检查一次控制文件，因此探活被演练
"扣住"期间，stop/die 指令仍然即时生效，不必等探活超时。

每次 /health 探活都携带实例标识头（服务名 + 本次启动的就绪令牌 + 探活
序号），供依赖侧的演练功能定向扣住"下一次真实探活"。

仅用标准库，便于在任意 Python 环境运行。
"""
import http.client
import json
import os
import selectors
import socket
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

NAME = os.environ.get("SERVICE_NAME", "collector")
TOKEN = os.environ.get("READY_TOKEN", "")
SUP = os.environ.get("SUPERVISOR_URL", "http://127.0.0.1:8000").rstrip("/")
DEP = os.environ.get("DEPENDENCY_URL", "http://127.0.0.1:9000").rstrip("/")
CONTROL_DIR = os.environ.get("CONTROL_DIR", "")
USE_DEP = os.environ.get("USE_SHARED_DEP", "1") == "1"
INIT_DELAY = float(os.environ.get("INIT_DELAY_SECONDS", "1.5"))
CHECK_TRIES = int(os.environ.get("DEP_CHECK_TRIES", "4"))
CHECK_INTERVAL = float(os.environ.get("DEP_CHECK_INTERVAL_SECONDS", "1.0"))
RECHECK = float(os.environ.get("DEP_RECHECK_SECONDS", "2.0"))
# 探活超时：演练扣住时请求会挂起，需要覆盖演练 TTL 上限，由监管器按
# DRILL_TTL_MAX_SECONDS + 余量下发，默认 45s。
PROBE_TIMEOUT = float(os.environ.get("DEP_PROBE_TIMEOUT_SECONDS", "45"))


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] [{NAME} pid={os.getpid()}] {msg}", flush=True)


def _control_path(kind: str) -> str:
    return os.path.join(CONTROL_DIR, f"{NAME}.{kind}.{TOKEN}")


def check_control() -> None:
    """协作式停止/崩溃：发现本实例令牌对应的控制文件即退出。"""
    if not CONTROL_DIR:
        return
    if os.path.exists(_control_path("die")):
        log("control: DIE -> simulated crash (exit 1)")
        sys.exit(1)
    if os.path.exists(_control_path("stop")):
        log("control: STOP -> graceful exit")
        sys.exit(0)


def sleep_interruptible(seconds: float) -> None:
    deadline = time.monotonic() + seconds
    while True:
        check_control()
        remain = deadline - time.monotonic()
        if remain <= 0:
            return
        time.sleep(min(0.25, remain))


def dep_probe(seq: int) -> int | None:
    """对依赖做一次真实探活，返回 HTTP 状态码；网络错误返回 None。

    使用底层 socket + select 轮询，等待期间每 0.25s 检查控制文件，
    保证探活被演练扣住（服务端挂起响应）时 stop/die 仍然即时生效。
    请求头携带实例标识，供依赖侧演练功能识别目标实例。
    """
    parts = urllib.parse.urlsplit(DEP + "/health")
    conn_cls = http.client.HTTPSConnection if parts.scheme == "https" else http.client.HTTPConnection
    conn = conn_cls(parts.hostname, parts.port or (443 if parts.scheme == "https" else 80),
                    timeout=PROBE_TIMEOUT)
    try:
        path = parts.path or "/"
        if parts.query:
            path += "?" + parts.query
        conn.putrequest("GET", path)
        # 注意：putrequest 已自动补 Host 头，切勿再手动添加（重复 Host 会被
        # 严格的服务端判为非法请求）。
        conn.putheader("X-Drill-Service", NAME)
        conn.putheader("X-Drill-Token", TOKEN)
        conn.putheader("X-Drill-Seq", str(seq))
        conn.endheaders()

        # 等响应头（可被控制文件打断）
        sel = selectors.DefaultSelector()
        try:
            sock: socket.socket = conn.sock
            sel.register(sock, selectors.EVENT_READ)
            deadline = time.monotonic() + PROBE_TIMEOUT
            while True:
                check_control()
                remain = deadline - time.monotonic()
                if remain <= 0:
                    raise TimeoutError("probe timeout")
                if sel.select(timeout=min(0.25, remain)):
                    break
        finally:
            sel.close()

        resp = conn.getresponse()
        resp.read()  # 读完 body，释放连接
        return resp.status
    except SystemExit:
        raise
    except Exception as exc:
        log(f"probe #{seq} transport error: {type(exc).__name__}: {exc}")
        return None
    finally:
        conn.close()


def dep_healthy(seq: int) -> bool:
    if not USE_DEP:
        return True
    status = dep_probe(seq)
    if status is None:
        return False
    if status == 200:
        return True
    log(f"probe #{seq} -> HTTP {status}")
    return False


def report_ready():
    data = json.dumps({"service": NAME, "token": TOKEN}).encode()
    req = urllib.request.Request(
        SUP + "/internal/ready", data=data,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=3) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code
    except Exception:
        return None


def main() -> None:
    log(f"starting (init {INIT_DELAY}s, shared_dep={USE_DEP}, probe_timeout={PROBE_TIMEOUT}s)")
    sleep_interruptible(INIT_DELAY)

    seq = 0
    for i in range(CHECK_TRIES):
        check_control()
        seq += 1
        if dep_healthy(seq):
            break
        log(f"dependency not ready (attempt {i + 1}/{CHECK_TRIES})")
        sleep_interruptible(CHECK_INTERVAL)
    else:
        log("dependency unhealthy -> exit NOT READY")
        sys.exit(1)

    code = report_ready()
    log(f"ready reported, supervisor -> {code}")

    while True:
        sleep_interruptible(RECHECK)
        check_control()
        seq += 1
        if not dep_healthy(seq):
            log(f"dependency lost at runtime (probe #{seq}) -> exit")
            sys.exit(1)


if __name__ == "__main__":
    main()
