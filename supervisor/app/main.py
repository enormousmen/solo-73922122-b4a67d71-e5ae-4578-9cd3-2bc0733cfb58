"""FastAPI 监管器入口：进程状态/冷却/试启动查询，服务启停，依赖故障模拟。"""
from __future__ import annotations

import asyncio
import logging
import os
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from .supervisor import DEPENDENCY_URL, Supervisor

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)

sup = Supervisor()


@asynccontextmanager
async def lifespan(app: FastAPI):
    sup.start()
    yield
    await sup.shutdown()


app = FastAPI(title="collector-supervisor", lifespan=lifespan)


class ReadyReport(BaseModel):
    service: str
    token: str


class DrillStartBody(BaseModel):
    service: str = Field(..., description="目标组内进程名，见 /status 的 services")
    ttl_seconds: float | None = Field(
        None, gt=0, description="扣住时限；缺省用 DRILL_TTL_DEFAULT_SECONDS"
    )


class DrillReleaseBody(BaseModel):
    mode: str = Field(
        "health", pattern="^(health|503)$",
        description="health=按依赖当时健康状态放行；503=本次探活只收到 503",
    )


@app.get("/")
async def index():
    return {
        "service": "collector-supervisor",
        "endpoints": [
            "GET  /status",
            "POST /services/{name}/enable",
            "POST /services/{name}/disable",
            "POST /services/{name}/kill   (测试辅助：模拟崩溃)",
            "POST /dependency/fail",
            "POST /dependency/recover",
            "POST /internal/ready         (子进程就绪回调)",
            "POST /drills                 (演练：定向扣住下一次探活)",
            "GET  /drills                 (演练轮次列表)",
            "GET  /drills/{round_id}      (按轮次查询进度与结果)",
            "POST /drills/{round_id}/release (放行：mode=health|503)",
        ],
    }


@app.get("/status")
async def status():
    snap = sup.snapshot()
    snap["dependency"] = await _dependency_state()
    return snap


@app.post("/internal/ready")
async def internal_ready(rep: ReadyReport):
    code, body = await sup.report_ready(rep.service, rep.token)
    return JSONResponse(body, status_code=code)


@app.post("/services/{name}/enable")
async def enable_service(name: str):
    try:
        return await sup.set_enabled(name, True)
    except KeyError:
        raise HTTPException(404, f"unknown service: {name}")


@app.post("/services/{name}/disable")
async def disable_service(name: str):
    try:
        return await sup.set_enabled(name, False)
    except KeyError:
        raise HTTPException(404, f"unknown service: {name}")


@app.post("/services/{name}/kill")
async def kill_service(name: str):
    try:
        killed = await sup.kill(name)
    except KeyError:
        raise HTTPException(404, f"unknown service: {name}")
    if not killed:
        raise HTTPException(409, f"service not running: {name}")
    return {"service": name, "killed": True}


@app.post("/dependency/fail")
async def dependency_fail():
    return await _dependency_admin("fail")


@app.post("/dependency/recover")
async def dependency_recover():
    return await _dependency_admin("recover")


@app.get("/dependency/state")
async def dependency_state():
    """依赖服务当前健康开关（/status 内也含一次实时探测结果）。"""
    try:
        async with httpx.AsyncClient(timeout=3) as client:
            r = await client.get(f"{DEPENDENCY_URL}/state")
            return r.json()
    except Exception as exc:
        raise HTTPException(502, f"dependency unreachable: {exc}")


# ---------------- 演练 API：定向扣住单个实例的下一次探活 ----------------

@app.post("/drills", status_code=201)
async def drill_start(body: DrillStartBody):
    ttl = body.ttl_seconds
    if ttl is None:
        ttl = sup.drill_ttl_default
    if ttl > sup.drill_ttl_max:
        raise HTTPException(
            400,
            f"ttl_seconds={ttl} 超过上限 {sup.drill_ttl_max}s"
        )
    code, payload = await sup.drills.start(body.service, ttl)
    return JSONResponse(payload, status_code=code)


@app.get("/drills")
async def drill_list():
    return await sup.drills.list_rounds()


@app.get("/drills/{round_id}")
async def drill_status(round_id: str):
    code, payload = await sup.drills.snapshot(round_id)
    return JSONResponse(payload, status_code=code)


@app.post("/drills/{round_id}/release")
async def drill_release(round_id: str, body: DrillReleaseBody):
    code, payload = await sup.drills.release(round_id, body.mode)
    return JSONResponse(payload, status_code=code)


@app.post("/admin/shutdown")
async def admin_shutdown():
    """演示便利：停止全部子进程后退出监管器进程。"""
    await sup.shutdown()
    asyncio.get_running_loop().call_later(0.3, os._exit, 0)
    return {"shutting_down": True}


async def _dependency_admin(action: str):
    try:
        async with httpx.AsyncClient(timeout=3) as client:
            r = await client.post(f"{DEPENDENCY_URL}/admin/{action}")
            return {"ok": r.status_code == 200, "dependency": r.json()}
    except Exception as exc:
        raise HTTPException(502, f"dependency admin unreachable: {exc}")


async def _dependency_state():
    try:
        async with httpx.AsyncClient(timeout=1.5) as client:
            r = await client.get(f"{DEPENDENCY_URL}/health")
            return {
                "url": DEPENDENCY_URL,
                "healthy": r.status_code == 200,
                "status_code": r.status_code,
            }
    except Exception as exc:
        return {"url": DEPENDENCY_URL, "healthy": False, "error": str(exc)}
