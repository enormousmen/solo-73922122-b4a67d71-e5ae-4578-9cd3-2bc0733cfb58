"""共享依赖模拟服务：可切换健康/故障状态，供采集进程做就绪检查。

演练（drill）支持：监管器可定向扣住某个采集实例（service + ready token
标识）的下一次 /health 探活，再选择按当前健康状态放行，或只让这次探活
收到 503。同一时间只允许一个活动轮次；其他请求一律直通。
"""
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

# drill.py 与 app.py 同目录；支持 `uvicorn app:app`（包方式）与直接运行。
try:
    from .drill import DrillConflict, DrillManager
except ImportError:  # 作为单文件模块运行时的兜底
    from drill import DrillConflict, DrillManager  # type: ignore

app = FastAPI(title="shared-dependency-sim")
state = {"healthy": True}
drills = DrillManager()


def _health_payload():
    if state["healthy"]:
        return {"ok": True}
    return JSONResponse({"ok": False, "detail": "simulated outage"}, status_code=503)


class ArmBody(BaseModel):
    round_id: str = Field(..., min_length=1)
    service: str = Field(..., min_length=1)
    token: str = Field(..., min_length=1)
    ttl_seconds: float = Field(..., gt=0, le=300)


class ReleaseBody(BaseModel):
    mode: str = Field("health", pattern="^(health|503)$")


@app.get("/health")
async def health(
    x_drill_service: str | None = Header(default=None),
    x_drill_token: str | None = Header(default=None),
    x_drill_seq: int | None = Header(default=None),
):
    # 没有实例标识头的请求（监管器自身检查、普通 curl）一律直通
    if x_drill_service and x_drill_token:
        verdict = await drills.handle_health(
            x_drill_service, x_drill_token, x_drill_seq
        )
        if verdict is not None:
            # 被演练拦截并已决断
            if verdict == "released":
                # 按依赖"当时"的健康状态放行：直接走正常开关逻辑
                return _health_payload()
            # force_503 / expired / instance_exited：本次探活按失败处理
            return JSONResponse(
                {
                    "ok": False,
                    "detail": f"drill: {verdict}",
                    "drill_verdict": verdict,
                },
                status_code=503,
            )
    return _health_payload()


@app.post("/admin/fail")
def fail():
    state["healthy"] = False
    return {"healthy": False}


@app.post("/admin/recover")
def recover():
    state["healthy"] = True
    return {"healthy": True}


@app.get("/state")
def get_state():
    return {"healthy": state["healthy"]}


# ---------------- 演练管理 API（由监管器调用，也可直接演示） ----------------

@app.post("/admin/drills")
async def arm_drill(body: ArmBody):
    try:
        r = await drills.arm(
            body.round_id, body.service, body.token, body.ttl_seconds
        )
    except DrillConflict as exc:
        raise HTTPException(409, f"another drill in progress: {exc}")
    return r.snapshot()


@app.post("/admin/drills/{round_id}/release")
async def release_drill(round_id: str, body: ReleaseBody):
    try:
        changed, r = await drills.release(round_id, body.mode)
    except KeyError:
        raise HTTPException(404, f"unknown drill round: {round_id}")
    return {"changed": changed, "drill": r.snapshot()}


@app.post("/admin/drills/{round_id}/abort")
async def abort_drill(round_id: str):
    try:
        changed, r = await drills.abort(round_id, "instance-exited")
    except KeyError:
        raise HTTPException(404, f"unknown drill round: {round_id}")
    return {"changed": changed, "drill": r.snapshot()}


@app.get("/admin/drills/{round_id}")
async def get_drill(round_id: str):
    r = await drills.get(round_id)
    if r is None:
        raise HTTPException(404, f"unknown drill round: {round_id}")
    return r.snapshot()


@app.get("/admin/drills")
async def list_drills():
    return {"drills": await drills.snapshot()}
