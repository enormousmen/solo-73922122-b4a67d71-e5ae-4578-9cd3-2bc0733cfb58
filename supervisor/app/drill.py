"""监管器侧的演练（drill）编排。

值班员要复现"只有一个采集进程等不到共享依赖响应"的现场：选定一个已就绪
的组内进程（用 /status 里的服务名 + 就绪令牌标识具体实例），给定时限，
扣住它下一次真实探活。本模块负责：

  - 同一时间只跑一轮（本地状态机 + 依赖侧单点拦截双保险）；
  - 向依赖服务下发 arm/release/abort；
  - TTL 到期本地终结（到期仍扣住的探活按失败处理）；
  - reconcile 中检测"原实例退出"（令牌变化 / 进程消失 / 被停用），
    立即通知依赖侧中止该轮，以最先发生者为准；
  - 按轮次查询进度与结果；已终结轮次上的重复/迟到放行只返回
    changed=false，不产生任何副作用，影响不到后续探活。
"""
from __future__ import annotations

import asyncio
import logging
import time
import uuid
from dataclasses import dataclass, field

import httpx

log = logging.getLogger("supervisor.drill")

# 演练轮次状态（本地）
ARMED = "armed"              # 已布防，等待目标实例的下一次探活
HELD = "held"                # 目标探活已被扣住
RELEASED = "released"        # 按依赖当时健康状态放行
FORCE_503 = "force_503"      # 本次探活只收到 503
EXPIRED = "expired"          # TTL 到期（探活仍扣住 → 按失败处理）
INSTANCE_EXITED = "instance_exited"  # 监管器确认原实例退出
ARM_FAILED = "arm_failed"    # 依赖侧布防失败（轮次未真正生效）

ACTIVE_STATES = (ARMED, HELD)
TERMINAL_STATES = (RELEASED, FORCE_503, EXPIRED, INSTANCE_EXITED, ARM_FAILED)
HISTORY_LIMIT = 20

# 依赖侧状态 → 本地状态同名映射
DEP_STATUS_MAP = {
    "armed": ARMED,
    "held": HELD,
    "released": RELEASED,
    "force_503": FORCE_503,
    "expired": EXPIRED,
    "instance_exited": INSTANCE_EXITED,
}


@dataclass
class DrillRound:
    round_id: str
    target_service: str
    target_token: str
    ttl_seconds: float
    deadline_mono: float
    status: str = ARMED
    release_mode: str | None = None
    exit_reason: str | None = None
    created_at: float = field(default_factory=time.time)
    held_at: float | None = None
    finished_at: float | None = None
    note: str = ""
    # 依赖侧调用延后执行（不持锁做网络 IO）
    pending_action: tuple[str, dict] | None = None


class DrillCoordinator:
    def __init__(self, supervisor, dependency_url: str) -> None:
        self.sup = supervisor                      # Supervisor 实例
        self.dependency_url = dependency_url.rstrip("/")
        self.lock = asyncio.Lock()
        self.active: DrillRound | None = None
        self.history: dict[str, DrillRound] = {}
        # 依赖侧 arm 进行中标记：覆盖"本地已置 active、依赖侧尚未确认"的窗口，
        # 防止并发 start 穿过本地 409 检查。
        self.arming = False

    # ---------------- 内部工具 ----------------
    def _finish_locked(self, r: DrillRound, status: str, **kw) -> bool:
        """首态迁移：已终结的轮次不再变化（先发生者为准）。"""
        if r.status not in ACTIVE_STATES:
            return False
        r.status = status
        r.finished_at = time.time()
        for k, v in kw.items():
            setattr(r, k, v)
        if self.active is r:
            self.active = None
        self.history[r.round_id] = r
        if len(self.history) > HISTORY_LIMIT:
            oldest = min(
                self.history, key=lambda rid: self.history[rid].finished_at or 0
            )
            self.history.pop(oldest, None)
        log.warning("drill %s -> %s (target=%s%s)",
                    r.round_id[:8], status, r.target_service,
                    f", {kw}" if kw else "")
        return True

    def _get_locked(self, round_id: str) -> DrillRound | None:
        if self.active is not None and self.active.round_id == round_id:
            return self.active
        return self.history.get(round_id)

    def _expire_if_due_locked(self, r: DrillRound) -> None:
        if r.status in ACTIVE_STATES and time.monotonic() >= r.deadline_mono:
            # 到期仍扣住（或还没探到）的轮次按失败处理
            self._finish_locked(r, EXPIRED, exit_reason="ttl-expired")
            # 依赖侧也做一次幂等 abort，确保挂起的探活尽快收到失败结果
            r.pending_action = ("abort", {"reason": "ttl-expired"})

    # ---------------- 对外操作（API 调用） ----------------
    async def start(self, service: str, ttl_seconds: float) -> tuple[int, dict]:
        async with self.lock:
            if self.arming:
                return 409, {"detail": "another drill is being armed"}
            if self.active is not None:
                self._expire_if_due_locked(self.active)
            if self.active is not None:
                return 409, {
                    "detail": "another drill in progress",
                    "active": self.active.round_id,
                    "status": self.active.status,
                }
            svc = self.sup.services.get(service)
            if svc is None:
                return 404, {"detail": f"unknown service: {service}"}
            if svc.group is None:
                return 400, {
                    "detail": f"{service} 不属于共享依赖组，演练只支持组内进程"
                }
            if not (svc.proc is not None and svc.proc.returncode is None and svc.ready):
                return 409, {
                    "detail": f"{service} 当前不是已就绪运行实例，无法作为演练目标"
                }
            if not svc.token:
                return 409, {"detail": f"{service} 缺少实例令牌，无法标识实例"}
            if ttl_seconds <= 0:
                return 400, {"detail": "ttl_seconds 必须为正数"}
            probe_timeout = float(self.sup.probe_timeout_seconds)
            if ttl_seconds >= probe_timeout:
                return 400, {
                    "detail": (
                        f"ttl_seconds={ttl_seconds} 必须小于采集进程探活超时 "
                        f"{probe_timeout}s，否则探活会先因本地超时而失败"
                    )
                }

            r = DrillRound(
                round_id=uuid.uuid4().hex,
                target_service=service,
                target_token=svc.token,
                ttl_seconds=ttl_seconds,
                deadline_mono=time.monotonic() + ttl_seconds,
            )
            self.active = r
            self.arming = True

        # 锁外做依赖侧 arm（网络 IO）
        try:
            dep_snap = await self._dep_post(
                "/admin/drills",
                {
                    "round_id": r.round_id,
                    "service": r.target_service,
                    "token": r.target_token,
                    "ttl_seconds": r.ttl_seconds,
                },
            )
        except DrillDepError as exc:
            async with self.lock:
                self.arming = False
                self._finish_locked(
                    r, ARM_FAILED, exit_reason=f"dependency-arm-failed: {exc}"
                )
            return 502, {"detail": f"依赖侧布防失败: {exc}", "round_id": r.round_id}

        async with self.lock:
            self.arming = False
            r.status = DEP_STATUS_MAP.get(dep_snap.get("status", ""), ARMED)
        log.warning(
            "drill %s armed: target=%s token=%s ttl=%ss",
            r.round_id[:8], service, r.target_token[:8], ttl_seconds,
        )
        return 201, (await self.snapshot(r.round_id))[1]

    async def release(self, round_id: str, mode: str) -> tuple[int, dict]:
        async with self.lock:
            r = self._get_locked(round_id)
            if r is None:
                return 404, {"detail": f"unknown drill round: {round_id}"}
            self._expire_if_due_locked(r)
            if r.status not in ACTIVE_STATES:
                # 重复/迟到放行：原样返回当前结果，changed=false，无副作用
                return 200, {"changed": False, "drill": self._snap_locked(r)}
            target = r

        try:
            dep_snap = await self._dep_post(
                f"/admin/drills/{round_id}/release", {"mode": mode}
            )
        except DrillDepError as exc:
            return 502, {"detail": f"依赖侧放行失败: {exc}"}

        async with self.lock:
            changed = False
            self._expire_if_due_locked(target)
            if target.status in ACTIVE_STATES:
                new_status = DEP_STATUS_MAP.get(
                    dep_snap.get("status", ""),
                    RELEASED if mode == "health" else FORCE_503,
                )
                changed = self._finish_locked(
                    target, new_status, release_mode=mode,
                    exit_reason="operator-release",
                )
            snap = self._snap_locked(target)
        return 200, {"changed": changed, "drill": snap}

    async def snapshot(self, round_id: str) -> tuple[int, dict]:
        # 先合并依赖侧的实时进度（探活是否已被扣住、依赖侧是否已到期/中止）
        try:
            dep_snap = await self._dep_get(f"/admin/drills/{round_id}")
        except DrillDepError:
            dep_snap = None
        async with self.lock:
            r = self._get_locked(round_id)
            if r is None:
                return 404, {"detail": f"unknown drill round: {round_id}"}
            self._expire_if_due_locked(r)
            if dep_snap is not None and r.status in ACTIVE_STATES:
                dep_status = DEP_STATUS_MAP.get(dep_snap.get("status"))
                if dep_status == HELD and r.status == ARMED:
                    r.status = HELD
                    r.held_at = dep_snap.get("held_at") or time.time()
                elif dep_status in TERMINAL_STATES:
                    # 依赖侧已先决断（如探活端连接断开触发的到期），同步首态
                    self._finish_locked(
                        r, dep_status,
                        release_mode=dep_snap.get("release_mode"),
                        exit_reason=dep_snap.get("exit_reason") or "dependency-side",
                    )
            return 200, self._snap_locked(r, dep_snap=dep_snap)

    async def list_rounds(self) -> dict:
        async with self.lock:
            if self.active is not None:
                self._expire_if_due_locked(self.active)
            items = []
            if self.active is not None:
                items.append(self._snap_locked(self.active))
            items.extend(
                self._snap_locked(r)
                for r in sorted(
                    self.history.values(),
                    key=lambda x: x.finished_at or x.created_at,
                    reverse=True,
                )
            )
            return {
                "active_round": self.active.round_id if self.active else None,
                "rounds": items,
            }

    # ---------------- reconcile 钩子（持监管器锁调用，无网络 IO） ----------------
    def reconcile_note(self) -> None:
        """在监管器 reconcile 中调用：处理到期与原实例退出。"""
        r = self.active
        if r is None:
            return
        self._expire_if_due_locked(r)
        if r.status not in ACTIVE_STATES:
            return
        svc = self.sup.services.get(r.target_service)
        gone = False
        reason = ""
        if svc is None:
            gone, reason = True, "service-removed"
        elif svc.proc is None or svc.proc.returncode is not None:
            gone, reason = True, "process-exited"
        elif svc.token != r.target_token:
            gone, reason = True, "instance-replaced"  # 原实例已退出并被新实例取代
        elif not svc.enabled:
            gone, reason = True, "service-disabled"
        if gone:
            self._finish_locked(r, INSTANCE_EXITED, exit_reason=reason)
            r.pending_action = ("abort", {"reason": reason})

    async def drain_pending(self) -> None:
        """锁外执行 reconcile 排队的依赖侧调用。"""
        async with self.lock:
            due = [
                r for r in list(self.history.values())
                if r.pending_action is not None
            ]
            tasks = [(r, r.pending_action) for r in due]
            for r, _ in tasks:
                r.pending_action = None
        for r, (action, payload) in tasks:
            try:
                if action == "abort":
                    await self._dep_post(
                        f"/admin/drills/{r.round_id}/abort", payload
                    )
            except DrillDepError as exc:
                log.info("drill %s pending %s failed: %s",
                         r.round_id[:8], action, exc)

    async def shutdown(self) -> None:
        async with self.lock:
            due = [
                r for r in ([self.active] if self.active else [])
                + list(self.history.values())
                if r.pending_action is not None
            ]
            for r in due:
                r.pending_action = None
        for r in due:
            try:
                await self._dep_post(f"/admin/drills/{r.round_id}/abort",
                                     {"reason": "supervisor-shutdown"})
            except Exception:
                pass

    # ---------------- 序列化 ----------------
    def _snap_locked(self, r: DrillRound, dep_snap: dict | None = None) -> dict:
        now_m = time.monotonic()
        svc = self.sup.services.get(r.target_service)
        same_instance = bool(
            svc is not None
            and svc.proc is not None
            and svc.proc.returncode is None
            and svc.token == r.target_token
        )
        out = {
            "round_id": r.round_id,
            "target_service": r.target_service,
            "target_token": r.target_token,
            "ttl_seconds": r.ttl_seconds,
            "status": r.status,
            "active": r.status in ACTIVE_STATES,
            "phase": r.status,
            "release_mode": r.release_mode,
            "exit_reason": r.exit_reason,
            "created_at": r.created_at,
            "held_at": r.held_at,
            "finished_at": r.finished_at,
            "remaining_seconds": (
                round(max(0.0, r.deadline_mono - now_m), 2)
                if r.status in ACTIVE_STATES else 0.0
            ),
            "target_instance_alive": same_instance,
            "note": r.note,
        }
        if dep_snap is not None:
            out["dependency_side"] = {
                "status": dep_snap.get("status"),
                "probe": dep_snap.get("probe"),
                "remaining_seconds": dep_snap.get("remaining_seconds"),
            }
        return out

    # ---------------- 依赖侧 HTTP 客户端 ----------------
    async def _dep_post(self, path: str, body: dict) -> dict:
        try:
            async with httpx.AsyncClient(timeout=5) as client:
                resp = await client.post(self.dependency_url + path, json=body)
            if resp.status_code >= 400:
                raise DrillDepError(f"HTTP {resp.status_code}: {resp.text[:200]}")
            return resp.json()
        except httpx.HTTPError as exc:
            raise DrillDepError(str(exc)) from exc

    async def _dep_get(self, path: str) -> dict:
        try:
            async with httpx.AsyncClient(timeout=5) as client:
                resp = await client.get(self.dependency_url + path)
            if resp.status_code >= 400:
                raise DrillDepError(f"HTTP {resp.status_code}: {resp.text[:200]}")
            return resp.json()
        except httpx.HTTPError as exc:
            raise DrillDepError(str(exc)) from exc


class DrillDepError(Exception):
    pass
