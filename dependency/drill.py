"""演练（drill）状态管理：定向扣住某个采集实例的下一次真实探活。

一个演练轮次（round）只针对一个具体的采集实例（用 service 名 + 该实例的
就绪令牌标识）。轮次生命周期：

    armed（等待探活）
      └─ 带目标令牌的下一次 /health 到达 → held（探活已扣住，请求挂起）
            ├─ release(mode=health)  → released：按依赖当前健康状态放行
            ├─ release(mode=503)     → force_503：本次探活只拿到 503
            ├─ TTL 到期             → expired：扣住的探活按失败处理（503）
            └─ 监管器确认原实例退出 → instance_exited：中止等待（503）

规则：
  - 同一时间只允许一个未终结轮次；再次 arm 返回 409。
  - 扣住只影响"带目标令牌且轮次未终结"的请求；其他实例、监管器自身探活、
    目标实例之后的探活，全部直通，不受影响。
  - 释放/到期/实例退出以最先发生者为准（统一在锁内做首态迁移，后来的
    请求只拿到 changed=False，不能改变结果，也影响不到后续探活）。
  - 时间基准统一 time.monotonic()；墙钟时间仅用于展示。
"""
from __future__ import annotations

import asyncio
import time
import uuid
from dataclasses import dataclass, field

ARMED = "armed"
HELD = "held"
RELEASED = "released"
FORCE_503 = "force_503"
EXPIRED = "expired"
INSTANCE_EXITED = "instance_exited"

ACTIVE_STATES = (ARMED, HELD)
TERMINAL_STATES = (RELEASED, FORCE_503, EXPIRED, INSTANCE_EXITED)
HISTORY_LIMIT = 20


class DrillConflict(Exception):
    """已有未终结轮次。"""


@dataclass
class RoundRecord:
    round_id: str
    target_service: str
    target_token: str
    ttl_seconds: float
    deadline_mono: float
    status: str = ARMED
    release_mode: str | None = None          # health | 503
    exit_reason: str | None = None
    created_at: float = field(default_factory=time.time)
    held_at: float | None = None
    finished_at: float | None = None
    probe_count: int = 0
    last_probe_seq: int | None = None
    last_probe_at: float | None = None
    event: asyncio.Event = field(default_factory=asyncio.Event)

    def snapshot(self) -> dict:
        now_m = time.monotonic()
        return {
            "round_id": self.round_id,
            "target_service": self.target_service,
            "target_token": self.target_token,
            "ttl_seconds": self.ttl_seconds,
            "status": self.status,
            "active": self.status in ACTIVE_STATES,
            "phase": self.status,
            "release_mode": self.release_mode,
            "exit_reason": self.exit_reason,
            "created_at": self.created_at,
            "held_at": self.held_at,
            "finished_at": self.finished_at,
            "remaining_seconds": (
                round(max(0.0, self.deadline_mono - now_m), 2)
                if self.status in ACTIVE_STATES else 0.0
            ),
            "held_seconds": (
                round(now_m - self.held_at, 2)
                if self.status == HELD and self.held_at is not None else None
            ),
            "probe": {
                "received": self.probe_count > 0,
                "count": self.probe_count,
                "last_seq": self.last_probe_seq,
                "last_at": self.last_probe_at,
            },
        }


class DrillManager:
    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._active: RoundRecord | None = None
        self._history: dict[str, RoundRecord] = {}

    # ---------- 内部工具（调用方持锁） ----------
    def _expire_if_due_locked(self, r: RoundRecord) -> bool:
        if r.status in ACTIVE_STATES and time.monotonic() >= r.deadline_mono:
            self._finish_locked(r, EXPIRED)
            return True
        return False

    def _finish_locked(self, r: RoundRecord, status: str, **kw) -> None:
        if r.status not in ACTIVE_STATES:
            return
        r.status = status
        r.finished_at = time.time()
        for k, v in kw.items():
            setattr(r, k, v)
        r.event.set()
        if self._active is r:
            self._active = None
        self._history[r.round_id] = r
        # 有界历史，按终结时间淘汰最旧的
        if len(self._history) > HISTORY_LIMIT:
            oldest = min(self._history, key=lambda rid: self._history[rid].finished_at or 0)
            self._history.pop(oldest, None)

    # ---------- 演练编排 ----------
    async def arm(
        self, round_id: str, service: str, token: str, ttl_seconds: float
    ) -> RoundRecord:
        async with self._lock:
            if self._active is not None:
                self._expire_if_due_locked(self._active)
            if self._active is not None:
                raise DrillConflict(
                    f"drill {self._active.round_id} still {self._active.status}"
                )
            r = RoundRecord(
                round_id=round_id,
                target_service=service,
                target_token=token,
                ttl_seconds=ttl_seconds,
                deadline_mono=time.monotonic() + ttl_seconds,
            )
            self._active = r
            return r

    async def release(self, round_id: str, mode: str) -> tuple[bool, RoundRecord]:
        """放行扣住的探活。mode=health 按依赖当前健康状态；mode=503 强制 503。

        幂等：轮次已终结时返回 (False, 记录)，不产生任何副作用。
        """
        async with self._lock:
            r = self._get_locked(round_id)
            if r is None:
                raise KeyError(round_id)
            self._expire_if_due_locked(r)
            if r.status not in ACTIVE_STATES:
                return False, r
            status = RELEASED if mode == "health" else FORCE_503
            self._finish_locked(r, status, release_mode=mode)
            return True, r

    async def abort(self, round_id: str, reason: str) -> tuple[bool, RoundRecord]:
        """监管器确认原实例退出后调用：中止等待中的探活。"""
        async with self._lock:
            r = self._get_locked(round_id)
            if r is None:
                raise KeyError(round_id)
            self._expire_if_due_locked(r)
            if r.status not in ACTIVE_STATES:
                return False, r
            self._finish_locked(r, INSTANCE_EXITED, exit_reason=reason)
            return True, r

    def _get_locked(self, round_id: str) -> RoundRecord | None:
        if self._active is not None and self._active.round_id == round_id:
            return self._active
        return self._history.get(round_id)

    async def get(self, round_id: str) -> RoundRecord | None:
        async with self._lock:
            r = self._get_locked(round_id)
            if r is not None:
                self._expire_if_due_locked(r)
            return r

    async def handle_health(
        self, service: str, token: str, probe_seq: int | None
    ) -> str | None:
        """处理一次采集实例探活。

        返回终结状态字符串表示该请求被演练拦截并已决断；返回 None 表示直通
        （不属于任何活动轮次的目标实例）。
        """
        async with self._lock:
            r = self._active
            if r is None or r.target_token != token or r.target_service != service:
                return None
            self._expire_if_due_locked(r)
            if r.status not in ACTIVE_STATES:
                return None
            if r.status == ARMED:
                r.status = HELD
                r.held_at = time.time()
            r.probe_count += 1
            r.last_probe_seq = probe_seq
            r.last_probe_at = time.time()
            event = r.event
            deadline = r.deadline_mono

        # 锁外等待：放行 / abort / 到期都能立即获取锁完成首态迁移
        try:
            await asyncio.wait_for(
                event.wait(), timeout=max(0.0, deadline - time.monotonic())
            )
        except asyncio.TimeoutError:
            async with self._lock:
                self._expire_if_due_locked(r)

        final = await self.get(r.round_id)
        return final.status if final is not None else EXPIRED

    async def snapshot(self, round_id: str | None = None) -> dict | list[dict]:
        async with self._lock:
            if self._active is not None:
                self._expire_if_due_locked(self._active)
            if round_id is not None:
                r = self._get_locked(round_id)
                return r.snapshot() if r is not None else None
            items = []
            if self._active is not None:
                items.append(self._active.snapshot())
            items.extend(
                r.snapshot()
                for r in sorted(
                    self._history.values(),
                    key=lambda x: x.finished_at or 0,
                    reverse=True,
                )
            )
            return items


def new_round_id() -> str:
    return uuid.uuid4().hex
