#!/usr/bin/env python3
"""演练（drill）端到端测试。

覆盖：
  1. 定向扣住 + 按依赖当时健康状态放行（health 模式）
  2. 强制 503 模式
  3. 同一时间只允许一轮（冲突 409）
  4. TTL 到期：到期仍扣住的探活按失败处理；重复/迟到放行不影响后续探活
  5. 原实例退出：监管器确认后轮次中止，后续重启的新实例探活直通
  6. 只扣"下一次"探活，其他实例与后续探活照常；独立服务不能作为目标

用法: python3 scripts/drill_test.py [base_url]   默认 http://127.0.0.1:8000
前置: 监管器与依赖已启动，三进程就绪、组状态 normal。
"""
import json
import sys
import time
import urllib.error
import urllib.request

BASE = (sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000").rstrip("/")
T0 = time.time()
FAILURES = []


def ts():
    return f"{time.time() - T0:6.1f}s"


def log(msg):
    print(f"[{ts()}] {msg}", flush=True)


def api(method, path, body=None, base=BASE):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        base + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, json.loads(r.read().decode() or "{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode() or "{}")


def wait_for(desc, cond, timeout=30, interval=0.4):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        _, last = api("GET", "/status")
        try:
            if cond(last):
                return last
        except (KeyError, TypeError):
            pass
        time.sleep(interval)
    raise AssertionError(f"TIMEOUT: {desc}; last={json.dumps(last)[:400]}")


def check(desc, ok):
    log(("PASS: " if ok else "FAIL: ") + desc)
    if not ok:
        FAILURES.append(desc)


def pick_target():
    _, st = api("GET", "/status")
    svc = st["services"]["collector-a"]
    return "collector-a", svc["token"]


def round_body(st):
    d = st["drill"]
    return d["round_id"] if d else None


def wait_round(rid, predicate, timeout=30):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        code, last = api("GET", f"/drills/{rid}")
        if code == 200 and predicate(last):
            return last
        time.sleep(0.4)
    raise AssertionError(f"round {rid} wait timeout; last={json.dumps(last)[:400]}")


# ---------------- 场景 1：health 模式定向放行 ----------------
log("=== 1) 定向扣住 collector-a 的下一次探活，按健康状态放行 ===")
name, token = pick_target()
check("目标实例已就绪运行", bool(token))
t_arm = time.time()
code, body = api("POST", "/drills", {"service": name, "ttl_seconds": 20})
check("布防返回 201", code == 201)
rid = body["round_id"]
check("轮次记录了目标实例令牌", body["target_token"] == token)
check("初始状态 armed", body["status"] == "armed")

# /status 能看到活动轮次
_, st = api("GET", "/status")
check("/status 展示活动演练", st["drill"] and st["drill"]["round_id"] == rid)

# 等采集进程下一次探活（RECHECK=2s）被扣住
held = wait_round(rid, lambda r: r["status"] == "held")
log(f"探活已扣住（arm 后 {time.time()-t_arm:.1f}s），依赖侧={held.get('dependency_side')}")
check("状态迁移到 held", held["status"] == "held")
check("依赖侧确认已收到 1 次探活",
      held["dependency_side"] and held["dependency_side"]["probe"]["count"] == 1)
check("目标实例仍然存活", held["target_instance_alive"] is True)

# 另一实例 collector-b 此时探活照常（直通）——通过依赖侧历史无法直接证明，
# 用一个无标识请求验证依赖服务本身正常响应
code, dep = api("GET", "/health", base="http://127.0.0.1:9000")
check("其他请求直通（依赖 /health 仍 200）", code == 200)

# 放行（health 模式；依赖当前健康 → 本次探活应得到 200）
code, rel = api("POST", f"/drills/{rid}/release", {"mode": "health"})
check("放行返回 changed=true", code == 200 and rel["changed"] is True)
check("轮次终结为 released", rel["drill"]["status"] == "released")

fin = wait_round(rid, lambda r: not r["active"])
check("放行后轮次不再活动", fin["status"] == "released")

# 采集进程不应退出：它那次探活拿到的是 200
time.sleep(3)
_, st = api("GET", "/status")
svc = st["services"][name]
check("放行(健康)后原实例未退出、令牌不变",
      svc["running"] and svc["ready"] and svc["token"] == token)

# 重复/迟到放行：无副作用
code, rel2 = api("POST", f"/drills/{rid}/release", {"mode": "503"})
check("迟到放行 changed=false 且状态不变",
      rel2["changed"] is False and rel2["drill"]["status"] == "released")

# 后续探活直通：再观察一个探活周期，实例依然稳定
time.sleep(3)
_, st = api("GET", "/status")
check("后续探活不受影响（实例持续运行）",
      st["services"][name]["running"] and st["services"][name]["token"] == token)

# ---------------- 场景 2：强制 503 ----------------
log("=== 2) 新一轮：强制本次探活只收到 503 ===")
name, token = pick_target()
code, body = api("POST", "/drills", {"service": name, "ttl_seconds": 20})
check("第二轮布防 201", code == 201)
rid2 = body["round_id"]
wait_round(rid2, lambda r: r["status"] == "held")
log("第二次探活已扣住")
code, rel = api("POST", f"/drills/{rid2}/release", {"mode": "503"})
check("503 放行 changed=true", code == 200 and rel["changed"] is True)
fin = wait_round(rid2, lambda r: not r["active"])
check("轮次终结为 force_503", fin["status"] == "force_503")

# 采集进程那次探活拿到 503 → 运行期依赖失联 → 退出；监管器重启新实例
deadline = time.time() + 25
restarted = False
while time.time() < deadline:
    _, st = api("GET", "/status")
    svc = st["services"][name]
    if svc["running"] and svc["ready"] and svc["token"] != token:
        restarted = True
        break
    time.sleep(0.5)
check("503 后原实例退出并被新实例取代", restarted)
_, st = api("GET", "/status")
check("新实例最终就绪、组恢复 normal",
      st["services"][name]["ready"] and st["group"]["mode"] == "normal")

# ---------------- 场景 3：同一时间只跑一轮 ----------------
log("=== 3) 并发约束：活动轮次期间再次布防被拒 ===")
code, body = api("POST", "/drills", {"service": "collector-b", "ttl_seconds": 15})
rid3 = body["round_id"]
check("第三轮布防成功", code == 201)
code, body = api("POST", "/drills", {"service": "collector-a", "ttl_seconds": 15})
check("活动轮次期间再布防 → 409", code == 409)
check("409 响应指明活动轮次", body.get("active") == rid3)
# 独立服务不能作为目标（等当前轮次结束后验证）
api("POST", f"/drills/{rid3}/release", {"mode": "health"})
wait_round(rid3, lambda r: not r["active"])
code, body = api("POST", "/drills", {"service": "collector-c", "ttl_seconds": 15})
check("独立服务 collector-c 不能作为演练目标(400)", code == 400)
code, body = api("POST", "/drills", {"service": "collector-x", "ttl_seconds": 15})
check("未知服务 → 404", code == 404)

# ---------------- 场景 4：TTL 到期 + 迟到放行 ----------------
log("=== 4) TTL 到期：到期仍扣住的探活按失败处理 ===")
name, token4 = pick_target()
t_arm = time.time()
code, body = api("POST", "/drills", {"service": name, "ttl_seconds": 4})
rid4 = body["round_id"]
check("短 TTL 轮次布防", code == 201)
held4 = wait_round(rid4, lambda r: r["status"] == "held")
log(f"探活已扣住（arm 后 {time.time()-t_arm:.1f}s），等待 TTL 到期（不主动放行）")
fin = wait_round(rid4, lambda r: not r["active"], timeout=15)
check("到期终结为 expired", fin["status"] == "expired")
# TTL 自布防起算（不是自 held 起算），允许轮询/网络 1s 误差
arm_to_finish = time.time() - t_arm
check("到期耗时约等于 TTL（自布防起算）", 3.8 <= arm_to_finish <= 6.0)
log(f"arm→终结 {arm_to_finish:.1f}s（TTL=4s，探活在 arm 后约 1s 到达）")
# 迟到放行不得改变结果、不得影响后续探活
code, rel = api("POST", f"/drills/{rid4}/release", {"mode": "health"})
check("到期后的迟到放行 changed=false", rel["changed"] is False)
check("结果仍为 expired", rel["drill"]["status"] == "expired")

# 到期的探活按失败处理 → 原实例退出并重启
deadline = time.time() + 25
ok = False
while time.time() < deadline:
    _, st = api("GET", "/status")
    svc = st["services"][name]
    if svc["running"] and svc["ready"] and svc["token"] != token4:
        ok = True
        break
    time.sleep(0.5)
check("expired 后原实例退出、新实例重启就绪", ok)
# 新一轮可以正常开启（上一轮已终结）
code, body = api("POST", "/drills", {"service": "collector-b", "ttl_seconds": 10})
check("上一轮终结后可开启新一轮", code == 201)
rid5 = body["round_id"]
api("POST", f"/drills/{rid5}/release", {"mode": "health"})
wait_round(rid5, lambda r: not r["active"])

# ---------------- 场景 5：原实例退出（监管器确认 → 中止） ----------------
log("=== 5) 原实例退出：监管器确认后轮次中止 ===")
name, token5 = pick_target()
code, body = api("POST", "/drills", {"service": name, "ttl_seconds": 25})
rid6 = body["round_id"]
check("第六轮布防", code == 201)
wait_round(rid6, lambda r: r["status"] == "held")
log("探活已扣住；模拟原实例崩溃（/kill）")
code, _ = api("POST", f"/services/{name}/kill")
check("kill 接口成功", code == 200)
fin = wait_round(rid6, lambda r: not r["active"], timeout=15)
check("轮次终结为 instance_exited", fin["status"] == "instance_exited")
check("退出原因已记录", bool(fin.get("exit_reason")))
# 新实例起来后，其探活直通、不再被旧轮次影响
deadline = time.time() + 25
ok = False
while time.time() < deadline:
    _, st = api("GET", "/status")
    svc = st["services"][name]
    if svc["running"] and svc["ready"] and svc["token"] != token5:
        ok = True
        break
    time.sleep(0.5)
check("新实例重启就绪，且不受已终结旧轮次影响", ok)
time.sleep(3)
_, st = api("GET", "/status")
check("新实例持续稳定（探活直通）",
      st["services"][name]["running"] and st["services"][name]["ready"])

# ---------------- 轮次列表 ----------------
log("=== 6) 按轮次查询：列表与未知轮次 ===")
code, listing = api("GET", "/drills")
ids = [r["round_id"] for r in listing["rounds"]]
check("列表包含本轮测试创建的全部轮次",
      all(x in ids for x in (rid, rid2, rid3, rid4, rid5, rid6)))
check("当前无活动轮次", listing["active_round"] is None)
code, _ = api("GET", "/drills/nonexistent")
check("未知轮次 → 404", code == 404)

# ---------------- 终态 ----------------
log("=== 7) 终态：三进程就绪、组 normal、依赖健康 ===")
_, st = api("GET", "/status")
check("三进程全部就绪", all(st["services"][n]["ready"]
      for n in ("collector-a", "collector-b", "collector-c")))
check("组状态 normal", st["group"]["mode"] == "normal")
check("依赖健康", st["dependency"]["healthy"] is True)

print()
if FAILURES:
    print(f"DRILL TEST RESULT: FAIL ({len(FAILURES)} 项)")
    for f in FAILURES:
        print(f"  - {f}")
    sys.exit(1)
print(f"DRILL TEST RESULT: PASS (总耗时 {time.time()-T0:.0f}s)")
