#!/usr/bin/env bash
# 演练（drill）API 手动演示：定向放行 + 原实例退出。
#
# 前置：docker compose up 已启动（监管器 :8000，依赖 :9000），三进程就绪。
# 用法：bash scripts/drill_demo.sh
#
# 依赖：curl + jq（没有 jq 时可把 jq 换成 python3 -m json.tool）。
set -euo pipefail

BASE="${BASE:-http://localhost:8000}"
need() { command -v "$1" >/dev/null 2>&1 || { echo "缺少命令: $1"; exit 1; }; }
need curl; need jq

# 等待指定服务就绪（running + ready）。
# 可选第二个参数 exclude_token：等到令牌不同于它（用于等待崩溃/失败后的新实例）。
wait_ready() {
  local svc="$1" exclude="${2:-}"
  for _ in $(seq 1 60); do
    local s tok ready
    s="$(curl -s "$BASE/status" | jq -c ".services[\"$svc\"]")"
    ready="$(echo "$s" | jq -r .ready)"
    tok="$(echo "$s" | jq -r .token)"
    if [ "$ready" = "true" ] && [ "$tok" != "null" ] && [ "$tok" != "$exclude" ]; then
      echo "$tok"; return 0
    fi
    sleep 0.5
  done
  echo "等待 $svc 就绪超时" >&2; return 1
}

# 布防并等待轮次进入 held，回显轮次号到全局变量 RID
arm_and_hold() {
  local svc="$1" ttl="$2" arm
  arm="$(curl -s -X POST "$BASE/drills" -H 'Content-Type: application/json' \
    -d "{\"service\":\"$svc\",\"ttl_seconds\":$ttl}")"
  RID="$(echo "$arm" | jq -r .round_id)"
  if [ "$RID" = "null" ]; then
    echo "布防失败: $arm" >&2; return 1
  fi
  for _ in $(seq 1 40); do
    [ "$(curl -s "$BASE/drills/$RID" | jq -r .status)" = "held" ] && return 0
    sleep 0.5
  done
  echo "等待 $RID 进入 held 超时" >&2; return 1
}

echo "############ 0. 总览：用 /status 选取一个已就绪的组内进程 ############"
STATUS="$(curl -s "$BASE/status")"
TARGET="$(echo "$STATUS" | jq -r '.services["collector-a"]')"
echo "$STATUS" | jq '{group: .group.mode, drill: .drill,
  collector_a: {ready: .services["collector-a"].ready,
                token: .services["collector-a"].token,
                pid:   .services["collector-a"].pid}}'
TOKEN="$(echo "$STATUS" | jq -r '.services["collector-a"].token')"
echo "目标实例 collector-a 的就绪令牌（实例标识）= $TOKEN"
echo

echo "############ 1. 布防：扣住 collector-a 的下一次真实探活，时限 20s ############"
arm_and_hold collector-a 20
ARM="$(curl -s "$BASE/drills/$RID")"
echo "轮次号 = $RID，已进入 held："
echo "$ARM" | jq '{round_id, status, target_service, ttl_seconds,
  probe_count: .dependency_side.probe.count, target_instance_alive}'
echo "（此时 collector-b 的探活、监管器自身的依赖检查都照常，只有这一个实例被卡住）"
echo

echo "############ 2. 定向放行（按依赖当时健康状态，mode=health）############"
echo "当前依赖健康状态：$(curl -s "$BASE/dependency/state")"
curl -s -X POST "$BASE/drills/$RID/release" -H 'Content-Type: application/json' \
  -d '{"mode":"health"}' | jq '{changed, status: .drill.status, mode: .drill.release_mode}'
echo "放行后等 3s，确认原实例仍存活（健康依赖下它那次探活拿到 200）："
sleep 3
curl -s "$BASE/status" | jq '.services["collector-a"] |
  {running, ready, token_still_same: (.token == "'"$TOKEN"'")}'
echo

echo "############ 3. 再来一轮，演示『只让这次探活收到 503』(mode=503) ############"
PREV_TOKEN="$TOKEN"   # step 1 那一轮的实例令牌（force_503 后该实例会退出）
arm_and_hold collector-a 20
echo "第二轮 $RID 已 held，下发 503："
curl -s -X POST "$BASE/drills/$RID/release" -H 'Content-Type: application/json' \
  -d '{"mode":"503"}' | jq '{changed, status: .drill.status}'
echo

echo "############ 4. 演示『原实例退出』：新一轮 held 后让进程崩溃 ############"
# 等 force_503 触发的重启完成：必须是一个令牌不同于旧实例的、已就绪的新实例
OLD_TOKEN="$(wait_ready collector-a "$PREV_TOKEN")"
echo "新实例就绪，令牌 = $OLD_TOKEN（与旧实例 $PREV_TOKEN 不同）"
arm_and_hold collector-a 25
RID3="$RID"
echo "第三轮 $RID3 已 held；模拟原实例崩溃："
curl -s -X POST "$BASE/services/collector-a/kill" | jq .
for _ in $(seq 1 30); do
  R="$(curl -s "$BASE/drills/$RID3")"
  [ "$(echo "$R" | jq -r .active)" = "false" ] && break
  sleep 0.5
done
echo "监管器确认原实例退出后的轮次结果："
echo "$R" | jq '{status, exit_reason, target_instance_alive}'
echo "等待新实例重启就绪（令牌会变化，说明是全新实例，且不受旧轮次影响）："
for _ in $(seq 1 40); do
  S="$(curl -s "$BASE/status" | jq -c '.services["collector-a"]')"
  NEW_TOKEN="$(echo "$S" | jq -r .token)"
  READY="$(echo "$S" | jq -r .ready)"
  if [ "$READY" = "true" ] && [ "$NEW_TOKEN" != "$OLD_TOKEN" ] && [ "$NEW_TOKEN" != "null" ]; then
    echo "$S" | jq '{running, ready, pid, new_token: .token}'
    break
  fi
  sleep 0.5
done
echo

echo "############ 5. 轮次列表（重复/迟到的放行不会改变任何已终结轮次）############"
curl -s "$BASE/drills" | jq '{active_round, rounds: [.rounds[] |
  {round_id: (.round_id[0:8]+"..."), status, target_service, release_mode, exit_reason}]}'
echo
echo "演示完成。"
