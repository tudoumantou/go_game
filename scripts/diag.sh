#!/usr/bin/env bash
# diag.sh —— 一键抓取某个服务实例的诊断现场
#
# 用法：
#   ./scripts/diag.sh <metrics地址> [服务名] [CPU采样秒数]
#   ./scripts/diag.sh 127.0.0.1:9102 game 30
#
# 输出：diagnostics/<服务名>-<时间戳>/ 目录，内含：
#   meta.txt            抓取值、时间、目标地址、pprof 是否可达
#   metrics.txt         /metrics 快照（Go/process/业务指标）
#   goroutine.txt       goroutine 全量栈（debug=2）——排查泄漏/死锁
#   heap                堆快照（pprof 二进制）——go tool pprof heap 分析
#   profile             CPU 采样（pprof 二进制）——go tool pprof profile 分析
#   mutex               锁竞争快照（仅 pprof 开启且采样率>0 时有数据）
#   block               阻塞快照（channel/锁等待）
#   READ_ME.txt         每个文件的分析方法与常用命令
#
# 前置条件：目标进程必须打开了 pprof（PPROF_ENABLE=1 或配置 pprof_enable:
# true）。未打开时脚本仍会抓 /metrics 与 /healthz，但 profile 类文件会
# 缺失或为 404 页面——脚本会明确提示，不会静默产出无用文件。
set -euo pipefail
cd "$(dirname "$0")/.."

ADDR="${1:-}"
SERVICE="${2:-service}"
SECONDS_ARG="${3:-30}"
BASE="diagnostics"
OUT="$BASE/${SERVICE}-$(date +%Y%m%d-%H%M%S)"

if [[ -z "$ADDR" ]]; then
  echo "用法: $0 <metrics地址[:端口]> [服务名] [CPU采样秒数]" >&2
  echo "示例: $0 127.0.0.1:9102 game 30" >&2
  exit 1
fi
if ! command -v curl >/dev/null 2>&1; then
  echo "需要 curl，但未安装。" >&2
  exit 1
fi
if ! [[ "$SECONDS_ARG" =~ ^[0-9]+$ ]] || [[ "$SECONDS_ARG" -lt 1 ]]; then
  echo "CPU 采样秒数必须是正整数。" >&2
  exit 1
fi

mkdir -p "$OUT"
URL="http://$ADDR"

{
  echo "captured_at: $(date -Is)"
  echo "target: $URL"
  echo "service: $SERVICE"
  echo "cpu_profile_seconds: $SECONDS_ARG"
  echo "host: $(hostname)"
} > "$OUT/meta.txt"

# 先探活：不可达就别抓一堆空文件。
if ! curl -fsS --max-time 3 "$URL/healthz" > "$OUT/healthz.txt" 2>/dev/null; then
  echo "错误: $URL/healthz 不可达，确认地址与服务存活。" >&2
  exit 1
fi

echo "==> 抓 /metrics"
curl -fsS --max-time 10 "$URL/metrics" -o "$OUT/metrics.txt" || echo "(metrics 抓取失败)" >&2

echo "==> 探测 pprof 是否开启"
if curl -fsS --max-time 3 -o /dev/null "$URL/debug/pprof/"; then
  echo "pprof: enabled" >> "$OUT/meta.txt"

  echo "==> 抓 goroutine 全量栈（debug=2）"
  curl -fsS --max-time 15 "$URL/debug/pprof/goroutine?debug=2" -o "$OUT/goroutine.txt"

  echo "==> 抓 heap（堆快照）"
  curl -fsS --max-time 15 "$URL/debug/pprof/heap" -o "$OUT/heap"

  echo "==> 抓 mutex / block（锁竞争与阻塞）"
  curl -fsS --max-time 15 "$URL/debug/pprof/mutex" -o "$OUT/mutex" || true
  curl -fsS --max-time 15 "$URL/debug/pprof/block" -o "$OUT/block" || true

  echo "==> 抓 CPU profile（${SECONDS_ARG}s，期间保持服务运行）"
  curl -fsS --max-time $((SECONDS_ARG + 15)) \
    "$URL/debug/pprof/profile?seconds=${SECONDS_ARG}" -o "$OUT/profile"
else
  echo "pprof: DISABLED" >> "$OUT/meta.txt"
  echo "警告: pprof 未开启，跳过 profile 抓取。" >&2
  echo "  排障时重启进程并带 PPROF_ENABLE=1，或配置 metrics.pprof_enable: true。" >&2
fi

cat > "$OUT/READ_ME.txt" <<'README'
诊断现场文件说明（在诊断目录下执行 go tool pprof）
====================================================

meta.txt        抓取时间、目标、采样时长、pprof 开关状态
healthz.txt     探活结果
metrics.txt     Prometheus 指标快照
  - 关注 go_goroutines（goroutine 数是否单调涨 = 泄漏）
  - go_memstats_heap_inuse_bytes / process_resident_memory_bytes（内存涨）
  - process_cpu_seconds_total（CPU 增速）
  - gs_* 业务指标（ actor_mailbox_depth 涨 = 处理跟不上）

goroutine.txt   goroutine 全量调用栈（文本）
  - 搜大量重复的相同栈：哪种 goroutine 堆积最多
  - 关注 chan receive / select / semacquire：卡在哪把锁或 channel

heap            堆快照（protobuf 二进制）
  go tool pprof -top heap
  go tool pprof -http=:0 heap          # 浏览器火焰图
  go tool pprof -alloc_space heap      # 累计分配（找分配热点）
  go tool pprof -inuse_space heap      # 当前存活（找内存占用）

profile         CPU 采样（protobuf 二进制）
  go tool pprof -top profile
  go tool pprof -http=:0 profile

mutex           锁竞争快照（仅在 pprof 开启且 mutex_profile_fraction>0 时有数据）
  go tool pprof -top mutex
  - 空文件 = 采样率没开或没有竞争；排查时确认 PPROF_ENABLE=1

block           阻塞快照（仅在 pprof 开启且 block_profile_rate>0 时有数据）
  go tool pprof -top block
  - 看哪些 goroutine 在等 channel / 锁

对比法（定位"有没有变严重"）：隔一段时间抓两次同名文件，用 pprof 的 diff：
  go tool pprof -top -base=<第一次>/heap <第二次>/heap
README

echo ""
echo "现场已抓取到: $OUT"
echo "分析入口: cd $OUT && go tool pprof -top profile"
