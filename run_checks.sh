#!/usr/bin/env bash
# 交付核验一键脚本：
#   1) 运行完整 pytest 套件（70 项：协议/穷举劈分/跨边界/坏校验/续接/放行台/CLI 指标）
#   2) 运行 aircargo acceptance：功能等价 + 三万二千段负载 + 计时 + 36MiB RSS
#      + 首预览字节数 + 续读重扫字节，写出 acceptance_report.json
#   3) 用一份真实 ACM/1 舱单做 stdin -> JSONL 黑盒冒烟
# 任一环节失败立即非零退出。
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

PYTHON="${PYTHON:-python3}"
echo "== 使用解释器: $($PYTHON -c 'import sys; print(sys.version.split()[0], sys.executable)')"

echo
echo "== [1/3] pytest 全套自测 =="
$PYTHON -m pytest tests/ -q "$@"

echo
echo "== [2/3] 端到端验收（生成 acceptance_report.json） =="
$PYTHON -m aircargo.cli acceptance --out "$SCRIPT_DIR/acceptance_report.json"

echo
echo "== [3/3] stdin 黑盒消费冒烟 =="
$PYTHON - <<'PY' | $PYTHON -m aircargo.cli consume >/tmp/aircargo_consume_smoke.jsonl 2>/tmp/aircargo_consume_smoke.err
from aircargo.protocol import Item, build_manifest_bytes
import sys
sys.stdout.buffer.write(build_manifest_bytes(
    "SMOKE-0001", "Z-A",
    [Item(1, "𪚥字钽粉-冒烟", "PREC", 120, 3), Item(2, "普通钢材", "GEN", 800, 1)],
))
PY
grep -q '"type":"manifest_verified"' /tmp/aircargo_consume_smoke.jsonl
grep -Eq '"verified_manifests"[: ]+1' /tmp/aircargo_consume_smoke.err
echo "stdin 消费冒烟通过：$(grep -c '"type"' /tmp/aircargo_consume_smoke.jsonl) 条事件"

echo
echo "全部核验通过 ✅  报告: $SCRIPT_DIR/acceptance_report.json"
