#!/usr/bin/env python3
"""根级便捷入口：等价于 `python -m aircargo.cli`（默认子命令 acceptance）。

用法：
    python main.py                 # 跑完整验收并写 acceptance_report.json
    python main.py demo            # 中文情景演示
    python main.py bench           # 负载矩阵 JSON
    python main.py consume         # 从 stdin 消费 ACM/1 字节流
    python main.py --help
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from aircargo.cli import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
