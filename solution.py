#!/usr/bin/env python3
"""solution.py —— 本任务交付物的根级入口与统一 API 门面。

无论验收方是 ``import solution``、``python solution.py`` 还是
``python -m aircargo.cli acceptance``，都指向同一套实现：

* 流消费器：:class:`aircargo.consumer.ManifestConsumer`
* 放行账：:class:`aircargo.ledger.ReleaseLedger`
* 放行台：:class:`aircargo.desk.ReleaseDesk`
* 端到端验收：:func:`aircargo.benchmark.run_acceptance`

直接运行 ``python solution.py`` 等价于 ``python -m aircargo.cli acceptance``，
会跑全部等价性/放行台场景与三万二千段负载、计时、RSS、重扫字节指标，
并在当前目录写出 ``acceptance_report.json``；全部指标通过时退出码 0。
"""

from __future__ import annotations

import sys
from pathlib import Path

# 允许从任意工作目录直接 `python /workspace/solution.py`。
sys.path.insert(0, str(Path(__file__).resolve().parent))

from aircargo.consumer import (  # noqa: E402
    COMPACT_ITEMS,
    OFFSET_DIGEST,
    ManifestConsumer,
    OffsetMarker,
    first_preview_offset,
    preview_before_tail,
    trace_digest,
)
from aircargo.desk import (  # noqa: E402
    DETAINED,
    ISSUED,
    REJECTED_CAPACITY,
    REJECTED_EMBARGO,
    REJECTED_MANIFEST,
    EmbargoTable,
    ManifestRegistry,
    ReleaseDesk,
    ReleaseSlip,
    Shipment,
    ZoneCapacityTable,
)
from aircargo.ledger import ConfirmedManifest, ReleaseLedger  # noqa: E402
from aircargo.pipeline import (  # noqa: E402
    run_stream,
    simulate_break_resume,
)
from aircargo.protocol import (  # noqa: E402
    RECORD_DELIM,
    Item,
    build_manifest_bytes,
    direct_parse,
    generate_corpus,
    split_into_n,
)

__all__ = [
    "ManifestConsumer", "OffsetMarker", "trace_digest",
    "first_preview_offset", "preview_before_tail",
    "COMPACT_ITEMS", "OFFSET_DIGEST",
    "ReleaseLedger", "ConfirmedManifest",
    "ReleaseDesk", "ReleaseSlip", "Shipment",
    "EmbargoTable", "ZoneCapacityTable", "ManifestRegistry",
    "ISSUED", "DETAINED", "REJECTED_EMBARGO", "REJECTED_CAPACITY",
    "REJECTED_MANIFEST",
    "run_stream", "simulate_break_resume",
    "RECORD_DELIM", "Item", "build_manifest_bytes", "direct_parse",
    "generate_corpus", "split_into_n", "main",
]


def main(argv: list[str] | None = None) -> int:
    from aircargo.cli import main as cli_main
    if argv is None:
        argv = sys.argv[1:]
    # 允许 `python solution.py --no-load ...` 之类的参数直接透传；
    # 若调用方未给子命令，默认跑 acceptance。
    if not argv or argv[0] not in {
        "acceptance", "bench", "isolated", "consume", "demo", "--version", "-h", "--help"
    }:
        argv = ["acceptance", *argv]
    return cli_main(argv)


if __name__ == "__main__":
    raise SystemExit(main())
