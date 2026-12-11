"""aircargo —— 抗字节劈分的航空货运舱单流消费器与口岸放行台。

公开入口（稳定 API）：

协议与语料
    :func:`aircargo.protocol.build_manifest_bytes`
    :func:`aircargo.protocol.generate_corpus`
    :func:`aircargo.protocol.direct_parse`
    :data:`aircargo.protocol.RECORD_DELIM`

流消费
    :class:`aircargo.consumer.ManifestConsumer`
    :class:`aircargo.consumer.OffsetMarker`
    :func:`aircargo.consumer.trace_digest`
    :func:`aircargo.consumer.first_preview_offset`
    :func:`aircargo.consumer.preview_before_tail`

账与放行台
    :class:`aircargo.ledger.ReleaseLedger`
    :class:`aircargo.desk.ReleaseDesk`
    :class:`aircargo.desk.EmbargoTable`
    :class:`aircargo.desk.ZoneCapacityTable`
    :class:`aircargo.desk.ManifestRegistry`
    :class:`aircargo.desk.ReleaseSlip`
    :class:`aircargo.desk.Shipment`

流水线 / 验收
    :func:`aircargo.pipeline.run_stream`
    :func:`aircargo.pipeline.release_ledger`
    :func:`aircargo.pipeline.simulate_break_resume`
    :mod:`aircargo.benchmark`
    :mod:`aircargo.cli` （``python -m aircargo``）
"""

from .consumer import (
    COMPACT_ITEMS,
    OFFSET_DIGEST,
    ManifestConsumer,
    OffsetMarker,
    RejectedManifest,
    first_preview_offset,
    preview_before_tail,
    trace_digest,
)
from .desk import (
    DETAINED,
    ISSUED,
    READY_TO_ISSUE,
    REJECTED_CAPACITY,
    REJECTED_EMBARGO,
    REJECTED_MANIFEST,
    REJECTED_ZONE,
    Decision,
    EmbargoTable,
    ManifestRegistry,
    ReleaseDesk,
    ReleaseSlip,
    Shipment,
    ZoneCapacityTable,
)
from .ledger import ConfirmedManifest, ReleaseLedger
from .pipeline import (
    ResumeOutcome,
    StreamRun,
    release_ledger,
    run_stream,
    simulate_break_resume,
)
from .protocol import (
    CATEGORY_LABELS,
    PROTOCOL_NAME,
    RECORD_DELIM,
    Item,
    ManifestDoc,
    build_manifest_bytes,
    direct_parse,
    generate_corpus,
    split_into_n,
)

__version__ = "1.0.0"

__all__ = [
    # protocol
    "PROTOCOL_NAME",
    "RECORD_DELIM",
    "CATEGORY_LABELS",
    "Item",
    "ManifestDoc",
    "build_manifest_bytes",
    "direct_parse",
    "generate_corpus",
    "split_into_n",
    # consumer
    "ManifestConsumer",
    "OffsetMarker",
    "RejectedManifest",
    "COMPACT_ITEMS",
    "OFFSET_DIGEST",
    "trace_digest",
    "first_preview_offset",
    "preview_before_tail",
    # ledger
    "ReleaseLedger",
    "ConfirmedManifest",
    # desk
    "ReleaseDesk",
    "EmbargoTable",
    "ZoneCapacityTable",
    "ManifestRegistry",
    "ReleaseSlip",
    "Shipment",
    "Decision",
    "ISSUED",
    "READY_TO_ISSUE",
    "DETAINED",
    "REJECTED_EMBARGO",
    "REJECTED_CAPACITY",
    "REJECTED_MANIFEST",
    "REJECTED_ZONE",
    # pipeline
    "run_stream",
    "StreamRun",
    "release_ledger",
    "simulate_break_resume",
    "ResumeOutcome",
    "__version__",
]
