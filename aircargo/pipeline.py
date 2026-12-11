"""把消费器、放行账、验闭状态表与放行台串成“口岸货运舱单放行台”流水线。

另含验收用的喂流工具与断点续接模拟：

* :func:`run_stream` —— 用任意分片器把一条字节流跑完，收集事件指纹；
* :func:`simulate_break_resume` —— 在指定偏移制造断链，旧消费器留下偏移
  标记，新消费器凭标记从被打断舱单的 HEAD 起重扫续读，共享同一本账，
  并精确统计续读重扫字节、漏项与重复记账。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Iterable, Sequence

from .consumer import (
    COMPACT_ITEMS,
    OFFSET_DIGEST,
    ManifestConsumer,
    OffsetMarker,
    trace_digest,
)
from .desk import (
    EmbargoTable,
    ManifestRegistry,
    ReleaseDesk,
    Shipment,
    ZoneCapacityTable,
)
from .ledger import ConfirmedManifest, ReleaseLedger
from .protocol import Item


# --------------------------------------------------------------------------- #
# 喂流工具
# --------------------------------------------------------------------------- #

def feed_chunks(consumer: ManifestConsumer, chunks: Iterable[bytes]) -> list[dict]:
    events: list[dict] = []
    for chunk in chunks:
        events.extend(consumer.feed(chunk))
    events.extend(consumer.finish())
    return events


def run_stream(
    data: bytes,
    chunks: Sequence[bytes] | Iterable[bytes] | None = None,
    *,
    strategy: str = COMPACT_ITEMS,
    ledger: ReleaseLedger | None = None,
    registry: ManifestRegistry | None = None,
    collect_events: bool = True,
    rescan_data: bytes | None = None,
) -> "StreamRun":
    """跑完整条流。``chunks`` 为 None 时整段一次喂入（全文直解路径）。

    验闭舱单会实时提交到 ``ledger``（若提供）并在 ``registry`` 登记为
    VERIFIED_CLOSED（若提供）。
    """
    ledger = ledger if ledger is not None else ReleaseLedger()
    registry = registry if registry is not None else ManifestRegistry()

    def on_verified(cm: ConfirmedManifest) -> None:
        ledger.commit(cm)
        registry.register_verified(cm.manifest_id)

    provider_data = rescan_data if rescan_data is not None else data
    consumer = ManifestConsumer(
        strategy=strategy,
        on_verified=on_verified,
        rescan_provider=(lambda s, e: provider_data[s:e]) if strategy == OFFSET_DIGEST else None,
    )

    if chunks is None:
        chunks = [data]
    events = feed_chunks(consumer, chunks)

    return StreamRun(
        data_len=len(data),
        events=events if collect_events else [],
        event_digest=trace_digest(events) if collect_events else "",
        consumer=consumer,
        ledger=ledger,
        registry=registry,
    )


@dataclass
class StreamRun:
    data_len: int
    events: list[dict]
    event_digest: str
    consumer: ManifestConsumer
    ledger: ReleaseLedger
    registry: ManifestRegistry

    @property
    def verified_ids(self) -> tuple[str, ...]:
        return self.ledger.manifest_ids()

    def semantic_items(self) -> set[tuple[str, int, str, int]]:
        """账上全部货项的规范化指纹集合：(mid, seq, name, weight)。"""
        out: set[tuple[str, int, str, int]] = set()
        for mid, item, _zone in self.ledger.all_items():
            out.add((mid, item.seq, item.name, item.weight_kg))
        return out


# --------------------------------------------------------------------------- #
# 放行台整账过台
# --------------------------------------------------------------------------- #

def release_ledger(
    ledger: ReleaseLedger,
    desk: ReleaseDesk,
    *,
    zone_override: Callable[[str, Item], str] | None = None,
    collect: bool = True,
):
    """把账上所有验闭货项逐票送放行台。

    ``collect=True``（默认）返回 Decision 列表；高容量压测传 ``False``
    时逐票释放、不保留决策对象，内存曲线更平。
    """
    decisions = [] if collect else None
    for mid, item, zone in ledger.all_items():
        target_zone = zone_override(mid, item) if zone_override else zone
        decision = desk.release(Shipment(mid, item, target_zone))
        if collect:
            decisions.append(decision)
    return decisions


def build_load_desk(
    *,
    embargo_codes: Sequence[str] = ("FWKS",),
    zone_capacity_kg: int = 10**12,
    retain_decisions: bool = False,
    track_latest: bool = False,
    slip_journal_path: str | None = None,
    retain_slip_objects: bool = True,
    keep_slip_index: bool = True,
) -> ReleaseDesk:
    """压测用放行台：禁运烟花爆竹，各仓吨位给足（库容路径在专项测试覆盖）。

    大容量连账时可传 ``slip_journal_path`` 并置 ``retain_slip_objects=False``
    （必要时 ``keep_slip_index=False``）：每张凭条的完整快照 append-only
    落 JSONL，内存只留计数/索引。
    """
    embargo = EmbargoTable({code: f"压测禁运表：品目 {code} 禁运" for code in embargo_codes})
    capacity = ZoneCapacityTable({z: zone_capacity_kg for z in ("Z-A", "Z-B", "Z-C", "Z-D")})
    registry = ManifestRegistry()
    return ReleaseDesk(
        embargo,
        capacity,
        registry,
        retain_decisions=retain_decisions,
        track_latest=track_latest,
        slip_journal_path=slip_journal_path,
        retain_slip_objects=retain_slip_objects,
        keep_slip_index=keep_slip_index,
    )


# --------------------------------------------------------------------------- #
# 断点续接
# --------------------------------------------------------------------------- #

@dataclass
class ResumeOutcome:
    cut_offset: int
    marker: dict
    resume_offset: int
    overlap_bytes: int
    rescan_bytes_total: int
    fed_to_recovery: int
    reference_manifests: int
    resumed_manifests: int
    missing_keys: list[tuple]
    extra_keys: list[tuple]
    duplicate_commits: int
    ledger_matches: bool
    continuation_trace_matches: bool
    recovery_digest_matches_suffix: bool
    notes: dict = field(default_factory=dict)


def _item_key_set(ledger: ReleaseLedger) -> set[tuple[str, int, str, int]]:
    return {
        (mid, it.seq, it.name, it.weight_kg)
        for mid, it, _z in ledger.all_items()
    }


def simulate_break_resume(
    data: bytes,
    cut_offset: int,
    *,
    chunk_prefix: Sequence[bytes] | Iterable[bytes] | None = None,
    chunk_recovery: Sequence[bytes] | Iterable[bytes] | None = None,
    strategy: str = COMPACT_ITEMS,
    reference_run: StreamRun | None = None,
) -> ResumeOutcome:
    """模拟“断链 → 偏移标记 → 新消费器续读”。

    参数
    -----
    cut_offset: 断链发生的字节位置（旧消费器恰好收到 ``data[:cut_offset]``）。
    chunk_prefix/chunk_recovery: 两段各自的分片序列；默认整段。
    reference_run: 同一语料的全文直解运行（用于账与事件后缀对照）；
        不传则内部整段跑一次参考。
    """
    if not 0 <= cut_offset <= len(data):
        raise ValueError("cut_offset out of range")

    ref = reference_run or run_stream(data, [data], collect_events=True)
    ref_keys = _item_key_set(ref.ledger)
    ref_ids = set(ref.ledger.manifest_ids())

    # 共享同一本账与同一张验闭状态表——断链只换消费器/连接，账不丢。
    ledger = ReleaseLedger()
    registry = ManifestRegistry()

    def hook(reg: ManifestRegistry, led: ReleaseLedger) -> Callable[[ConfirmedManifest], None]:
        def _h(cm: ConfirmedManifest) -> None:
            led.commit(cm)
            reg.register_verified(cm.manifest_id)
        return _h

    # ---- 第一段：断链前的旧消费器 ----
    # 断链发生时流并未结束，因此只 feed 不 finish（残流状态留在标记里）。
    consumer_a = ManifestConsumer(
        strategy=strategy,
        on_verified=hook(registry, ledger),
        rescan_provider=(lambda s, e: data[s:e]) if strategy == OFFSET_DIGEST else None,
    )
    prefix_chunks = list(chunk_prefix) if chunk_prefix is not None else [data[:cut_offset]]
    events_a: list[dict] = []
    for ch in prefix_chunks:
        events_a.extend(consumer_a.feed(ch))

    marker: OffsetMarker = consumer_a.checkpoint()
    resume_offset = marker.resume_offset
    overlap = max(0, cut_offset - resume_offset)

    # ---- 第二段：新消费器凭标记从 resume_offset 起重扫续读 ----
    consumer_b = ManifestConsumer(
        strategy=strategy,
        on_verified=hook(registry, ledger),
        rescan_provider=(lambda s, e: data[s:e]) if strategy == OFFSET_DIGEST else None,
        initial_offset=resume_offset,
    )
    tail = data[resume_offset:]
    if chunk_recovery is None:
        recovery_chunks = [tail]
    else:
        # 调用方给的分片是相对 tail 的；为稳妥，支持直接给绝对分片。
        recovery_chunks = list(chunk_recovery)
    events_b = []
    for ch in recovery_chunks:
        events_b.extend(consumer_b.feed(ch))
    events_b.extend(consumer_b.finish())

    # ---- 账一致性 ----
    got_keys = _item_key_set(ledger)
    missing = sorted(ref_keys - got_keys)
    extra = sorted(got_keys - ref_keys)
    got_ids = set(ledger.manifest_ids())
    ledger_matches = (
        not missing and not extra and got_ids == ref_ids
        and ledger.duplicate_count == 0
    )

    # ---- 同器续读（状态保留）事件等价 ----
    # 同一消费器先吃断链前的前缀分片（它们恰好拼回 data[:cut]），再吃
    # 断链点之后的精确剩余字节 data[cut:]；完整事件指纹必须等于全文直解。
    cont = ManifestConsumer(
        strategy=strategy,
        rescan_provider=(lambda s, e: data[s:e]) if strategy == OFFSET_DIGEST else None,
    )
    ev_cont: list[dict] = []
    for ch in prefix_chunks:
        ev_cont.extend(cont.feed(ch))
    ev_cont.extend(cont.feed(data[cut_offset:]))
    ev_cont.extend(cont.finish())
    continuation_matches = trace_digest(ev_cont) == ref.event_digest

    # ---- 新器恢复事件 == 参考流中 offset > resume_offset 的事件后缀 ----
    suffix = [e for e in ref.events if int(e.get("offset", 0)) > resume_offset]
    recovery_matches = trace_digest(events_b) == trace_digest(suffix)

    return ResumeOutcome(
        cut_offset=cut_offset,
        marker=marker.to_dict(),
        resume_offset=resume_offset,
        overlap_bytes=overlap,
        rescan_bytes_total=consumer_b.rescan_bytes,
        fed_to_recovery=len(tail),
        reference_manifests=len(ref_ids),
        resumed_manifests=len(got_ids),
        missing_keys=missing,
        extra_keys=extra,
        duplicate_commits=ledger.duplicate_count,
        ledger_matches=ledger_matches,
        continuation_trace_matches=continuation_matches,
        recovery_digest_matches_suffix=recovery_matches,
        notes={
            "events_a": len(events_a),
            "events_b": len(events_b),
            "prefix_bytes": cut_offset,
            "new_bytes_after_cut": len(data) - cut_offset,
            "consumer_b_rescan_bytes": consumer_b.rescan_bytes,
        },
    )
