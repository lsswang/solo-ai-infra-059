"""验收压测与指标采集。

交付要卡住的三组指标在这里被真实测量并写入报告：

* 正确性等价：全文直解 vs 逐字节 / 全切点（短报文穷举）/ 跨汉字与跨定界
  切点 / 4 KB 大块 / 三万二千段，事件指纹一致；坏校验整舱拒收、断点续接
  不漏不重；预览偏移严格早于尾签起始；
* 性能：4000 舱单 / 约 3.2 MiB / 32000 段连账跑满；逐字节慢滴 < 6 s；
  4 KB 大块 < 1.5 s；
* 内存：进程峰值常驻 < 36 MiB（``ru_maxrss``），并对比两种在途舱单
  内存策略的重扫字节。

也可直接运行::

    python -m aircargo.benchmark matrix
    python -m aircargo.benchmark isolated --strategy compact_items
    python -m aircargo.benchmark isolated --strategy offset_digest
"""

from __future__ import annotations

import argparse
import gc
import hashlib
import json
import random
import resource
import tempfile
import time
from dataclasses import dataclass
from typing import Iterable

from .consumer import (
    COMPACT_ITEMS,
    OFFSET_DIGEST,
    ManifestConsumer,
    preview_before_tail,
    trace_digest,
)
from .desk import (
    DETAINED,
    ISSUED,
    REJECTED_CAPACITY,
    REJECTED_EMBARGO,
    EmbargoTable,
    ManifestRegistry,
    ReleaseDesk,
    Shipment,
    ZoneCapacityTable,
)
from .ledger import ReleaseLedger
from .pipeline import (
    _item_key_set,
    build_load_desk,
    release_ledger,
    run_stream,
    simulate_break_resume,
)
from .protocol import (
    RECORD_DELIM,
    Item,
    build_manifest_bytes,
    direct_parse,
    flip_body_byte,
    generate_corpus,
    iter_corpus_segments,
    iter_fixed_chunks,
    split_into_n,
)

RSS_LIMIT_MIB = 36.0
SLOW_DRIP_LIMIT_S = 6.0
BLOCK4K_LIMIT_S = 1.5
MANIFEST_COUNT = 4000
SEGMENT_COUNT = 32000


# --------------------------------------------------------------------------- #
# 小工具
# --------------------------------------------------------------------------- #

def peak_rss_kb() -> int:
    """当前进程的峰值常驻内存（KB）。

    优先读 ``/proc/self/status`` 的 ``VmHWM``（本地址空间 exec 之后的
    高水位，独立探针进程语义准确）；不可用时回退 ``ru_maxrss``。
    注意：在“父进程先跑过重负载再 fork+exec 探针”的编排里，
    ``RUSAGE_SELF.ru_maxrss`` 可能携带父进程的历史峰值，VmHWM 不会。
    """
    try:
        with open("/proc/self/status", "r", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("VmHWM:"):
                    return int(line.split()[1])
    except OSError:
        pass
    return int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)


def rss_mib(kb: int | None = None) -> float:
    return round((peak_rss_kb() if kb is None else kb) / 1024.0, 2)


def _canon(event: dict) -> bytes:
    return json.dumps(
        event, sort_keys=True, ensure_ascii=False, separators=(",", ":")
    ).encode("utf-8")


class StreamProbe:
    """流式事件探针：不保留全部事件，只维护指纹与预览/尾签顺序事实。"""

    def __init__(self) -> None:
        self.fp = hashlib.sha256()
        self.event_count = 0
        self.first_preview_offset = -1
        self.first_preview_manifest: str | None = None
        self._first: dict[str, int] = {}
        self._tail: dict[str, int] = {}

    def add(self, events: list[dict]) -> None:
        for ev in events:
            self.fp.update(_canon(ev))
            self.fp.update(b"\n")
            self.event_count += 1
            t = ev.get("type")
            mid = ev.get("manifest_id")
            if t == "item_preview":
                off = int(ev["preview_offset"])
                if self.first_preview_offset < 0:
                    self.first_preview_offset = off
                    self.first_preview_manifest = mid
                self._first.setdefault(mid, off)
            elif t in ("manifest_verified", "manifest_rejected"):
                ts = ev.get("tail_start_offset")
                if isinstance(ts, int) and ts >= 0 and mid is not None:
                    self._tail[mid] = ts

    def digest(self) -> str:
        return self.fp.hexdigest()

    def order_ok(self) -> bool:
        # 边界安全：首预览完成位置 <= TAIL 首字节位置（单件舱二者重合，
        # 但预览在 TAIL 首字节被喂入之前的那次 feed 即已发出）。
        return all(fp <= self._tail.get(mid, 1 << 62) for mid, fp in self._first.items())


@dataclass
class ModeResult:
    name: str
    seconds: float
    events: int
    digest: str
    first_preview_offset: int
    first_preview_manifest: str | None
    order_ok: bool
    verified: int
    rejected: int
    ledger_summary: dict
    rescan_bytes: int


def consume_mode(
    data: bytes,
    chunks: Iterable[bytes],
    *,
    name: str,
    strategy: str = COMPACT_ITEMS,
    ledger: ReleaseLedger | None = None,
    registry: ManifestRegistry | None = None,
) -> ModeResult:
    ledger = ledger if ledger is not None else ReleaseLedger()
    registry = registry if registry is not None else ManifestRegistry()
    probe = StreamProbe()
    consumer = ManifestConsumer(
        strategy=strategy,
        on_verified=lambda cm: (ledger.commit(cm), registry.register_verified(cm.manifest_id)),
        rescan_provider=(lambda s, e: data[s:e]) if strategy == OFFSET_DIGEST else None,
    )
    t0 = time.perf_counter()
    for chunk in chunks:
        probe.add(consumer.feed(chunk))
    probe.add(consumer.finish())
    elapsed = time.perf_counter() - t0
    return ModeResult(
        name=name,
        seconds=round(elapsed, 4),
        events=probe.event_count,
        digest=probe.digest(),
        first_preview_offset=probe.first_preview_offset,
        first_preview_manifest=probe.first_preview_manifest,
        order_ok=probe.order_ok(),
        verified=consumer.verified_count,
        rejected=consumer.rejected_count,
        ledger_summary=ledger.summary(),
        rescan_bytes=consumer.rescan_bytes,
    )


# --------------------------------------------------------------------------- #
# 功能验收：穷举切点 / 跨边界 / 坏校验 / 残流 / 放行台
# --------------------------------------------------------------------------- #

def _short_messages() -> list[tuple[str, bytes]]:
    """一组短报文：含生僻字（3/4 字节 UTF-8）、单舱多货、多舱拼接、空字段边界。"""
    msgs: list[tuple[str, bytes]] = []
    fixtures = [
        ("ascii", [Item(1, "普通货物A", "GEN", 10, 1)]),
        ("rare-bmp", [Item(1, "龘䶮齉灩驫爩", "GEN", 12, 2)]),
        ("rare-astral", [Item(1, "𪚥𰻞𠮷𡃁", "PREC", 34, 1)]),
        ("mixed", [
            Item(1, "𪚥字钽粉", "PREC", 320, 12),
            Item(2, "龘牌磁铁", "BAT", 88, 4),
            Item(3, "普通钢材", "GEN", 2400, 1),
        ]),
        ("fwks", [Item(1, "烟花爆竹", "FWKS", 50, 30)]),
        ("zero-weight", [Item(1, "样品无重", "GEN", 0, 1)]),
    ]
    for name, items in fixtures:
        msgs.append((f"single-{name}", build_manifest_bytes(f"S-{name.upper()}", "Z-A", items)))
    # 多舱拼接的短流
    m1 = build_manifest_bytes("S-MULTI-1", "Z-B", [Item(1, "跨舱甲𪚥", "GEN", 100, 1)])
    m2 = build_manifest_bytes("S-MULTI-2", "Z-C", [Item(1, "跨舱乙龘", "CHEM", 200, 2)])
    msgs.append(("multi-manifest", m1 + m2))
    # 极短：只有一件极简货
    msgs.append(("tiny", build_manifest_bytes("S-TINY", "Z-D", [Item(1, "货", "GEN", 1, 1)])))
    return msgs


def exhaustive_cut_check() -> dict:
    """对每条短报文穷举所有两切点，并叠加零长空块与逐字节喂法。"""
    total_cuts = 0
    delim_cross_cuts = 0
    utf8_cross_cuts = 0
    failures: list[dict] = []
    byte_failures = 0
    for name, msg in _short_messages():
        ref = run_stream(msg, [msg], collect_events=True)
        ref_digest = ref.event_digest
        # 逐字节 + 前后空块
        c = ManifestConsumer()
        ev: list[dict] = []
        ev.extend(c.feed(b""))
        for b in msg:
            ev.extend(c.feed(bytes([b])))
            ev.extend(c.feed(b""))
        ev.extend(c.finish())
        if trace_digest(ev) != ref_digest:
            byte_failures += 1
            failures.append({"message": name, "cut": "byte", "kind": "byte-drip"})
        for k in range(1, len(msg)):
            total_cuts += 1
            # 统计该切点是否真的把双字节定界符从中间劈开（k 落在两字节之间）
            if any(k == pos + 1 for pos in _find_delim_positions(msg)):
                delim_cross_cuts += 1
            if _cut_inside_utf8(msg, k):
                utf8_cross_cuts += 1
            c = ManifestConsumer()
            ev2 = c.feed(msg[:k])
            ev2.extend(c.feed(msg[k:]))
            ev2.extend(c.finish())
            if trace_digest(ev2) != ref_digest:
                failures.append({"message": name, "cut": k, "kind": "exhaustive"})
                if len(failures) > 10:
                    break
        if len(failures) > 10:
            break
    ok = not failures and byte_failures == 0
    return {
        "id": "exhaustive_cut_equivalence",
        "ok": ok,
        "title": "短报文各切点穷举 / 逐字节 / 零长空块事件等价",
        "detail": {
            "messages": len(_short_messages()),
            "exhaustive_cuts": total_cuts,
            "delim_crossing_cuts": delim_cross_cuts,
            "utf8_crossing_cuts": utf8_cross_cuts,
            "byte_drip_failures": byte_failures,
            "failures": failures[:10],
        },
    }


def _find_delim_positions(data: bytes) -> list[int]:
    positions = []
    start = 0
    while True:
        i = data.find(RECORD_DELIM, start)
        if i < 0:
            return positions
        positions.append(i)
        start = i + 1


def _cut_inside_utf8(data: bytes, cut: int) -> bool:
    """切点 cut 落在某个多字节 UTF-8 序列内部（cut 是右侧首字节位置）。"""
    if cut <= 0 or cut >= len(data):
        return False
    # 向前找序列首字节：统计 cut 之前连续的 UTF-8 续字节(10xxxxxx)。
    j = cut - 1
    cont = 0
    while j >= 0 and 0x80 <= data[j] <= 0xBF:
        cont += 1
        j -= 1
    if j < 0:
        return False
    lead = data[j]
    if lead < 0xC0:  # ASCII 首字节
        return False
    if lead < 0xE0:
        seq_len = 2
    elif lead < 0xF0:
        seq_len = 3
    else:
        seq_len = 4
    # 序列区间 [j, j+seq_len)，切点 cut 在其内部 iff j < cut < j+seq_len
    return j < cut < j + seq_len and cont >= 1


def rare_char_boundary_check() -> dict:
    """显式在每个生僻汉字 UTF-8 字节的腰斩位置切分，品名必须原样还原。"""
    cases = 0
    failures: list[str] = []
    rare_chars = ["龘", "䶮", "𪚥", "𰻞", "𠮷", "齉"]
    for ch in rare_chars:
        name = f"测试{ch}品名"
        msg = build_manifest_bytes(f"R-{ord(ch):06X}", "Z-A", [Item(1, name, "GEN", 7, 1)])
        raw = ch.encode("utf-8")
        pos = msg.find(raw)
        if pos < 0:
            failures.append(f"{ch}: char not found")
            continue
        # 在字符内部每个字节间隙切一刀
        for gap in range(1, len(raw)):
            cut = pos + gap
            c = ManifestConsumer()
            ev = c.feed(msg[:cut])
            ev.extend(c.feed(msg[cut:]))
            ev.extend(c.finish())
            previews = [e for e in ev if e["type"] == "item_preview"]
            cases += 1
            if not previews or previews[0]["name"] != name:
                failures.append(f"{ch} gap={gap}: name={previews[0]['name'] if previews else None!r}")
    return {
        "id": "rare_char_cross_boundary",
        "ok": not failures,
        "title": "汉字跨片腰斩（含四字节）后品名完整还原",
        "detail": {"split_cases": cases, "failures": failures},
    }


def delimiter_split_check() -> dict:
    """定界符双字节被切点劈开时仍正确分帧。"""
    msg = build_manifest_bytes("D-DELIM", "Z-B", [Item(1, "定界符劈开测试", "GEN", 1, 1)])
    splits = 0
    failures: list[str] = []
    for pos in _find_delim_positions(msg):
        for cut in (pos + 1,):  # 切在 '\n' 与 '\x1f' 之间
            c = ManifestConsumer()
            ev = c.feed(msg[:cut])
            ev.extend(c.feed(msg[cut:]))
            ev.extend(c.finish())
            splits += 1
            if c.verified_count != 1 or c.rejected_count != 0:
                failures.append(f"delim at {pos} cut {cut}: v={c.verified_count} r={c.rejected_count}")
    return {
        "id": "delimiter_cross_boundary",
        "ok": not failures,
        "title": "多字节分隔符跨片拆裂后正确成帧验闭",
        "detail": {"split_points": splits, "failures": failures},
    }


def bad_checksum_check() -> dict:
    """坏校验：全文/逐字节/穷举切点都判整舱拒收，账上零货项。"""
    rng = random.Random(99)
    base = build_manifest_bytes("BAD-1", "Z-A", [
        Item(1, "坏舱品名𪚥", "PREC", 100, 1),
        Item(2, "坏舱第二项", "GEN", 200, 2),
    ])
    corrupted_variants = {
        "body_flip": flip_body_byte(base, rng),
        "crc_tamper": build_manifest_bytes("BAD-1", "Z-A", [Item(1, "坏舱品名𪚥", "PREC", 100, 1),
                                                          Item(2, "坏舱第二项", "GEN", 200, 2)],
                                           crc_override="00000000"),
        "count_tamper": build_manifest_bytes("BAD-1", "Z-A", [Item(1, "坏舱品名𪚥", "PREC", 100, 1),
                                                              Item(2, "坏舱第二项", "GEN", 200, 2)],
                                             count_override=9),
    }
    failures: list[str] = []
    cases = 0
    reasons: dict[str, str] = {}
    for kind, data in corrupted_variants.items():
        ref = run_stream(data, [data], collect_events=True)
        cases += 1
        if ref.ledger.commit_count != 0 or ref.consumer.rejected_count != 1:
            failures.append(f"{kind}: ledger={ref.ledger.summary()} rejected={ref.consumer.rejected_count}")
        rej = ref.consumer.rejected[0] if ref.consumer.rejected else None
        reasons[kind] = rej.reason if rej else "NO_REJECTION"
        # 逐字节等价
        c = ManifestConsumer()
        ev: list[dict] = []
        for b in data:
            ev.extend(c.feed(bytes([b])))
        ev.extend(c.finish())
        if trace_digest(ev) != ref.event_digest:
            failures.append(f"{kind}: byte trace differs")
        # 全切点等价（坏报文较短，穷举）
        for k in range(1, len(data)):
            c2 = ManifestConsumer()
            ev2 = c2.feed(data[:k])
            ev2.extend(c2.feed(data[k:]))
            ev2.extend(c2.finish())
            if trace_digest(ev2) != ref.event_digest:
                failures.append(f"{kind}: cut {k} trace differs")
                break
        # 预览仍应在尾签前露出（屏幕可见），但不进账
        if not preview_before_tail(ref.events):
            failures.append(f"{kind}: preview/tail ordering violated")
    return {
        "id": "bad_checksum_quarantine",
        "ok": not failures,
        "title": "坏校验整舱拒收（任意劈分等价）且仅预览不入账",
        "detail": {"variants": cases, "reasons": reasons, "failures": failures},
    }


def residual_stream_check() -> dict:
    """末段残流：完整舱单 + 半个下一舱，不崩、不漏记已验舱、残流可报。"""
    good = build_manifest_bytes("RES-OK", "Z-A", [Item(1, "完整舱", "GEN", 10, 1)])
    partial_head = build_manifest_bytes("RES-PART", "Z-B", [Item(1, "残舱𪚥", "GEN", 10, 1)])
    cut = len(good) + len(partial_head) // 2  # 砍掉残舱后半
    data = (good + partial_head)[:cut]
    run = run_stream(data, split_into_n(data, 7), collect_events=True)
    types = [e["type"] for e in run.events]
    ok = (
        run.ledger.has("RES-OK")
        and not run.ledger.has("RES-PART")
        and ("stream_residual" in types or "manifest_incomplete" in types)
        and run.consumer.verified_count == 1
    )
    return {
        "id": "trailing_residual",
        "ok": ok,
        "title": "末段残流容错：已验舱入账、残舱报不完整且不崩",
        "detail": {"event_types": types, "ledger": run.ledger.summary()},
    }


def desk_scenario_check() -> dict:
    """放行台四场景 + 老凭条快照不改。"""
    failures: list[str] = []
    evidence: dict = {}

    emb = EmbargoTable({"FWKS": "烟花爆竹属危化品禁运表"})
    cap = ZoneCapacityTable({"Z-A": 500, "Z-B": 100_000})
    reg = ManifestRegistry()
    desk = ReleaseDesk(emb, cap, reg, clock=lambda: 1_700_000_000.0)

    # 场景 0：合法验闭舱单正常出条，留存快照哈希。
    m1 = build_manifest_bytes("D-001", "Z-A", [Item(1, "航空钢材", "GEN", 300, 1)])
    r1 = run_stream(m1, [m1], registry=reg)
    cm1 = r1.ledger.get("D-001")
    d_ok = desk.release(Shipment("D-001", cm1.items[0], "Z-A"))
    if d_ok.status != ISSUED or d_ok.slip is None:
        failures.append(f"happy issue failed: {d_ok.status} {d_ok.reason}")
    slip_no = d_ok.slip.slip_no if d_ok.slip else None
    hash_before = d_ok.slip.snapshot_hash if d_ok.slip else None
    snapshot_before = json.dumps(d_ok.slip.to_dict(), sort_keys=True, ensure_ascii=False) if d_ok.slip else None
    evidence["first_slip"] = slip_no

    # 场景 1：验闭翻脸 → 立即暂扣；老条不改、不新增条。
    reg.mark_tail_damaged("D-001", "口岸复算发现尾签受损")
    d_flip = desk.release(Shipment("D-001", cm1.items[0], "Z-A"))
    old = desk.get_slip(slip_no) if slip_no else None
    if d_flip.status != DETAINED:
        failures.append(f"flip expected DETAINED, got {d_flip.status}")
    if old is None or old.snapshot_hash != hash_before:
        failures.append("old slip snapshot/hash changed after manifest flip")
    if snapshot_before is not None and json.dumps(old.to_dict(), sort_keys=True, ensure_ascii=False) != snapshot_before:
        failures.append("old slip full dict changed after flip")
    if len(desk.slips) != 1:
        failures.append(f"flip must not create new slip, slips={len(desk.slips)}")
    evidence["flip_decision"] = d_flip.to_dict()

    # 场景 2：合法验闭舱单不变，仅把品目塞进禁运表 → 驳回注因。
    m2 = build_manifest_bytes("D-002", "Z-A", [Item(1, "节日烟花爆竹", "FWKS", 120, 1)])
    r2 = run_stream(m2, [m2], registry=reg)
    cm2 = r2.ledger.get("D-002")
    d_emb = desk.release(Shipment("D-002", cm2.items[0], "Z-A"))
    if d_emb.status != REJECTED_EMBARGO or "FWKS" not in d_emb.reason and "烟花" not in d_emb.reason:
        failures.append(f"embargo scenario wrong: {d_emb.status} {d_emb.reason}")
    if "禁运" not in d_emb.reason:
        failures.append("embargo reason missing 禁运")
    evidence["embargo_decision"] = d_emb.to_dict()

    # 场景 3：目标库区剩余吨位被扣到不够 → 驳回注缺口；读旧值停滞被排除。
    # Z-A 初始 500，第一张条扣 300 余 200；仓储推送新读值把剩余置 0。
    cap.set_remaining("Z-A", 0)
    m3 = build_manifest_bytes("D-003", "Z-A", [Item(1, "精密仪器", "PREC", 800, 1)])
    r3 = run_stream(m3, [m3], registry=reg)
    cm3 = r3.ledger.get("D-003")
    d_cap = desk.release(Shipment("D-003", cm3.items[0], "Z-A"))
    if d_cap.status != REJECTED_CAPACITY:
        failures.append(f"capacity scenario wrong: {d_cap.status} {d_cap.reason}")
    if d_cap.details.get("remaining_kg") != 0 or d_cap.details.get("shortfall_kg") != 800:
        failures.append(f"capacity details wrong: {d_cap.details}")
    evidence["capacity_decision"] = d_cap.to_dict()

    # 读旧值停滞：把 Z-A 补足到 1000，下一票 600 必须按新值放行（证明不缓存）。
    cap.set_remaining("Z-A", 1000)
    d_refresh = desk.release(Shipment("D-003", cm3.items[0], "Z-A"))
    if d_refresh.status != ISSUED:
        failures.append(f"stale-read refresh should allow, got {d_refresh.status}: {d_refresh.reason}")
    evidence["refresh_decision"] = d_refresh.to_dict()

    # 场景 4：隔壁合规且吨位充裕的 Z-B 照常出单。
    m4 = build_manifest_bytes("D-004", "Z-B", [Item(1, "邻区普通货𪚥", "GEN", 90_000, 1)])
    r4 = run_stream(m4, [m4], registry=reg)
    cm4 = r4.ledger.get("D-004")
    d_nb = desk.release(Shipment("D-004", cm4.items[0], "Z-B"))
    if d_nb.status != ISSUED or d_nb.slip is None or d_nb.slip.zone != "Z-B":
        failures.append(f"neighbor zone should issue: {d_nb.status} {d_nb.reason}")
    evidence["neighbor_decision"] = d_nb.to_dict()

    # 最终再核老条仍未被后续任何表变更改写。
    old2 = desk.get_slip(slip_no) if slip_no else None
    if old2 is None or old2.snapshot_hash != hash_before or len(desk.slips) != 3:
        failures.append(f"old slips mutation check failed: slips={len(desk.slips)}")

    return {
        "id": "release_desk_scenarios",
        "ok": not failures,
        "title": "放行台：验闭翻脸暂扣 / 读新值 / 禁运阻断 / 库容不足 / 邻区出单 / 老条快照不改",
        "detail": {"failures": failures, "evidence": evidence, "desk_counts": desk.counts(),
                   "slip_count": len(desk.slips)},
    }


def dedup_resume_check() -> dict:
    """重复投递已确认舱单：事件可重复，但账不重记。"""
    msg = build_manifest_bytes("DUP-1", "Z-A", [Item(1, "去重测试", "GEN", 10, 1)])
    ledger = ReleaseLedger()
    reg = ManifestRegistry()
    r1 = run_stream(msg, [msg], ledger=ledger, registry=reg)
    r2 = run_stream(msg, [msg], ledger=ledger, registry=reg)
    ok = (
        len(ledger) == 1
        and ledger.item_count == 1
        and ledger.duplicate_count == 1
        and r2.consumer.verified_count == 1  # 流层面仍验闭
        and reg.state("DUP-1") == "VERIFIED_CLOSED"
    )
    return {
        "id": "confirmed_manifest_dedup",
        "ok": ok,
        "title": "已确认舱单重投不重记（账幂等）",
        "detail": {"ledger": ledger.summary(), "second_verified_events": r2.consumer.verified_count},
    }


def resume_equivalence_check() -> dict:
    """中等语料上的断点续接：多种分片 + 两种内存策略，账与事件后缀全等价。"""
    data, _, _ = generate_corpus(90, seed=31)
    docs = direct_parse(data).manifests
    target = docs[40]
    cut = target.head_offset + 60
    failures: list[str] = []
    cases: list[dict] = []

    # 1) 默认整段分片
    out = simulate_break_resume(data, cut)
    cases.append({"mode": "whole-chunks", **{k: out.__dict__[k] for k in
                 ("ledger_matches", "continuation_trace_matches", "recovery_digest_matches_suffix",
                  "overlap_bytes", "duplicate_commits")}})
    if not (out.ledger_matches and out.continuation_trace_matches
            and out.recovery_digest_matches_suffix and out.duplicate_commits == 0):
        failures.append(f"whole-chunks resume failed: {cases[-1]}")

    # 2) 前缀/恢复都切成小段（任意劈分叠加断链）
    ro = target.head_offset
    out2 = simulate_break_resume(
        data, cut,
        chunk_prefix=split_into_n(data[:cut], 25),
        chunk_recovery=split_into_n(data[ro:], 40),
    )
    cases.append({"mode": "small-chunks", **{k: out2.__dict__[k] for k in
                  ("ledger_matches", "continuation_trace_matches", "recovery_digest_matches_suffix",
                   "overlap_bytes", "duplicate_commits")}})
    if not (out2.ledger_matches and out2.continuation_trace_matches
            and out2.recovery_digest_matches_suffix):
        failures.append(f"small-chunks resume failed: {cases[-1]}")

    # 3) 逐字节前缀
    out3 = simulate_break_resume(
        data, cut,
        chunk_prefix=(data[i:i + 1] for i in range(cut)),
        chunk_recovery=split_into_n(data[ro:], 17),
    )
    cases.append({"mode": "byte-prefix", "ledger_matches": out3.ledger_matches,
                  "continuation_trace_matches": out3.continuation_trace_matches,
                  "recovery_suffix": out3.recovery_digest_matches_suffix})
    if not (out3.ledger_matches and out3.continuation_trace_matches
            and out3.recovery_digest_matches_suffix):
        failures.append("byte-prefix resume failed")

    # 4) offset_digest 策略：账仍一致，且发生了可计量的重扫补读
    out4 = simulate_break_resume(data, cut, strategy=OFFSET_DIGEST)
    if not out4.ledger_matches or out4.rescan_bytes_total <= 0:
        failures.append(f"digest-strategy resume failed: match={out4.ledger_matches} "
                        f"rescan={out4.rescan_bytes_total}")

    # 5) 边界断链（切点恰在舱单交界处，零重叠重扫）
    out5 = simulate_break_resume(data, target.head_offset)
    if not out5.ledger_matches or out5.overlap_bytes != 0:
        failures.append(f"boundary resume failed: {out5.ledger_matches} overlap={out5.overlap_bytes}")

    return {
        "id": "breakpoint_resume_equivalence",
        "ok": not failures,
        "title": "断链后凭偏移标记续读：不漏项不重记，事件与全文直解等价",
        "detail": {"corpus_bytes": len(data), "cut": cut, "cases": cases,
                   "digest_rescan_bytes": out4.rescan_bytes_total, "failures": failures},
    }


def lean_resume_check(data: bytes, cut: int) -> dict:
    """全量语料上的轻量续接核对（不保留事件列表，只对账货项键集合）。"""
    ref_ledger = ReleaseLedger()
    rc = ManifestConsumer(on_verified=lambda cm: ref_ledger.commit(cm))
    rc.feed(data)
    rc.finish()
    ref_keys = _item_key_set(ref_ledger)

    ledger = ReleaseLedger()
    registry = ManifestRegistry()

    def hook(cm) -> None:
        ledger.commit(cm)
        registry.register_verified(cm.manifest_id)

    ca = ManifestConsumer(on_verified=hook)
    ca.feed(data[:cut])
    marker = ca.checkpoint()
    resume_offset = marker.resume_offset
    overlap = max(0, cut - resume_offset)

    cb = ManifestConsumer(initial_offset=resume_offset, on_verified=hook)
    cb.feed(data[resume_offset:])
    cb.finish()

    got_keys = _item_key_set(ledger)
    missing = len(ref_keys - got_keys)
    extra = len(got_keys - ref_keys)
    return {
        "cut_offset": cut,
        "resume_offset": resume_offset,
        "overlap_rescan_bytes": overlap,
        "reference_manifests": ref_ledger.commit_count,
        "resumed_manifests": ledger.commit_count,
        "missing_keys": missing,
        "extra_keys": extra,
        "duplicate_commits": ledger.duplicate_count,
        "ledger_matches": missing == 0 and extra == 0
        and ledger.commit_count == ref_ledger.commit_count
        and ledger.duplicate_count == 0,
    }


# --------------------------------------------------------------------------- #
# 三万二千段负载矩阵
# --------------------------------------------------------------------------- #

def load_matrix(
    *,
    manifest_count: int = MANIFEST_COUNT,
    segment_count: int = SEGMENT_COUNT,
    seed: int = 20261210,
    run_desk: bool = True,
) -> dict:
    t_start = time.perf_counter()
    data, items_per_manifest, zones = generate_corpus(manifest_count, seed=seed)
    corpus_bytes = len(data)
    gc.collect()

    # 参考指纹：全文一次直解。
    ref = consume_mode(data, [data], name="whole")
    ref_digest = ref.digest

    # 三万二千段连账跑满（同时过放行台）。
    segments = split_into_n(data, segment_count)
    assert len(segments) == segment_count
    ledger = ReleaseLedger()
    registry = ManifestRegistry()
    probe = StreamProbe()
    consumer = ManifestConsumer(
        on_verified=lambda cm: (ledger.commit(cm), registry.register_verified(cm.manifest_id))
    )
    t0 = time.perf_counter()
    for seg in segments:
        probe.add(consumer.feed(seg))
    probe.add(consumer.finish())
    consume_s = time.perf_counter() - t0

    desk_report = None
    desk_s = 0.0
    journal_path = None
    if run_desk:
        jf = tempfile.NamedTemporaryFile(
            prefix="aircargo-slips-", suffix=".jsonl", delete=False, mode="w", encoding="utf-8"
        )
        journal_path = jf.name
        jf.close()
        # 全量凭条快照落 append-only JSONL，进程内不保留凭条对象/索引。
        desk = build_load_desk(
            slip_journal_path=journal_path,
            retain_slip_objects=False,
            keep_slip_index=False,
        )
        # 放行台与连账共用同一张验闭状态表。
        desk.registry = registry
        t0 = time.perf_counter()
        release_ledger(ledger, desk, collect=False)
        desk_s = time.perf_counter() - t0
        desk.close_journal()
        with open(journal_path, "r", encoding="utf-8") as fh:
            journal_lines = sum(1 for _ in fh)
        desk_report = {
            "seconds": round(desk_s, 4),
            "decision_calls": sum(desk.outcome_counts.values()),
            "outcome_counts": desk.counts(),
            "slip_indexed": len(desk.slip_index),
            "journal_path": journal_path,
            "journal_lines": journal_lines,
            "embargo_codes": desk.embargo.banned_codes(),
        }
        del desk
        gc.collect()

    segmented = ModeResult(
        name="segments_32000",
        seconds=round(consume_s, 4),
        events=probe.event_count,
        digest=probe.digest(),
        first_preview_offset=probe.first_preview_offset,
        first_preview_manifest=probe.first_preview_manifest,
        order_ok=probe.order_ok(),
        verified=consumer.verified_count,
        rejected=consumer.rejected_count,
        ledger_summary=ledger.summary(),
        rescan_bytes=consumer.rescan_bytes,
    )

    # 逐字节慢滴（独立消费器/账，指纹必须与全文一致）。
    byte_chunks = (data[i:i + 1] for i in range(corpus_bytes))
    slow = consume_mode(data, byte_chunks, name="slow_drip_1byte")

    # 4 KB 大块。
    block = consume_mode(data, iter_fixed_chunks(data, 4096), name="block_4k")

    # 随机切点（确定性种子）。
    rng = random.Random(20261211)
    random_chunks: list[bytes] = []
    pos = 0
    while pos < corpus_bytes:
        size = rng.randint(1, 160)
        random_chunks.append(data[pos:pos + size])
        pos += size
    rand = consume_mode(data, random_chunks, name="random_cuts")

    # 全语料断点续接（轻量对账，事件级等价由 resume_equivalence_check 覆盖）：
    # 在第 2001 舱内部制造断链，另取舱单交界处做零重叠断链。
    docs = direct_parse(data).manifests
    target = docs[min(2000, len(docs) - 1)]
    cut = target.head_offset + 200
    resume_mid = lean_resume_check(data, cut)
    resume_boundary = lean_resume_check(data, target.head_offset)

    # 内存策略对比：offset_digest 验闭时整舱回扫补读（重扫字节应≈全流）。
    digest_run = consume_mode(
        data, split_into_n(data, segment_count), name="offset_digest",
        strategy=OFFSET_DIGEST,
    )

    peak_kb = peak_rss_kb()
    wall_s = time.perf_counter() - t_start

    equivalence = {
        "whole": ref_digest,
        "segments_32000": segmented.digest,
        "slow_drip_1byte": slow.digest,
        "block_4k": block.digest,
        "random_cuts": rand.digest,
        "all_equal": len({ref_digest, segmented.digest, slow.digest, block.digest, rand.digest}) == 1,
    }

    desk_ok = True
    if desk_report is not None:
        issued = desk_report["outcome_counts"].get(ISSUED, 0)
        desk_ok = (
            desk_report["decision_calls"] == ledger.item_count
            and desk_report["journal_lines"] == issued
        )

    checks = {
        "equivalence_all_modes": equivalence["all_equal"],
        "segmented_order_ok": segmented.order_ok,
        "segmented_4000_manifests": segmented.verified == MANIFEST_COUNT
        and segmented.ledger_summary["manifests"] == MANIFEST_COUNT,
        "desk_journal_complete": desk_ok,
        "slow_drip_within_6s": slow.seconds < SLOW_DRIP_LIMIT_S,
        "block4k_within_1_5s": block.seconds < BLOCK4K_LIMIT_S,
        "resume_mid_ledger_match": resume_mid["ledger_matches"],
        "resume_boundary_ledger_match": resume_boundary["ledger_matches"],
        "digest_rescan_covers_stream": digest_run.rescan_bytes == corpus_bytes,
    }

    return {
        "corpus": {
            "manifests": manifest_count,
            "items": sum(len(p) for p in items_per_manifest),
            "bytes": corpus_bytes,
            "bytes_mib": round(corpus_bytes / 1024 / 1024, 3),
            "segment_count": segment_count,
            "seed": seed,
            "rare_char_sample": ["龘", "䶮", "𪚥", "𰻞"],
        },
        "first_preview": {
            "first_preview_offset_bytes": segmented.first_preview_offset,
            "first_preview_manifest": segmented.first_preview_manifest,
            "preview_before_tail": segmented.order_ok,
        },
        "timing": {
            "segments_32000_consume_seconds": segmented.seconds,
            "segments_32000_desk_seconds": desk_s,
            "segments_32000_total_seconds": round(consume_s + desk_s, 4),
            "slow_drip_1byte_seconds": slow.seconds,
            "block_4k_seconds": block.seconds,
            "whole_seconds": ref.seconds,
            "random_cuts_seconds": rand.seconds,
            "wall_seconds": round(wall_s, 4),
            "limits": {"slow_drip_max_s": SLOW_DRIP_LIMIT_S, "block4k_max_s": BLOCK4K_LIMIT_S},
        },
        "memory": {
            "in_process_peak_rss_kb": peak_kb,
            "in_process_peak_rss_mib": rss_mib(peak_kb),
            "limit_mib": RSS_LIMIT_MIB,
            "note": "进程内峰值含多轮对照运行；常驻上限的权威判定见 "
                    "memory_strategy_probes.*.peak_rss_mib（独立进程）",
            "compact_rescan_bytes": segmented.rescan_bytes,
            "offset_digest_rescan_bytes": digest_run.rescan_bytes,
            "offset_digest_seconds": digest_run.seconds,
        },
        "load_run": {
            "verified": segmented.verified,
            "rejected": segmented.rejected,
            "ledger": segmented.ledger_summary,
            "events": segmented.events,
            "desk": desk_report,
        },
        "equivalence": equivalence,
        "resume": {
            "mid_manifest": resume_mid,
            "boundary": resume_boundary,
            "event_equivalence_covered_by": "functional_checks.breakpoint_resume_equivalence",
        },
        "checks": checks,
        "all_checks_ok": all(checks.values()),
    }


def iter_split_into_n(data: bytes, n: int) -> Iterable[bytes]:
    """:func:`split_into_n` 的生成器版本：逐段产出切片，不囤积 32000 个块。"""
    total = len(data)
    base, rem = divmod(total, n)
    pos = 0
    for i in range(n):
        size = base + (1 if i < rem else 0)
        yield data[pos:pos + size]
        pos += size


def isolated_probe(
    strategy: str,
    *,
    manifest_count: int = MANIFEST_COUNT,
    with_desk: bool = False,
) -> dict:
    """单策略独立进程探针：返回该进程峰值 RSS 与重扫字节（内存曲线对比）。

    compact 策略走**真流式源**：4000 舱 × 每舱 8 段 = 32000 段逐段产出，
    进程不持有整条流、不保留语料货项副本、不物化分段列表，反映交付运行
    的真实常驻 footprint。offset_digest 策略需要按偏移回扫原始舱字节，
    故该探针持有完整语料（与“以重扫换内存”的策略语义一致）。
    """
    if strategy == COMPACT_ITEMS:
        chunk_source = iter_corpus_segments(
            manifest_count, seed=20261210, segments_per_manifest=8
        )
        data_for_rescan = b""
        source_desc = "streaming_4000x8_segments"
        corpus_bytes = 0
    else:
        data_full, corpus_items, _zones = generate_corpus(
            manifest_count, seed=20261210
        )
        corpus_bytes = len(data_full)
        chunk_source = iter_split_into_n(data_full, SEGMENT_COUNT)
        data_for_rescan = data_full
        source_desc = "full_corpus_with_rescan_provider"
        del corpus_items, _zones
    gc.collect()

    if not with_desk:
        res = consume_mode(
            data_for_rescan, chunk_source, name=f"isolated-{strategy}", strategy=strategy
        )
        gc.collect()
        return {
            "strategy": strategy,
            "with_desk": False,
            "source": source_desc,
            "bytes": corpus_bytes,
            "stream_bytes_note": "compact 流式源不持有全流字节",
            "seconds": res.seconds,
            "events": res.events,
            "verified": res.verified,
            "ledger": res.ledger_summary,
            "rescan_bytes": res.rescan_bytes,
            "peak_rss_kb": peak_rss_kb(),
            "peak_rss_mib": rss_mib(),
            "rss_within_36mib": rss_mib() < RSS_LIMIT_MIB,
        }

    ledger = ReleaseLedger()
    registry = ManifestRegistry(record_history=False)
    probe = StreamProbe()

    jf = tempfile.NamedTemporaryFile(
        prefix="aircargo-slips-isolated-", suffix=".jsonl", delete=False, mode="w", encoding="utf-8"
    )
    journal_path = jf.name
    jf.close()
    embargo = EmbargoTable({"FWKS": "压测禁运表：品目 FWKS 禁运"})
    capacity = ZoneCapacityTable({z: 10**12 for z in ("Z-A", "Z-B", "Z-C", "Z-D")})
    desk = ReleaseDesk(
        embargo, capacity, registry,
        retain_decisions=False, track_latest=False,
        slip_journal_path=journal_path,
        retain_slip_objects=False, keep_slip_index=False,
    )

    def station_hook(cm) -> None:
        # 验闭即落账、即过台：逐舱把货项送放行台，凭条快照写 journal。
        ledger.commit(cm)
        registry.register_verified(cm.manifest_id)
        for item in cm.items:
            desk.release(Shipment(cm.manifest_id, item, cm.zone))

    consumer = ManifestConsumer(
        strategy=strategy,
        on_verified=station_hook,
        rescan_provider=(lambda s, e: data_for_rescan[s:e]) if strategy == OFFSET_DIGEST else None,
    )
    t0 = time.perf_counter()
    for ch in chunk_source:
        probe.add(consumer.feed(ch))
    probe.add(consumer.finish())
    total_s = time.perf_counter() - t0
    desk.close_journal()
    with open(journal_path, "r", encoding="utf-8") as fh:
        journal_lines = sum(1 for _ in fh)
    gc.collect()
    peak_kb = peak_rss_kb()
    return {
        "strategy": strategy,
        "with_desk": True,
        "pipelined": True,
        "source": source_desc,
        "bytes": corpus_bytes,
        "pipeline_seconds": round(total_s, 4),
        "verified": consumer.verified_count,
        "ledger": ledger.summary(),
        "desk_counts": desk.counts(),
        "journal_path": journal_path,
        "journal_lines": journal_lines,
        "rescan_bytes": consumer.rescan_bytes,
        "peak_rss_kb": peak_kb,
        "peak_rss_mib": rss_mib(peak_kb),
        "rss_within_36mib": rss_mib(peak_kb) < RSS_LIMIT_MIB,
    }


# --------------------------------------------------------------------------- #
# 总验收
# --------------------------------------------------------------------------- #

def run_acceptance(*, include_load: bool = True) -> dict:
    checks = [
        exhaustive_cut_check(),
        rare_char_boundary_check(),
        delimiter_split_check(),
        bad_checksum_check(),
        residual_stream_check(),
        desk_scenario_check(),
        dedup_resume_check(),
        resume_equivalence_check(),
    ]
    report: dict = {
        "tool": "aircargo-acceptance",
        "protocol": "ACM/1",
        "generated_at_unix": time.time(),
        "functional_checks": checks,
        "functional_ok": all(c["ok"] for c in checks),
    }
    if include_load:
        report["load"] = load_matrix()
        report["overall_ok"] = report["functional_ok"] and report["load"]["all_checks_ok"]
    else:
        report["overall_ok"] = report["functional_ok"]
    return report


def print_human_summary(report: dict) -> None:
    print("=" * 72)
    print("航空货运舱单流消费器 × 口岸放行台 —— 验收报告 (ACM/1)")
    print("=" * 72)
    for c in report.get("functional_checks", []):
        mark = "PASS" if c["ok"] else "FAIL"
        print(f"[{mark}] {c['id']}: {c['title']}")
        if not c["ok"]:
            print("       detail:", json.dumps(c["detail"], ensure_ascii=False)[:800])
    load = report.get("load")
    if load:
        c = load["corpus"]
        fp = load["first_preview"]
        t = load["timing"]
        m = load["memory"]
        print("-" * 72)
        print(f"语料: {c['manifests']} 舱单 / {c['items']} 货项 / "
              f"{c['bytes']} B ({c['bytes_mib']} MiB) / {c['segment_count']} 段")
        print(f"首次露出预览字节数: {fp['first_preview_offset_bytes']} "
              f"(舱单 {fp['first_preview_manifest']})；预览早于尾签: {fp['preview_before_tail']}")
        print(f"三万二千段连账: 消费 {t['segments_32000_consume_seconds']}s + "
              f"过台 {t['segments_32000_desk_seconds']}s；"
              f"验闭 {load['load_run']['verified']}，账 {load['load_run']['ledger']}")
        print(f"慢滴(1B) {t['slow_drip_1byte_seconds']}s (限 {t['limits']['slow_drip_max_s']}s)；"
              f"4KB 大块 {t['block_4k_seconds']}s (限 {t['limits']['block4k_max_s']}s)")
        print(f"进程内峰值 RSS(含多轮对照): {m['in_process_peak_rss_mib']} MiB；"
              f"36 MiB 上限以独立进程探针为准（见下）")
        print(f"重扫字节: compact={m['compact_rescan_bytes']} B；"
              f"offset_digest 验闭重扫={m['offset_digest_rescan_bytes']} B "
              f"(≈全流 {c['bytes']} B)")
        r = load["resume"]["mid_manifest"]
        rb = load["resume"]["boundary"]
        print(f"断点续接(全量轻量对账): 舱内断链 cut={r['cut_offset']} → 恢复点 "
              f"{r['resume_offset']}，续读重扫 {r['overlap_rescan_bytes']} B，"
              f"账一致={r['ledger_matches']}，漏={r['missing_keys']} 重记={r['duplicate_commits']}；"
              f"交界断链重扫 {rb['overlap_rescan_bytes']} B，一致={rb['ledger_matches']}")
        print("断点续接事件级等价（含同器/新器/逐字节/双策略）: "
              "functional_checks.breakpoint_resume_equivalence =",
              next((x["ok"] for x in report.get("functional_checks", [])
                    if x["id"] == "breakpoint_resume_equivalence"), "n/a"))
        print("各分片指纹一致:", load["equivalence"]["all_equal"])
        print("负载指标判定:")
        for k, ok in load["checks"].items():
            print(f"  [{'PASS' if ok else 'FAIL'}] {k}")
    print("=" * 72)
    print("总体:", "ALL CHECKS PASSED ✅" if report.get("overall_ok") else "HAS FAILURES ❌")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="aircargo.benchmark")
    sub = parser.add_subparsers(dest="cmd")
    sub.add_parser("acceptance")
    sub.add_parser("matrix")
    iso = sub.add_parser("isolated")
    iso.add_argument("--strategy", choices=[COMPACT_ITEMS, OFFSET_DIGEST], default=COMPACT_ITEMS)
    iso.add_argument("--manifests", type=int, default=MANIFEST_COUNT)
    iso.add_argument("--with-desk", action="store_true", help="同时跑放行台与 JSONL 凭条 journal")
    args = parser.parse_args(argv)

    if args.cmd == "isolated":
        print(json.dumps(
            isolated_probe(args.strategy, manifest_count=args.manifests, with_desk=args.with_desk),
            ensure_ascii=False,
        ))
        return 0
    if args.cmd == "matrix":
        print(json.dumps(load_matrix(), ensure_ascii=False, indent=2))
        return 0
    report = run_acceptance()
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report["overall_ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
