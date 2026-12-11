"""抗任意字节劈分的舱单流消费器。

核心保证
--------
1. **分片无关**：所有记录先在 ``bytearray`` 里按多字节定界符做 C 级查找，
   定界符被切点劈开时，其前半截留在缓冲里与下一片拼合；汉字（含四字节
   UTF-8）只在整条记录收齐后才解码，绝不会对半个字符解码崩溃。因此
   逐字节、任意切点、4 KB 大块喂入产生的语义事件完全一致（事件偏移一律
   使用“字节流中的绝对位置”，与本次 ``feed`` 给了多少字节无关）。
2. **预览 / 落账两阶段**：每件 ITEM 收齐即发 ``item_preview``（首屏露头），
   其结束偏移严格早于本舱 TAIL 的起始偏移；只有 TAIL 的 CRC/SHA/数量
   全部闭环才发 ``manifest_verified`` 并产出 :class:`ConfirmedManifest`。
   坏尾签发 ``manifest_rejected``，整舱进入隔离队列，绝不产出可入账对象。
3. **断点续接**：:meth:`checkpoint` 产出偏移标记；新消费器凭
   ``resume_offset`` 从被打断舱单的 HEAD 起重扫补读，配合共享
   :class:`~aircargo.ledger.ReleaseLedger` 的舱单号去重，不漏不重。
4. **内存策略可选**：
   - ``compact_items``（默认）：在途舱单紧凑保留已解析货项（``__slots__``
     数据对象，不含原始字节缓冲），验闭即落账，验闭/续读重扫字节为 0；
   - ``offset_digest``：在途只留偏移与滚动摘要，预览照常，验闭或断链时
     通过重扫提供者回读该舱原始字节补进货项，以重扫字节换更平的内存曲线。
"""

from __future__ import annotations

import sys
from dataclasses import dataclass
from typing import Callable

from .ledger import ConfirmedManifest
from .protocol import (
    DELIM_LEN,
    REC_HEAD,
    REC_ITEM,
    REC_TAIL,
    RECORD_DELIM,
    BodyDigest,
    Item,
    REASON_CHECKSUM,
    REASON_COUNT,
    REASON_INCOMPLETE,
    REASON_INVALID_UTF8,
    REASON_MALFORMED,
    REASON_ORPHAN_TAIL,
    REASON_TAIL_MID,
    REASON_TRUNCATED,
    REASON_UNKNOWN_TYPE,
    direct_parse,
)

COMPACT_ITEMS = "compact_items"
OFFSET_DIGEST = "offset_digest"
STRATEGIES = (COMPACT_ITEMS, OFFSET_DIGEST)


@dataclass(frozen=True, slots=True)
class OffsetMarker:
    """断点续接偏移标记（可 JSON 序列化的纯数据）。"""

    ack_offset: int
    resume_offset: int
    last_confirmed_end: int
    confirmed_ids: tuple[str, ...]
    open_manifest_id: str | None
    open_start_offset: int | None
    strategy: str

    def to_dict(self) -> dict:
        return {
            "ack_offset": self.ack_offset,
            "resume_offset": self.resume_offset,
            "last_confirmed_end": self.last_confirmed_end,
            "confirmed_ids": list(self.confirmed_ids),
            "open_manifest_id": self.open_manifest_id,
            "open_start_offset": self.open_start_offset,
            "strategy": self.strategy,
        }


@dataclass(frozen=True, slots=True)
class RejectedManifest:
    """坏校验/坏结构整舱隔离记录。"""

    manifest_id: str | None
    reason: str
    detail: str
    items: tuple[Item, ...]
    head_offset: int
    tail_offset: int
    event_offset: int

    def to_dict(self) -> dict:
        return {
            "manifest_id": self.manifest_id,
            "reason": self.reason,
            "detail": self.detail,
            "item_count": len(self.items),
            "head_offset": self.head_offset,
            "tail_offset": self.tail_offset,
            "event_offset": self.event_offset,
        }


@dataclass(slots=True)
class _OpenManifest:
    mid: str
    zone: str
    declared_count: int
    start_offset: int
    digest: BodyDigest
    items: list[Item]
    seen_items: int = 0


RescanProvider = Callable[[int, int], bytes]
VerifiedHook = Callable[[ConfirmedManifest], None]
RejectedHook = Callable[[RejectedManifest], None]


class ManifestConsumer:
    """增量舱单流消费器。用法::

        c = ManifestConsumer()
        for chunk in chunks:
            events = c.feed(chunk)
        events += c.finish()
        # c.verified_hook 已把验闭舱单交给台账；c.rejected 为隔离舱单。
    """

    def __init__(
        self,
        *,
        strategy: str = COMPACT_ITEMS,
        on_verified: VerifiedHook | None = None,
        on_rejected: RejectedHook | None = None,
        rescan_provider: RescanProvider | None = None,
        initial_offset: int = 0,
    ) -> None:
        if strategy not in STRATEGIES:
            raise ValueError(f"unknown strategy: {strategy!r}")
        self.strategy = strategy
        self.on_verified = on_verified
        self.on_rejected = on_rejected
        self._rescan_provider = rescan_provider

        self._buf = bytearray()
        #: ``_buf[0]`` 在全局字节流中的绝对偏移。断点恢复时设为标记偏移，
        #: 使新消费器产出的事件偏移与全文直解同坐标系。
        self._buf_base = int(initial_offset)
        #: 累计喂入字节数对应的全局流末端位置。
        self.fed_offset = int(initial_offset)

        self._open: _OpenManifest | None = None
        self.verified_count = 0
        self.rejected_count = 0
        self.incomplete_count = 0
        self.records_seen = 0
        self.rescan_bytes = 0
        self.last_confirmed_end = 0
        self.confirmed_ids: set[str] = set()
        self.rejected: list[RejectedManifest] = []
        self.incomplete: list[dict] = []
        self.stats: dict[str, int] = {"stray_records": 0, "decode_errors": 0}

    # ------------------------------------------------------------------ #
    # 喂入
    # ------------------------------------------------------------------ #

    def set_rescan_provider(self, provider: RescanProvider) -> None:
        self._rescan_provider = provider

    def feed(self, chunk: bytes | bytearray | memoryview) -> list[dict]:
        """喂入任意长度的一块字节（含空块）；返回本块产生的事件列表。"""
        if chunk is None:
            raise TypeError("chunk must be bytes-like, not None")
        length = len(chunk)
        if length == 0:
            return []
        self._buf.extend(chunk)
        self.fed_offset += length
        return self._drain()

    def feed_byte(self, value: int) -> list[dict]:
        """逐字节慢滴的优化入口（等价于 ``feed(bytes([value]))``）。"""
        if not 0 <= value <= 0xFF:
            raise ValueError("byte out of range")
        self._buf.append(value)
        self.fed_offset += 1
        return self._drain()

    def finish(self) -> list[dict]:
        """流结束：处理末段残流与有头无尾的在途舱单。"""
        events: list[dict] = []
        if self._buf:
            raw = bytes(self._buf)
            start = self._buf_base
            try:
                preview = raw.decode("utf-8", errors="replace")[:80]
            except Exception:  # pragma: no cover - errors="replace" 不会抛
                preview = ""
            events.append(
                {
                    "type": "stream_residual",
                    "offset": start,
                    "start_offset": start,
                    "end_offset": self.fed_offset,
                    "residual_bytes": len(raw),
                    "text_preview": preview,
                    "reason": REASON_TRUNCATED,
                }
            )
            self._buf.clear()
            self._buf_base = self.fed_offset
        if self._open is not None:
            om = self._open
            ev = {
                "type": "manifest_incomplete",
                "offset": self.fed_offset,
                "manifest_id": om.mid,
                "zone": om.zone,
                "start_offset": om.start_offset,
                "seen_items": om.seen_items,
                "reason": REASON_INCOMPLETE,
            }
            events.append(ev)
            self.incomplete_count += 1
            self.incomplete.append(ev)
            self._open = None
        return events

    def checkpoint(self) -> OffsetMarker:
        """导出偏移标记：断链后新消费器从在途舱单 HEAD 起重扫。"""
        om = self._open
        if om is not None:
            resume = om.start_offset
            open_mid = om.mid
            open_start = om.start_offset
        else:
            resume = self.last_confirmed_end or self.fed_offset
            open_mid = None
            open_start = None
        return OffsetMarker(
            ack_offset=self.fed_offset,
            resume_offset=resume,
            last_confirmed_end=self.last_confirmed_end,
            confirmed_ids=tuple(sorted(self.confirmed_ids)),
            open_manifest_id=open_mid,
            open_start_offset=open_start,
            strategy=self.strategy,
        )

    # ------------------------------------------------------------------ #
    # 分帧与分发
    # ------------------------------------------------------------------ #

    def _drain(self) -> list[dict]:
        events: list[dict] = []
        while True:
            idx = self._buf.find(RECORD_DELIM)
            if idx < 0:
                # 尚未遇到完整定界符：缓冲中可能恰好是定界符的前缀
                # （例如只剩一个 '\n'），保留待下一片拼合。
                break
            rec_start = self._buf_base
            rec_end = rec_start + idx + DELIM_LEN
            rec_bytes = bytes(self._buf[:idx])
            del self._buf[: idx + DELIM_LEN]
            self._buf_base = rec_end
            self.records_seen += 1
            try:
                evs = self._handle_record(rec_bytes, rec_start, rec_end)
            except Exception as exc:  # 消费器绝不应被坏报文打崩
                evs = [
                    {
                        "type": "protocol_error",
                        "offset": rec_end,
                        "start_offset": rec_start,
                        "end_offset": rec_end,
                        "reason": REASON_MALFORMED,
                        "detail": f"{type(exc).__name__}: {exc}",
                    }
                ]
                if self._open is not None:
                    self._reject_open(REASON_MALFORMED, str(exc), rec_start, rec_end)
            if evs:
                events.extend(evs)
        return events

    def _handle_record(self, rec: bytes, start: int, end: int) -> list[dict]:
        try:
            text = rec.decode("utf-8")
        except UnicodeDecodeError as exc:
            self.stats["decode_errors"] += 1
            if self._open is not None:
                self._reject_open(
                    REASON_INVALID_UTF8, f"UTF-8 解码失败: {exc}", start, end
                )
            return [
                {
                    "type": "record_decode_error",
                    "offset": end,
                    "start_offset": start,
                    "end_offset": end,
                    "detail": str(exc),
                }
            ]

        fields = text.split("\t")
        rtype = fields[0] if fields else ""

        if rtype == REC_HEAD:
            return self._on_head(fields, rec, start, end)
        if rtype == REC_ITEM:
            return self._on_item(fields, rec, start, end)
        if rtype == REC_TAIL:
            return self._on_tail(fields, start, end)
        # 未知类型
        if self._open is not None:
            self._reject_open(
                REASON_UNKNOWN_TYPE, f"未知记录类型 {rtype!r}", start, end
            )
        self.stats["stray_records"] += 1
        return [
            {
                "type": "unknown_record",
                "offset": end,
                "start_offset": start,
                "end_offset": end,
                "record_type": rtype,
            }
        ]

    # ------------------------------------------------------------------ #
    # HEAD / ITEM / TAIL
    # ------------------------------------------------------------------ #

    def _on_head(self, fields: list[str], rec: bytes, start: int, end: int) -> list[dict]:
        # 上一舱有头无尾却又遇到新 HEAD：先把旧舱记为残流不完整。
        if self._open is not None:
            old = self._open
            self.incomplete_count += 1
            ev = {
                "type": "manifest_incomplete",
                "offset": end,
                "manifest_id": old.mid,
                "zone": old.zone,
                "start_offset": old.start_offset,
                "seen_items": old.seen_items,
                "reason": REASON_INCOMPLETE,
                "detail": "new HEAD arrived before TAIL",
            }
            self.incomplete.append(ev)
            self._open = None
        try:
            mid = sys.intern(fields[1])
            zone = sys.intern(fields[2])
            declared = int(fields[3])
            if not mid or not zone or declared < 0:
                raise ValueError("HEAD 字段为空或数量非法")
        except (IndexError, ValueError) as exc:
            return [
                {
                    "type": "protocol_error",
                    "offset": end,
                    "start_offset": start,
                    "end_offset": end,
                    "reason": REASON_MALFORMED,
                    "detail": f"HEAD 非法: {exc}",
                }
            ]
        om = _OpenManifest(
            mid=mid,
            zone=zone,
            declared_count=declared,
            start_offset=start,
            digest=BodyDigest(),
            items=[],
        )
        om.digest.add_record(rec)
        self._open = om
        return [
            {
                "type": "manifest_head",
                "offset": end,
                "manifest_id": mid,
                "zone": zone,
                "declared_count": declared,
                "start_offset": start,
                "end_offset": end,
            }
        ]

    def _on_item(self, fields: list[str], rec: bytes, start: int, end: int) -> list[dict]:
        om = self._open
        if om is None:
            self.stats["stray_records"] += 1
            return [
                {
                    "type": "stray_item",
                    "offset": end,
                    "start_offset": start,
                    "end_offset": end,
                    "reason": REASON_ORPHAN_TAIL,
                }
            ]
        om.digest.add_record(rec)
        try:
            item = Item(
                seq=int(fields[1]),
                name=fields[2],
                # 品目码只有有限取值：intern 后 3 万件货项共享同一字符串，
                # 显著降低放行账的常驻内存（不影响按值比较与事件指纹）。
                category=sys.intern(fields[3]),
                weight_kg=int(fields[4]),
                qty=int(fields[5]),
            )
            if item.seq < 1 or item.weight_kg < 0 or item.qty < 1 or not item.name:
                raise ValueError("ITEM 字段取值非法")
        except (IndexError, ValueError) as exc:
            self._reject_open(REASON_MALFORMED, f"ITEM 非法: {exc}", start, end)
            return [
                {
                    "type": "manifest_rejected",
                    "offset": end,
                    "manifest_id": om.mid,
                    "reason": REASON_MALFORMED,
                    "detail": str(exc),
                    "start_offset": om.start_offset,
                    "tail_start_offset": -1,
                    "items_seen": om.seen_items,
                }
            ]
        om.seen_items += 1
        if self.strategy == COMPACT_ITEMS:
            om.items.append(item)
        # 预览事件：货项收齐即刻露头；offset 即该货项定界符结束的绝对字节。
        return [
            {
                "type": "item_preview",
                "offset": end,
                "manifest_id": om.mid,
                "zone": om.zone,
                "seq": item.seq,
                "name": item.name,
                "category": item.category,
                "category_label": item.category_label,
                "weight_kg": item.weight_kg,
                "qty": item.qty,
                "record_start_offset": start,
                "end_offset": end,
                "preview_offset": end,
            }
        ]

    def _on_tail(self, fields: list[str], start: int, end: int) -> list[dict]:
        om = self._open
        if om is None:
            self.stats["stray_records"] += 1
            return [
                {
                    "type": "orphan_tail",
                    "offset": end,
                    "start_offset": start,
                    "end_offset": end,
                    "reason": REASON_ORPHAN_TAIL,
                }
            ]
        try:
            t_mid = fields[1]
            t_count = int(fields[2])
            crc_expected = int(fields[3], 16)
            sha_expected = fields[4]
            if len(sha_expected) != 16:
                raise ValueError("sha256_16 长度应为 16")
        except (IndexError, ValueError) as exc:
            self._reject_open(REASON_MALFORMED, f"TAIL 非法: {exc}", start, end)
            return [
                {
                    "type": "manifest_rejected",
                    "offset": end,
                    "manifest_id": om.mid,
                    "reason": REASON_MALFORMED,
                    "detail": str(exc),
                    "start_offset": om.start_offset,
                    "tail_start_offset": start,
                    "items_seen": om.seen_items,
                }
            ]

        crc_actual = om.digest.crc32()
        sha_actual = om.digest.sha256_16()
        checksum_ok = (crc_actual == crc_expected) and (sha_actual == sha_expected)
        count_ok = (
            t_count == om.seen_items
            and om.declared_count == om.seen_items
            and t_count == om.declared_count
        )

        if t_mid != om.mid:
            reason, detail = REASON_TAIL_MID, f"TAIL {t_mid!r} != HEAD {om.mid!r}"
        elif not count_ok:
            reason = REASON_COUNT
            detail = (
                f"数量不一致: head={om.declared_count}, tail={t_count}, "
                f"seen={om.seen_items}"
            )
        elif not checksum_ok:
            reason = REASON_CHECKSUM
            detail = (
                f"尾签不闭环: crc expected={crc_expected:08x} actual={crc_actual:08x}; "
                f"sha expected={sha_expected} actual={sha_actual}"
            )
        else:
            return self._verify(om, start, end, crc_actual, sha_actual)

        self._reject_open(reason, detail, start, end, tail_offset=end)
        return [
            {
                "type": "manifest_rejected",
                "offset": end,
                "manifest_id": om.mid,
                "reason": reason,
                "detail": detail,
                "start_offset": om.start_offset,
                "tail_start_offset": start,
                "items_seen": om.seen_items,
                "crc_expected": f"{crc_expected:08x}",
                "crc_actual": f"{crc_actual:08x}",
            }
        ]

    def _verify(
        self,
        om: _OpenManifest,
        tail_start: int,
        tail_end: int,
        crc_actual: int,
        sha_actual: str,
    ) -> list[dict]:
        rescanned = 0
        if self.strategy == COMPACT_ITEMS:
            items: tuple[Item, ...] = tuple(om.items)
        else:
            # offset_digest：在途未存货项，验闭时借偏移回扫原始舱单补读。
            if self._rescan_provider is None:
                raise RuntimeError(
                    "offset_digest 策略需要 rescan_provider 才能在验闭时补读货项"
                )
            blob = self._rescan_provider(om.start_offset, tail_end)
            rescanned = len(blob)
            self.rescan_bytes += rescanned
            parsed = direct_parse(blob)
            if not parsed.manifests:
                self._reject_open(
                    REASON_MALFORMED, "重扫补读未解析出舱单", tail_start, tail_end
                )
                return [
                    {
                        "type": "manifest_rejected",
                        "offset": tail_end,
                        "manifest_id": om.mid,
                        "reason": REASON_MALFORMED,
                        "detail": "rescan produced no manifest",
                        "start_offset": om.start_offset,
                        "tail_start_offset": tail_start,
                        "items_seen": om.seen_items,
                    }
                ]
            doc = parsed.manifests[0]
            items = doc.items
            if len(items) != om.seen_items:
                self._reject_open(
                    REASON_COUNT,
                    f"重扫货项数 {len(items)} != 流式计数 {om.seen_items}",
                    tail_start,
                    tail_end,
                )
                return [
                    {
                        "type": "manifest_rejected",
                        "offset": tail_end,
                        "manifest_id": om.mid,
                        "reason": REASON_COUNT,
                        "detail": "rescan count mismatch",
                        "start_offset": om.start_offset,
                        "tail_start_offset": tail_start,
                        "items_seen": om.seen_items,
                    }
                ]

        cm = ConfirmedManifest(
            manifest_id=om.mid,
            zone=om.zone,
            items=items,
            verified_end_offset=tail_end,
            head_offset=om.start_offset,
            crc32=crc_actual,
            sha256_16=sha_actual,
        )
        self.verified_count += 1
        self.confirmed_ids.add(om.mid)
        self.last_confirmed_end = tail_end
        self._open = None
        if self.on_verified is not None:
            self.on_verified(cm)
        return [
            {
                "type": "manifest_verified",
                "offset": tail_end,
                "manifest_id": om.mid,
                "zone": om.zone,
                "item_count": len(items),
                "start_offset": om.start_offset,
                "tail_start_offset": tail_start,
                "end_offset": tail_end,
                "body_bytes": om.digest.bytes_covered,
                "crc32": f"{crc_actual:08x}",
                "sha256_16": sha_actual,
                "rescan_bytes": rescanned,
            }
        ]

    def _reject_open(
        self,
        reason: str,
        detail: str,
        start: int,
        end: int,
        *,
        tail_offset: int = -1,
    ) -> None:
        om = self._open
        if om is None:
            return
        rec = RejectedManifest(
            manifest_id=om.mid,
            reason=reason,
            detail=detail,
            items=tuple(om.items),
            head_offset=om.start_offset,
            tail_offset=tail_offset if tail_offset >= 0 else start,
            event_offset=end,
        )
        self.rejected.append(rec)
        self.rejected_count += 1
        self._open = None
        if self.on_rejected is not None:
            self.on_rejected(rec)


# --------------------------------------------------------------------------- #
# 事件工具
# --------------------------------------------------------------------------- #

def trace_digest(events: list[dict]) -> str:
    """把事件序列压缩成确定性指纹（任意分片方式应得到同一指纹）。"""
    import hashlib
    import json

    h = hashlib.sha256()
    for ev in events:
        h.update(json.dumps(ev, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
        h.update(b"\n")
    return h.hexdigest()


def first_preview_offset(events: list[dict]) -> int:
    """第一条 ``item_preview`` 事件的绝对结束字节偏移；无则 -1。"""
    for ev in events:
        if ev.get("type") == "item_preview":
            return int(ev["preview_offset"])
    return -1


def preview_before_tail(events: list[dict]) -> bool:
    """逐舱校验：每个舱的首个预览在尾签首字节位置之前（含边界重合）露头。

    预览偏移是“ITEM 定界符结束后的 exclusive 位置”，而 TAIL 起始偏移是
    尾记录首字节的位置；单件货舱里二者数值相等（ITEM 定界符末字节之后
     immediately 就是 TAIL 首字节），但逐字节喂入时预览在喂完 ITEM
    定界符的当刻产生，TAIL 首字节要下一次 feed 才进入——见
    ``test_preview_emits_before_tail_bytes_are_fed_under_byte_drip``。
    多货舱（验收语料的常态）则严格 ``fp < tail_start``。
    """
    first_preview: dict[str, int] = {}
    tail_start: dict[str, int] = {}
    for ev in events:
        t = ev.get("type")
        mid = ev.get("manifest_id")
        if t == "item_preview":
            first_preview.setdefault(mid, int(ev["preview_offset"]))
        elif t in ("manifest_verified", "manifest_rejected") and "tail_start_offset" in ev:
            ts = ev["tail_start_offset"]
            if isinstance(ts, int) and ts >= 0:
                tail_start[mid] = ts
    for mid, fp in first_preview.items():
        ts = tail_start.get(mid)
        if ts is None or fp > ts:
            return False
    return True
