"""ACM/1 —— 口岸航空货运定界舱单报文协议（Air Cargo Manifest, version 1）。

设计目标
========

* 报文是 **UTF-8 字节流**，由若干舱单首尾拼接而成；
* 每条记录（HEAD / ITEM / TAIL）以同一个**双字节定界符** ``RECORD_DELIM``
  结尾。定界符故意取两个字节（``LF`` + ``US``），使得网络分片可以把定界符
  本身从中间劈开，消费器必须靠增量缓冲跨片拼回；
* 字段之间用 TAB 分隔，字段值只允许普通 Unicode 文本（含生僻汉字与
  四字节扩展汉字），不得包含 TAB / LF / US；
* 每个舱单的 TAIL 携带 ``crc32`` 与 ``sha256`` 摘要，覆盖
  ``HEAD 记录 + 定界符 + 全部 ITEM 记录 + 定界符`` 的**原始字节**，
  即“舱尾完整性校验（尾签）”。

本模块只依赖标准库，并且同时提供：

* :func:`build_manifest` / :func:`build_stream` —— 参考编码器；
* :class:`BodyDigest` —— 校验摘要的增量计算（编码端与消费端共用，保证
  “怎么编”和“怎么验”对同一段字节给出同一结果）；
* :func:`direct_parse` —— 与流式状态机相互独立的“全文直解”参考预言机；
* :func:`generate_corpus` / :func:`split_into_n` —— 验收语料与分片工具。
"""

from __future__ import annotations

import hashlib
import random
import zlib
from dataclasses import dataclass
from typing import Iterable, Iterator, Sequence

PROTOCOL_NAME = "ACM/1"

#: 记录定界符：换行 + 单元分隔符（均不会出现在合法字段值中）。
#: 双字节形态让“分隔符跨片拆裂”成为可测的真实情况。
RECORD_DELIM: bytes = b"\n\x1f"
DELIM_LEN: int = len(RECORD_DELIM)

#: 字段分隔符（TAB）。
FIELD_SEP: str = "\t"

REC_HEAD = "HEAD"
REC_ITEM = "ITEM"
REC_TAIL = "TAIL"

#: 状态/事件用到的稳定码。
REASON_CHECKSUM = "checksum_mismatch"          # 尾签校验失败（CRC/SHA 不一致）
REASON_COUNT = "item_count_mismatch"           # 货项数量不一致
REASON_TAIL_MID = "tail_manifest_id_mismatch"  # 尾签舱单号与头不一致
REASON_MALFORMED = "malformed_record"          # 记录字段非法
REASON_INVALID_UTF8 = "invalid_utf8"            # 记录不是合法 UTF-8
REASON_ORPHAN_TAIL = "orphan_tail"             # 没有开放舱单却遇到 TAIL
REASON_UNKNOWN_TYPE = "unknown_record_type"    # 未知记录类型
REASON_INCOMPLETE = "manifest_incomplete"      # 末段残流：有头无尾
REASON_TRUNCATED = "truncated_residual"        # 末尾残留不成记录的字节

#: 危化品/受限品目码（语料与禁运表共用同一套码）。
CATEGORY_LABELS: dict[str, str] = {
    "GEN": "普通货物",
    "FRESH": "鲜活易腐",
    "PREC": "精密仪器",
    "MAG": "磁性物质",
    "CHEM": "普通化工品",
    "BAT": "锂电池",
    "FWKS": "烟花爆竹",
    "DG": "危险化学品",
}

#: 生成语料时使用的品目分布（码, 权重）。
CATEGORY_WEIGHTS: Sequence[tuple[str, int]] = (
    ("GEN", 46),
    ("FRESH", 8),
    ("PREC", 8),
    ("MAG", 5),
    ("CHEM", 10),
    ("BAT", 9),
    ("FWKS", 7),
    ("DG", 7),
)

#: 保税仓库区。
ZONES: tuple[str, ...] = ("Z-A", "Z-B", "Z-C", "Z-D")

#: 含生僻字（含 BMP 三字节与扩展平面四字节 UTF-8）的中文品名素材。
#: 每个品名都至少含一个非常用字，其中 𪚥(U+2A6A5)、𰻞(U+30EDE) 为四字节。
RARE_NAME_POOL: tuple[str, ...] = (
    "龘牌稀土永磁体",
    "䶮式航空轴承",
    "𪚥字高纯钽粉",
    "齉香型化工香料",
    "灩彩纺织染料",
    "驫式马具配件",
    "爩纹木雕工艺品",
    "𰻞字特色速食面",
    "翀天无人机机架",
    "芃草冻干饲料",
    "婳锦丝绸面料",
    "彧光光学镜片",
    "珩磨精密齿轮",
    "崧岳地质仪器",
    "铠装耐火电缆",
    "镆铘合金刀具",
    "霈霖人工降雨弹",
    "麈尾工艺扇",
    "黼黻刺绣挂毯",
    "鼗鼓民族乐器",
)

_NAME_ATTRS: tuple[str, ...] = (
    "出口专运",
    "口岸中转",
    "冷链衬垫",
    "防震包装",
    "保税展销",
    "跨境电商",
    "航司配载",
    "货站暂存",
)

#: 品名后的作业标识（中文储运要求 + 航线/批号），让语料字节量贴近
#: 验收口径的“四千舱单、约 3.2 MiB”，同时模拟真实舱单里的长品名。
_HANDLING: tuple[str, ...] = (
    "防潮防震",
    "冷链恒温",
    "轻拿轻放",
    "保税监管",
    "堆码限高",
    "避光密封",
    "易碎标贴",
    "加急舱位",
)
_ROUTES: tuple[str, ...] = (
    "PVG-FRA", "PVG-LAX", "CAN-CDG", "SZX-AMS", "HKG-DXB",
    "PEK-JFK", "SHA-NRT", "XIY-LHR", "CTU-SIN", "URC-IST",
)


class ProtocolError(ValueError):
    """报文构造或解析层面的确定性错误（消费器内部会转为拒收事件而非抛出）。"""


# --------------------------------------------------------------------------- #
# 数据模型
# --------------------------------------------------------------------------- #

@dataclass(frozen=True, slots=True)
class Item:
    """一件合法货项（不含流偏移）。"""

    seq: int
    name: str
    category: str
    weight_kg: int
    qty: int

    @property
    def category_label(self) -> str:
        return CATEGORY_LABELS.get(self.category, self.category)

    def to_dict(self) -> dict:
        return {
            "seq": self.seq,
            "name": self.name,
            "category": self.category,
            "category_label": self.category_label,
            "weight_kg": self.weight_kg,
            "qty": self.qty,
        }


@dataclass(frozen=True, slots=True)
class ManifestDoc:
    """``direct_parse`` 对单个舱单的完整解读结果（参考预言机输出）。"""

    manifest_id: str
    zone: str
    items: tuple[Item, ...]
    declared_count: int
    tail_count: int | None
    crc32_expected: int | None
    sha256_16_expected: str | None
    crc32_actual: int | None
    sha256_16_actual: str | None
    checksum_ok: bool
    count_ok: bool
    tail_present: bool
    reject_reason: str | None = None
    head_offset: int = -1
    tail_offset: int = -1
    raw_body_len: int = 0


@dataclass(frozen=True, slots=True)
class DirectResult:
    """全文直解结果：按出现顺序的舱单文档 + 末尾残流字节。"""

    manifests: tuple[ManifestDoc, ...]
    residual: bytes
    residual_offset: int
    records_seen: int


# --------------------------------------------------------------------------- #
# 摘要（尾签）增量计算
# --------------------------------------------------------------------------- #

class BodyDigest:
    """对“HEAD/ITEM 记录原文（不含定界符）+ 定界符”增量计算 CRC32/SHA256。

    编码端 :func:`digest_manifest_body` 与流式消费端在每条记录完成时调用
    :meth:`add_record`，因此二者对任意分片方式都得到完全相同的尾签值。
    """

    __slots__ = ("_crc", "_sha", "bytes_covered")

    def __init__(self) -> None:
        self._crc: int = 0
        self._sha = hashlib.sha256()
        self.bytes_covered: int = 0

    def add_record(self, record_bytes: bytes) -> None:
        """加入一条记录：先记录体，再追加分界符。"""
        self._crc = zlib.crc32(record_bytes, self._crc) & 0xFFFFFFFF
        self._crc = zlib.crc32(RECORD_DELIM, self._crc) & 0xFFFFFFFF
        self._sha.update(record_bytes)
        self._sha.update(RECORD_DELIM)
        self.bytes_covered += len(record_bytes) + DELIM_LEN

    def crc32(self) -> int:
        return self._crc & 0xFFFFFFFF

    def sha256_16(self) -> str:
        return self._sha.hexdigest()[:16]

    def signature(self) -> tuple[int, str]:
        return self.crc32(), self.sha256_16()


def digest_manifest_body(head_record: bytes, item_records: Sequence[bytes]) -> tuple[int, str]:
    """一次性计算整个舱单体的尾签（编码器使用）。"""
    d = BodyDigest()
    d.add_record(head_record)
    for rec in item_records:
        d.add_record(rec)
    return d.signature()


# --------------------------------------------------------------------------- #
# 编码
# --------------------------------------------------------------------------- #

def encode_record(*fields: str | int) -> bytes:
    """把字段编码成一条记录的**记录体**（不含定界符）。"""
    text = FIELD_SEP.join(str(f) for f in fields)
    if "\n" in text or "\x1f" in text or "\r" in text:
        raise ProtocolError(f"字段值含有协议保留字符: {text!r}")
    try:
        return text.encode("utf-8")
    except UnicodeEncodeError as exc:  # pragma: no cover - 所有 Python str 均可编码
        raise ProtocolError("字段无法编码为 UTF-8") from exc


def encode_head(manifest_id: str, zone: str, item_count: int) -> bytes:
    return encode_record(REC_HEAD, manifest_id, zone, item_count)


def encode_item(item: Item) -> bytes:
    return encode_record(
        REC_ITEM, item.seq, item.name, item.category, item.weight_kg, item.qty
    )


def encode_tail(
    manifest_id: str, item_count: int, crc32_hex: str, sha256_16: str
) -> bytes:
    return encode_record(REC_TAIL, manifest_id, item_count, crc32_hex, sha256_16)


def build_manifest_bytes(
    manifest_id: str,
    zone: str,
    items: Sequence[Item],
    *,
    crc_override: str | None = None,
    sha_override: str | None = None,
    count_override: int | None = None,
) -> bytes:
    """构造一个完整、合法（或按覆盖参数构造坏尾签）的舱单字节串。

    ``crc_override/sha_override/count_override`` 用于制造尾签损坏的样本。
    """
    head = encode_head(manifest_id, zone, len(items))
    item_records = [encode_item(it) for it in items]
    crc, sha16 = digest_manifest_body(head, item_records)
    tail_count = len(items) if count_override is None else count_override
    tail = encode_tail(
        manifest_id,
        tail_count,
        crc_override or f"{crc:08x}",
        sha_override or sha16,
    )
    return head + RECORD_DELIM + b"".join(r + RECORD_DELIM for r in item_records) + tail + RECORD_DELIM


def build_stream(manifests: Sequence[bytes]) -> bytes:
    """把若干已编码舱单首尾拼接成一条字节流。"""
    return b"".join(manifests)


def flip_body_byte(data: bytes, rng: random.Random, *, where: str = "item") -> bytes:
    """在**舱单体**区域翻转一个载荷字节（用于制造坏校验，且不破坏定界结构）。

    只在 ITEM/HEAD 记录的可打印 ASCII/UTF-8 载荷中选字节，并用
    ``XOR 0x01`` 的方式改动，避免意外引入定界符字节。
    """
    out = bytearray(data)
    # 找到第一个 ITEM 记录体区间（HEAD 之后、TAIL 之前）。
    head_end = out.find(RECORD_DELIM)
    tail_pos = out.find(("TAIL" + FIELD_SEP).encode("utf-8"))
    if where == "head":
        lo, hi = 0, head_end
    else:
        item_marker = ("ITEM" + FIELD_SEP).encode("utf-8")
        first_item = out.find(item_marker, head_end)
        lo = first_item
        hi = tail_pos if tail_pos > 0 else len(out)
    candidates = [i for i in range(lo, hi) if out[i] not in (0x0A, 0x1F, 0x09)]
    if not candidates:
        raise ProtocolError("没有可翻转的载荷字节")
    pos = rng.choice(candidates)
    out[pos] ^= 0x01
    return bytes(out)


# --------------------------------------------------------------------------- #
# 全文直解参考预言机
# --------------------------------------------------------------------------- #

def _decode_record(rec: bytes) -> list[str] | None:
    try:
        return rec.decode("utf-8").split(FIELD_SEP)
    except UnicodeDecodeError:
        return None


def direct_parse(data: bytes) -> DirectResult:
    """与增量消费器完全独立的参考实现：先按定界符整体切分，再逐记录解读。

    它返回每个舱单的语义文档与尾签核验结论，是“各种劈分与全文直解一致”
    验收所对照的基准。
    """
    parts = data.split(RECORD_DELIM)
    records_seen = 0
    docs: list[ManifestDoc] = []

    # split 后，除最后一段外，每一段都是“被定界符终结的完整记录”。
    complete = parts[:-1]
    residual = parts[-1]
    residual_offset = len(data) - len(residual)

    cur_type: str | None = None
    cur_mid = cur_zone = None
    cur_declared = -1
    cur_items: list[Item] = []
    cur_digest: BodyDigest | None = None
    cur_head_offset = -1
    cur_record_start = 0
    consumed = 0

    def _finish_bad(reason: str, *, tail_present: bool, tail_offset: int = -1,
                    tail_count: int | None = None, crc_exp=None, sha_exp=None,
                    crc_act=None, sha_act=None, count_ok: bool = False) -> None:
        if cur_mid is None:
            return
        docs.append(
            ManifestDoc(
                manifest_id=cur_mid,
                zone=cur_zone or "",
                items=tuple(cur_items),
                declared_count=cur_declared,
                tail_count=tail_count,
                crc32_expected=crc_exp,
                sha256_16_expected=sha_exp,
                crc32_actual=crc_act,
                sha256_16_actual=sha_act,
                checksum_ok=False,
                count_ok=count_ok,
                tail_present=tail_present,
                reject_reason=reason,
                head_offset=cur_head_offset,
                tail_offset=tail_offset,
                raw_body_len=cur_digest.bytes_covered if cur_digest else 0,
            )
        )

    for rec in complete:
        records_seen += 1
        rec_start = consumed
        consumed += len(rec) + DELIM_LEN
        fields = _decode_record(rec)
        if fields is None:
            # 完整记录却无法 UTF-8 解码：若在舱单内，整舱坏。
            if cur_mid is not None:
                _finish_bad(REASON_INVALID_UTF8, tail_present=False)
                cur_type = None
                cur_mid = None
                cur_items = []
                cur_digest = None
            continue
        rtype = fields[0]
        if rtype == REC_HEAD:
            # 上一个舱单有头无尾（残流中夹了新头）→ 记为不完整。
            if cur_mid is not None:
                _finish_bad(REASON_INCOMPLETE, tail_present=False)
            try:
                cur_mid = fields[1]
                cur_zone = fields[2]
                cur_declared = int(fields[3])
            except (IndexError, ValueError):
                cur_mid = None
                continue
            cur_items = []
            cur_digest = BodyDigest()
            cur_digest.add_record(rec)
            cur_head_offset = rec_start
            cur_type = REC_HEAD
        elif rtype == REC_ITEM:
            if cur_mid is None or cur_digest is None:
                continue
            cur_digest.add_record(rec)
            try:
                item = Item(
                    seq=int(fields[1]),
                    name=fields[2],
                    category=fields[3],
                    weight_kg=int(fields[4]),
                    qty=int(fields[5]),
                )
            except (IndexError, ValueError):
                _finish_bad(REASON_MALFORMED, tail_present=False)
                cur_mid = None
                cur_digest = None
                cur_items = []
                continue
            cur_items.append(item)
            cur_type = REC_ITEM
        elif rtype == REC_TAIL:
            if cur_mid is None:
                continue
            try:
                t_mid = fields[1]
                t_count = int(fields[2])
                crc_exp = int(fields[3], 16)
                sha_exp = fields[4]
            except (IndexError, ValueError):
                _finish_bad(REASON_MALFORMED, tail_present=True, tail_offset=rec_start)
                cur_mid = None
                cur_digest = None
                cur_items = []
                continue
            crc_act = cur_digest.crc32() if cur_digest else 0
            sha_act = cur_digest.sha256_16() if cur_digest else ""
            checksum_ok = (crc_act == crc_exp) and (sha_act == sha_exp)
            count_ok = (t_count == len(cur_items)) and (cur_declared == len(cur_items) == t_count)
            reason = None
            if t_mid != cur_mid:
                reason = REASON_TAIL_MID
            elif not count_ok:
                reason = REASON_COUNT
            elif not checksum_ok:
                reason = REASON_CHECKSUM
            docs.append(
                ManifestDoc(
                    manifest_id=cur_mid,
                    zone=cur_zone or "",
                    items=tuple(cur_items),
                    declared_count=cur_declared,
                    tail_count=t_count,
                    crc32_expected=crc_exp,
                    sha256_16_expected=sha_exp,
                    crc32_actual=crc_act,
                    sha256_16_actual=sha_act,
                    checksum_ok=checksum_ok,
                    count_ok=count_ok,
                    tail_present=True,
                    reject_reason=reason,
                    head_offset=cur_head_offset,
                    tail_offset=rec_start,
                    raw_body_len=cur_digest.bytes_covered if cur_digest else 0,
                )
            )
            cur_mid = None
            cur_digest = None
            cur_items = []
            cur_type = REC_TAIL
        else:
            if cur_mid is not None:
                _finish_bad(REASON_UNKNOWN_TYPE, tail_present=False)
                cur_mid = None
                cur_digest = None
                cur_items = []

    if cur_mid is not None:
        _finish_bad(REASON_INCOMPLETE, tail_present=False)

    return DirectResult(
        manifests=tuple(docs),
        residual=residual,
        residual_offset=residual_offset,
        records_seen=records_seen,
    )


# --------------------------------------------------------------------------- #
# 语料生成与分片
# --------------------------------------------------------------------------- #

def _weighted_category(rng: random.Random) -> str:
    codes = [c for c, w in CATEGORY_WEIGHTS]
    weights = [w for _, w in CATEGORY_WEIGHTS]
    return rng.choices(codes, weights=weights, k=1)[0]


def make_item(rng: random.Random, seq: int, manifest_index: int) -> Item:
    rare = rng.choice(RARE_NAME_POOL)
    attr = rng.choice(_NAME_ATTRS)
    handling = rng.choice(_HANDLING)
    route = rng.choice(_ROUTES)
    flight = f"{rng.choice(('CA', 'MU', 'CZ', 'CX', 'EK'))}{rng.randint(1000, 9999)}"
    batch = rng.randint(1000, 9999)
    # 序列号保证同舱单内品名可区分；长品名混入生僻字、中文储运要求与
    # ASCII 航线/航班/批号，字节分布接近真实口岸舱单，总量约 3.2 MiB。
    name = (
        f"{rare}-{attr}-{handling}-{route}-{flight}-"
        f"M{manifest_index:04d}I{seq:02d}-B{batch}"
    )
    category = _weighted_category(rng)
    weight = rng.randint(1, 2400)          # kg
    qty = rng.randint(1, 60)
    return Item(seq=seq, name=name, category=category, weight_kg=weight, qty=qty)


def iter_corpus_manifests(
    manifest_count: int = 4000,
    *,
    seed: int = 20261210,
    min_items: int = 4,
    max_items: int = 12,
    bad_manifest_indices: Iterable[int] = (),
):
    """逐舱生成语料：yield ``(index, manifest_id, zone, items, manifest_bytes)``。

    调用方可以逐舱处理/分片，不必把整条 ~3 MiB 流与全部货项结构同时留在
    内存里（压测 RSS 探针使用）。
    """
    rng = random.Random(seed)
    bad = set(bad_manifest_indices)
    for mi in range(manifest_count):
        mid = f"ACM{mi + 1:05d}"
        zone = ZONES[mi % len(ZONES)] if rng.random() < 0.7 else rng.choice(ZONES)
        n = rng.randint(min_items, max_items)
        items = [make_item(rng, seq + 1, mi + 1) for seq in range(n)]
        mb = build_manifest_bytes(mid, zone, items)
        if mi in bad:
            mb = flip_body_byte(mb, rng)
        yield mi, mid, zone, items, mb


def generate_corpus(
    manifest_count: int = 4000,
    *,
    seed: int = 20261210,
    min_items: int = 4,
    max_items: int = 12,
    bad_manifest_indices: Iterable[int] = (),
) -> tuple[bytes, list[list[Item]], list[str]]:
    """生成验收语料。

    返回 ``(stream_bytes, items_per_manifest, zones)``。
    ``bad_manifest_indices`` 中的舱单会被注入坏尾签（体字节被翻转），
    用于大规模坏校验拒收演练；默认全部合法。
    """
    chunks: list[bytes] = []
    all_items: list[list[Item]] = []
    zones: list[str] = []
    for _mi, _mid, zone, items, mb in iter_corpus_manifests(
        manifest_count,
        seed=seed,
        min_items=min_items,
        max_items=max_items,
        bad_manifest_indices=bad_manifest_indices,
    ):
        chunks.append(mb)
        all_items.append(items)
        zones.append(zone)
    return build_stream(chunks), all_items, zones


def iter_corpus_segments(
    manifest_count: int = 4000,
    *,
    seed: int = 20261210,
    segments_per_manifest: int = 8,
) -> Iterator[bytes]:
    """把每舱切成固定数量的段并逐段产出：4000 舱 × 8 段 = 32000 段。

    切点在舱内任意位置（可能劈开汉字/定界符），且全程不物化整条流。
    """
    for _mi, _mid, _zone, _items, mb in iter_corpus_manifests(manifest_count, seed=seed):
        for seg in split_into_n(mb, segments_per_manifest):
            yield seg


def split_into_n(data: bytes, n: int) -> list[bytes]:
    """把字节流尽量均分成 ``n`` 段（各段长度差不超过 1）。

    这是“三万二千段”压测使用的确定性切分；切点任意，天然可能劈开
    汉字与定界符。
    """
    if n <= 0:
        raise ValueError("n must be positive")
    total = len(data)
    base, rem = divmod(total, n)
    out: list[bytes] = []
    pos = 0
    for i in range(n):
        size = base + (1 if i < rem else 0)
        out.append(data[pos:pos + size])
        pos += size
    return out


def iter_byte_chunks(data: bytes) -> Iterator[bytes]:
    """逐字节慢滴：每次产出 1 字节切片（临时对象，不囤积）。"""
    for i in range(len(data)):
        yield data[i:i + 1]


def iter_fixed_chunks(data: bytes, size: int) -> Iterator[bytes]:
    for i in range(0, len(data), size):
        yield data[i:i + size]
