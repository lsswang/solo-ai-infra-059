"""消费器抗劈分等价性：逐字节、全切点穷举、跨汉字/跨定界符、任意多片。"""

import random

import pytest

from aircargo.consumer import (
    ManifestConsumer,
    first_preview_offset,
    preview_before_tail,
    trace_digest,
)
from aircargo.protocol import (
    RECORD_DELIM,
    Item,
    build_manifest_bytes,
    generate_corpus,
    iter_fixed_chunks,
    split_into_n,
)


def drive(data, chunks, *, strategy="compact_items"):
    c = ManifestConsumer(strategy=strategy)
    events = []
    for chunk in chunks:
        events.extend(c.feed(chunk))
    events.extend(c.finish())
    return events, c


def whole_events(data):
    return drive(data, [data])[0]


def short_messages():
    """一组覆盖生僻字/四字节/多货/多舱/极简的短报文。"""
    out = []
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
        ("tiny", [Item(1, "货", "GEN", 1, 1)]),
        ("long-name", [Item(1, "龘牌稀土永磁体-出口专运-防潮防震-PVG-FRA-CA1234-M0001I01-B1234",
                            "PREC", 999, 7)]),
    ]
    for name, items in fixtures:
        out.append((name, build_manifest_bytes(f"S-{name.upper()}", "Z-A", items)))
    m1 = build_manifest_bytes("S-MULTI-1", "Z-B", [Item(1, "跨舱甲𪚥", "GEN", 100, 1)])
    m2 = build_manifest_bytes("S-MULTI-2", "Z-C", [Item(1, "跨舱乙龘", "CHEM", 200, 2)])
    out.append(("multi-manifest", m1 + m2))
    return out


@pytest.mark.parametrize("name,msg", short_messages(), ids=[n for n, _ in short_messages()])
def test_exhaustive_single_cuts_are_equivalent_to_whole(name, msg):
    """短报文每个切点 k=1..len-1 切成两片，事件指纹必须与全文直解一致。"""
    ref = trace_digest(whole_events(msg))
    expected_verified = 2 if name == "multi-manifest" else 1
    for k in range(1, len(msg)):
        events, c = drive(msg, [msg[:k], msg[k:]])
        assert trace_digest(events) == ref, f"{name} cut {k} 事件不一致"
        assert c.verified_count == expected_verified
        assert c.rejected_count == 0


@pytest.mark.parametrize("name,msg", short_messages(), ids=[n for n, _ in short_messages()])
def test_byte_drip_with_empty_blocks_equivalent(name, msg):
    """逐字节慢滴，且每字节前后插入零长空块。"""
    ref = trace_digest(whole_events(msg))
    c = ManifestConsumer()
    events = []
    events.extend(c.feed(b""))
    for b in msg:
        events.extend(c.feed(bytes([b])))
        events.extend(c.feed(b""))
    events.extend(c.finish())
    assert trace_digest(events) == ref
    assert c.rejected_count == 0


def test_empty_chunks_never_perturb():
    msg = build_manifest_bytes("E-EMPTY", "Z-A", [Item(1, "空块测试", "GEN", 1, 1)])
    ref = trace_digest(whole_events(msg))
    events, c = drive(msg, [b"", b"", msg[:10], b"", msg[10:40], b"", msg[40:], b""])
    assert trace_digest(events) == ref
    assert c.verified_count == 1


def test_exact_event_dicts_are_chunk_invariant():
    """不仅指纹相同：事件字典（含绝对偏移）在不同切法下逐字相等。"""
    msg = build_manifest_bytes("E-EXACT", "Z-A", [
        Item(1, "𪚥品名", "PREC", 12, 3),
        Item(2, "龘品名", "GEN", 34, 5),
    ])
    whole = whole_events(msg)
    cut = len(msg) // 2
    split_events, _ = drive(msg, [msg[:cut], msg[cut:]])
    assert split_events == whole
    byte_events, _ = drive(msg, [msg[i:i + 1] for i in range(len(msg))])
    assert byte_events == whole


def test_cut_inside_four_byte_char_restores_name():
    msg = build_manifest_bytes("E-ASTRAL", "Z-A", [Item(1, "测试𪚥品名", "GEN", 1, 1)])
    char = "𪚥".encode("utf-8")
    pos = msg.find(char)
    assert pos >= 0 and len(char) == 4
    for gap in range(1, 4):  # 在四字节内部的 3 个间隙各切一次
        cut = pos + gap
        events, c = drive(msg, [msg[:cut], msg[cut:]])
        previews = [e for e in events if e["type"] == "item_preview"]
        assert len(previews) == 1
        assert previews[0]["name"] == "测试𪚥品名"
        assert c.verified_count == 1


def test_cut_between_split_two_byte_delimiter_frames_correctly():
    msg = build_manifest_bytes("E-DELIM", "Z-B", [Item(1, "分隔符劈开", "GEN", 1, 1)])
    positions = []
    start = 0
    while True:
        i = msg.find(RECORD_DELIM, start)
        if i < 0:
            break
        positions.append(i)
        start = i + 1
    assert positions  # 至少有 HEAD/ITEM/TAIL 三个定界符
    for pos in positions:
        cut = pos + 1  # 恰好切在 '\n' 与 '\x1f' 之间
        events, c = drive(msg, [msg[:cut], msg[cut:]])
        assert c.verified_count == 1, f"定界符在 {pos} 被劈后未验闭"
        assert c.rejected_count == 0
        assert trace_digest(events) == trace_digest(whole_events(msg))


def test_preview_offset_is_first_item_end_and_strictly_before_tail():
    msg = build_manifest_bytes("E-PREVIEW", "Z-A", [
        Item(1, "首件", "GEN", 10, 1),
        Item(2, "次件", "GEN", 20, 2),
    ])
    events = whole_events(msg)
    fp = first_preview_offset(events)
    previews = [e for e in events if e["type"] == "item_preview"]
    assert fp == previews[0]["end_offset"] == previews[0]["preview_offset"]
    verified = next(e for e in events if e["type"] == "manifest_verified")
    assert fp < verified["tail_start_offset"] < verified["end_offset"]
    assert preview_before_tail(events) is True


def test_preview_emits_before_tail_bytes_are_fed_under_byte_drip():
    """逐字节喂入时，首个预览事件在“第一件定界符最后一字节”喂入当刻产生，
    此刻尾签首字节尚未进入消费器（单件舱偏移上 fp == tail_start，
    但按喂入次序预览严格早于尾字节）。"""
    msg = build_manifest_bytes("E-TIMING", "Z-A", [Item(1, "时序", "GEN", 1, 1)])
    c = ManifestConsumer()
    first_preview_feed_index = None
    for i, b in enumerate(msg, start=1):
        evs = c.feed(bytes([b]))
        if any(e["type"] == "item_preview" for e in evs) and first_preview_feed_index is None:
            first_preview_feed_index = i
            fed_at_preview = c.fed_offset
    c.finish()
    whole = whole_events(msg)
    fp = first_preview_offset(whole)
    tail_start = next(e for e in whole if e["type"] == "manifest_verified")["tail_start_offset"]
    # 预览恰在第 fp 个字节喂完时产生（fp = ITEM 定界符结束的 exclusive 偏移）
    assert first_preview_feed_index == fp
    assert fed_at_preview == fp
    # 偏移边界：ITEM 结束位置 == TAIL 首字节位置（紧邻），但 TAIL 首字节
    # 是第 tail_start+1 个喂入字节，晚于预览触发的第 fp 次 feed。
    assert fp == tail_start
    assert first_preview_feed_index < tail_start + 1
    assert preview_before_tail(whole) is True

    # 多货舱则是严格的偏移超前：首件预览远早于尾签
    multi = build_manifest_bytes("E-TIMING2", "Z-A", [
        Item(1, "首件", "GEN", 1, 1), Item(2, "次件", "GEN", 2, 1),
        Item(3, "末件", "GEN", 3, 1)])
    ev2 = whole_events(multi)
    fp2 = first_preview_offset(ev2)
    ts2 = next(e for e in ev2 if e["type"] == "manifest_verified")["tail_start_offset"]
    assert fp2 < ts2
    assert preview_before_tail(ev2) is True


@pytest.mark.parametrize("chunk_size", [1, 2, 3, 7, 16, 64, 4096])
def test_medium_corpus_fixed_chunks_match_whole(chunk_size):
    data, _, _ = generate_corpus(60, seed=101)
    ref = trace_digest(whole_events(data))
    events, c = drive(data, list(iter_fixed_chunks(data, chunk_size)))
    assert trace_digest(events) == ref
    assert c.verified_count == 60


def test_medium_corpus_random_cuts_match_whole():
    data, _, _ = generate_corpus(80, seed=102)
    rng = random.Random(7)
    chunks = []
    pos = 0
    while pos < len(data):
        size = rng.randint(1, 120)
        chunks.append(data[pos:pos + size])
        pos += size
    ref = trace_digest(whole_events(data))
    events, c = drive(data, chunks)
    assert trace_digest(events) == ref
    assert c.verified_count == 80


def test_full_scale_32000_segments_byte_and_4k_all_fingerprint_equal():
    """32000 段 / 4000 舱单 / 约 3 MiB：所有喂法事件指纹同一。"""
    data, _, _ = generate_corpus(4000, seed=20261210)
    ref = trace_digest(whole_events(data))

    seg_events, seg_c = drive(data, split_into_n(data, 32000))
    assert trace_digest(seg_events) == ref
    assert seg_c.verified_count == 4000

    byte_events, byte_c = drive(data, (data[i:i + 1] for i in range(len(data))))
    assert trace_digest(byte_events) == ref
    assert byte_c.verified_count == 4000

    k4_events, k4_c = drive(data, iter_fixed_chunks(data, 4096))
    assert trace_digest(k4_events) == ref
    assert k4_c.verified_count == 4000

    assert first_preview_offset(seg_events) > 0
    assert preview_before_tail(seg_events)
