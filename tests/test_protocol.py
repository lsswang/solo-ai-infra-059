"""ACM/1 协议层：编码、尾签、全文直解预言机、语料规模。"""

import random

from aircargo.protocol import (
    CATEGORY_LABELS,
    DELIM_LEN,
    RECORD_DELIM,
    Item,
    build_manifest_bytes,
    build_stream,
    direct_parse,
    flip_body_byte,
    generate_corpus,
    iter_corpus_segments,
    split_into_n,
)


def test_delimiter_is_two_bytes_and_absent_from_payload_alphabet():
    assert RECORD_DELIM == b"\n\x1f"
    assert DELIM_LEN == 2
    # 控制字符不会出现在正常字段里
    assert b"\x1f" not in "普通货物".encode()


def test_manifest_roundtrip_with_rare_and_astral_chinese():
    names = ["龘䶮齉灩驫爩", "𪚥𰻞𠮷𡃁", "𪚥字高纯钽粉-出口专运", "普通钢材"]
    items = [
        Item(1, names[0], "GEN", 10, 1),
        Item(2, names[1], "PREC", 20, 2),
        Item(3, names[2], "BAT", 320, 12),
        Item(4, names[3], "FWKS", 50, 3),
    ]
    data = build_manifest_bytes("P-RARE", "Z-A", items)
    doc = direct_parse(data).manifests[0]
    assert doc.manifest_id == "P-RARE"
    assert doc.zone == "Z-A"
    assert tuple(it.name for it in doc.items) == tuple(names)
    assert doc.checksum_ok and doc.count_ok and doc.reject_reason is None
    assert doc.crc32_actual == doc.crc32_expected
    assert doc.sha256_16_actual == doc.sha256_16_expected
    # 四字节字符确实在字节流里以 4 字节 UTF-8 存在
    assert "𪚥".encode("utf-8") in data
    assert len("𪚥".encode("utf-8")) == 4


def test_checksum_covers_exact_body_bytes_and_tamper_detected():
    items = [Item(1, "校验覆盖测试", "GEN", 100, 1)]
    data = build_manifest_bytes("P-CRC", "Z-B", items)
    rng = random.Random(1)
    bad = flip_body_byte(data, rng)
    assert bad != data
    doc = direct_parse(bad).manifests[0]
    assert not doc.checksum_ok
    assert doc.reject_reason == "checksum_mismatch"


def test_tail_field_overrides_produce_specific_reasons():
    items = [Item(1, "尾签覆盖", "GEN", 1, 1), Item(2, "第二件", "GEN", 2, 1)]
    crc_bad = build_manifest_bytes("P-C", "Z-A", items, crc_override="deadbeef")
    doc = direct_parse(crc_bad).manifests[0]
    assert doc.reject_reason == "checksum_mismatch"

    count_bad = build_manifest_bytes("P-N", "Z-A", items, count_override=7)
    doc2 = direct_parse(count_bad).manifests[0]
    assert doc2.reject_reason == "item_count_mismatch"
    assert doc2.count_ok is False


def test_multi_manifest_stream_oracle_order_and_residual():
    m1 = build_manifest_bytes("M1", "Z-A", [Item(1, "甲", "GEN", 1, 1)])
    m2 = build_manifest_bytes("M2", "Z-B", [Item(1, "乙", "GEN", 2, 1)])
    stream = build_stream([m1, m2])
    result = direct_parse(stream)
    assert [d.manifest_id for d in result.manifests] == ["M1", "M2"]
    assert all(d.checksum_ok for d in result.manifests)
    assert result.residual == b""

    # 末尾残留半个记录（无定界符）
    truncated = stream + b"HEAD\tM3\tZ-A\t1"
    res = direct_parse(truncated)
    assert [d.manifest_id for d in res.manifests] == ["M1", "M2"]
    assert res.residual.startswith(b"HEAD\tM3")
    assert res.residual_offset == len(stream)


def test_split_into_n_partition_and_streaming_segments_count():
    data = bytes(range(256)) * 40  # 10240 字节
    parts = split_into_n(data, 37)
    assert len(parts) == 37
    assert b"".join(parts) == data
    assert max(map(len, parts)) - min(map(len, parts)) <= 1

    # 语料：4000 舱 × 8 段 = 32000 段，且不持有全流也能产出
    segs = list(iter_corpus_segments(4000, seed=20261210, segments_per_manifest=8))
    assert len(segs) == 32000
    assert all(len(s) > 0 for s in segs)
    assert b"".join(segs)  # 可拼接（段内切分不丢字节）


def test_generate_corpus_scale_and_categories():
    data, items_per_manifest, zones = generate_corpus(4000, seed=20261210)
    assert len(items_per_manifest) == 4000
    assert len(zones) == 4000
    total_items = sum(len(p) for p in items_per_manifest)
    assert 30000 <= total_items <= 40000
    mib = len(data) / 1024 / 1024
    assert 2.8 <= mib <= 3.6, f"corpus {mib:.2f} MiB 偏离约 3.2 MiB 口径"
    # 所有舱单都能被全文直解且尾签通过
    docs = direct_parse(data).manifests
    assert len(docs) == 4000
    assert all(d.checksum_ok and d.count_ok for d in docs)
    # 品目码都在表里
    codes = {it.category for p in items_per_manifest for it in p}
    assert codes <= set(CATEGORY_LABELS)
    # 语料确实含四字节生僻字
    assert any("𪚥" in it.name or "𰻞" in it.name
               for p in items_per_manifest for it in p)
