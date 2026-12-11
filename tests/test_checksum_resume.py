"""坏校验整舱拒收、末段残流、已确认舱单去重、断点偏移续接。"""

import random

import pytest

from aircargo.consumer import ManifestConsumer, trace_digest
from aircargo.desk import ManifestRegistry
from aircargo.ledger import ReleaseLedger
from aircargo.pipeline import run_stream, simulate_break_resume
from aircargo.protocol import (
    Item,
    build_manifest_bytes,
    direct_parse,
    flip_body_byte,
    generate_corpus,
    split_into_n,
)


def _bad_variants():
    items = [
        Item(1, "坏舱品名𪚥", "PREC", 100, 1),
        Item(2, "坏舱第二项", "GEN", 200, 2),
    ]
    base = build_manifest_bytes("BAD-1", "Z-A", items)
    rng = random.Random(99)
    return {
        "body_flip": flip_body_byte(base, rng),
        "crc_tamper": build_manifest_bytes(
            "BAD-1", "Z-A", items, crc_override="00000000"),
        "sha_tamper": build_manifest_bytes(
            "BAD-1", "Z-A", items, sha_override="0" * 16),
        "count_tamper": build_manifest_bytes(
            "BAD-1", "Z-A", items, count_override=9),
    }


@pytest.mark.parametrize("kind,data", list(_bad_variants().items()),
                         ids=list(_bad_variants().keys()))
def test_bad_manifest_rejected_whole_byte_and_all_cuts(kind, data):
    """坏尾签在任何劈分下都判同一拒收事件，且账上零货项。"""
    ref_run = run_stream(data, [data], collect_events=True)
    assert ref_run.ledger.commit_count == 0
    assert ref_run.consumer.rejected_count == 1
    rej = ref_run.consumer.rejected[0]
    assert rej.manifest_id == "BAD-1"
    assert rej.reason in ("checksum_mismatch", "item_count_mismatch")
    # 预览事件已经产生（屏幕可露头），但没有 manifest_verified
    types = [e["type"] for e in ref_run.events]
    assert "item_preview" in types
    assert "manifest_verified" not in types
    assert "manifest_rejected" in types

    # 逐字节等价
    c = ManifestConsumer()
    ev = []
    for b in data:
        ev.extend(c.feed(bytes([b])))
    ev.extend(c.finish())
    assert trace_digest(ev) == ref_run.event_digest

    # 穷举两切点等价
    for k in range(1, len(data)):
        c2 = ManifestConsumer()
        ev2 = c2.feed(data[:k])
        ev2.extend(c2.feed(data[k:]))
        ev2.extend(c2.finish())
        assert trace_digest(ev2) == ref_run.event_digest, f"{kind} cut {k}"


def test_bad_manifest_items_go_to_quarantine_not_ledger():
    data = _bad_variants()["body_flip"]
    run = run_stream(data, split_into_n(data, 11))
    assert len(run.consumer.rejected[0].items) == 2
    assert run.ledger.item_count == 0
    # 下一条合法舱单不受坏舱影响，照常验闭入账
    good = build_manifest_bytes("GOOD-AFTER-BAD", "Z-A", [Item(1, "后续好舱", "GEN", 1, 1)])
    combined = data + good
    run2 = run_stream(combined, [combined])
    assert run2.ledger.has("GOOD-AFTER-BAD")
    assert run2.ledger.commit_count == 1
    assert run2.consumer.rejected_count == 1


def test_trailing_residual_partial_manifest_does_not_crash_and_not_ledger():
    good = build_manifest_bytes("RES-OK", "Z-A", [Item(1, "完整舱", "GEN", 10, 1)])
    partial = build_manifest_bytes("RES-PART", "Z-B", [Item(1, "残舱𪚥", "GEN", 10, 1)])
    data = (good + partial)[: len(good) + len(partial) // 2]
    run = run_stream(data, split_into_n(data, 7), collect_events=True)
    assert run.ledger.has("RES-OK")
    assert not run.ledger.has("RES-PART")
    types = [e["type"] for e in run.events]
    assert "stream_residual" in types or "manifest_incomplete" in types
    assert run.consumer.verified_count == 1


def test_truncated_inside_item_record_reports_incomplete():
    msg = build_manifest_bytes("TRUNC", "Z-A", [Item(1, "被截断的品名", "GEN", 5, 1)])
    c = ManifestConsumer()
    events = c.feed(msg[: len(msg) - 30])  # 砍掉末尾若干字节
    events.extend(c.finish())
    assert c.verified_count == 0
    assert c.incomplete_count == 1
    assert any(e["type"] == "manifest_incomplete" for e in events)


def test_rereading_confirmed_manifest_is_idempotent_in_ledger():
    """同一已确认舱单重投：流层面再次验闭，但账不重记。"""
    msg = build_manifest_bytes("DUP-1", "Z-A", [Item(1, "去重", "GEN", 10, 1)])
    ledger = ReleaseLedger()
    registry = ManifestRegistry()
    r1 = run_stream(msg, [msg], ledger=ledger, registry=registry)
    r2 = run_stream(msg, [msg], ledger=ledger, registry=registry)
    assert r1.ledger is ledger and r2.ledger is ledger
    assert len(ledger) == 1
    assert ledger.item_count == 1
    assert ledger.duplicate_count == 1
    assert r2.consumer.verified_count == 1
    assert registry.state("DUP-1") == "VERIFIED_CLOSED"


def test_break_resume_mid_manifest_ledger_and_events_equivalent():
    data, _, _ = generate_corpus(90, seed=31)
    target = direct_parse(data).manifests[40]
    cut = target.head_offset + 60
    out = simulate_break_resume(data, cut)
    assert out.ledger_matches
    assert out.missing_keys == [] and out.extra_keys == []
    assert out.duplicate_commits == 0
    assert out.continuation_trace_matches       # 同器状态续读 → 全事件等价
    assert out.recovery_digest_matches_suffix   # 新器凭标记恢复 → 后缀等价
    assert out.resume_offset == target.head_offset
    assert out.overlap_bytes == 60             # 从舱头重扫到断链点的重叠
    assert out.reference_manifests == 90 and out.resumed_manifests == 90
    # 标记是可 JSON 化的纯数据
    import json
    json.dumps(out.marker, ensure_ascii=False)
    assert out.marker["open_manifest_id"] == f"ACM{41:05d}"


def test_break_resume_with_chunked_prefix_and_recovery():
    data, _, _ = generate_corpus(70, seed=41)
    target = direct_parse(data).manifests[30]
    cut = target.head_offset + 37
    out = simulate_break_resume(
        data, cut,
        chunk_prefix=split_into_n(data[:cut], 25),
        chunk_recovery=split_into_n(data[target.head_offset:], 40),
    )
    assert out.ledger_matches
    assert out.continuation_trace_matches
    assert out.recovery_digest_matches_suffix


def test_break_resume_byte_drip_prefix():
    data, _, _ = generate_corpus(50, seed=51)
    target = direct_parse(data).manifests[20]
    cut = target.head_offset + 15
    out = simulate_break_resume(
        data, cut,
        chunk_prefix=(data[i:i + 1] for i in range(cut)),
        chunk_recovery=split_into_n(data[target.head_offset:], 17),
    )
    assert out.ledger_matches
    assert out.continuation_trace_matches
    assert out.recovery_digest_matches_suffix


def test_break_resume_offset_digest_strategy_rescans_and_matches():
    data, _, _ = generate_corpus(60, seed=61)
    target = direct_parse(data).manifests[25]
    cut = target.head_offset + 80
    out = simulate_break_resume(data, cut, strategy="offset_digest")
    assert out.ledger_matches
    assert out.duplicate_commits == 0
    # 恢复的新消费器对续读范围内每个舱都借源回扫补读，重扫字节 > 0
    assert out.rescan_bytes_total > 0
    assert out.rescan_bytes_total == len(data) - target.head_offset


def test_break_resume_at_manifest_boundary_zero_overlap():
    data, _, _ = generate_corpus(40, seed=71)
    boundary = direct_parse(data).manifests[10].head_offset
    out = simulate_break_resume(data, boundary)
    assert out.ledger_matches
    assert out.overlap_bytes == 0
    assert out.resume_offset == boundary
    assert out.recovery_digest_matches_suffix
