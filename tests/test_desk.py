"""放行台：三表联查、四种状态、读新值、库容扣减、老凭条快照不可变、journal。"""

import json

import pytest

from aircargo.desk import (
    DETAINED,
    ISSUED,
    READY_TO_ISSUE,
    REJECTED_CAPACITY,
    REJECTED_EMBARGO,
    REJECTED_MANIFEST,
    REJECTED_ZONE,
    EmbargoTable,
    ManifestRegistry,
    ReleaseDesk,
    Shipment,
    ZoneCapacityTable,
    canonical_json,
    snapshot_hash,
)
from aircargo.ledger import ReleaseLedger
from aircargo.pipeline import run_stream
from aircargo.protocol import Item, build_manifest_bytes


@pytest.fixture
def station():
    embargo = EmbargoTable({"FWKS": "烟花爆竹属危化品禁运表"})
    capacity = ZoneCapacityTable({"Z-A": 500, "Z-B": 100_000})
    registry = ManifestRegistry()
    desk = ReleaseDesk(embargo, capacity, registry, clock=lambda: 1_700_000_000.0)
    return embargo, capacity, registry, desk


def _verified_item(registry, mid, zone, item):
    blob = build_manifest_bytes(mid, zone, [item])
    run = run_stream(blob, [blob], registry=registry)
    return run.ledger.get(mid).items[0]


def test_happy_issue_records_snapshot_and_deducts_capacity(station):
    embargo, capacity, registry, desk = station
    item = _verified_item(registry, "M-OK", "Z-A", Item(1, "航空钢材", "GEN", 300, 1))
    d = desk.release(Shipment("M-OK", item, "Z-A"))
    assert d.status == ISSUED and d.ok and d.slip is not None
    assert d.slip.slip_no == "AF-00000001"
    assert d.slip.capacity_before_kg == 500
    assert d.slip.capacity_after_kg == 200
    assert capacity.remaining("Z-A") == 200
    assert d.slip.snapshot_hash == snapshot_hash(d.slip.snapshot)
    assert d.slip.snapshot["capacity"]["after_kg"] == 200
    assert len(desk.slips) == 1


def test_manifest_flip_to_tail_damaged_detains_and_old_slip_unchanged(station):
    embargo, capacity, registry, desk = station
    item = _verified_item(registry, "M-FLIP", "Z-A", Item(1, "普通货", "GEN", 100, 1))
    d1 = desk.release(Shipment("M-FLIP", item, "Z-A"))
    slip = d1.slip
    before = json.dumps(slip.to_dict(), sort_keys=True, ensure_ascii=False)
    hash_before = slip.snapshot_hash

    # 验闭翻脸：尾签受损
    ver = registry.mark_tail_damaged("M-FLIP", "口岸复算尾签不一致")
    assert ver == 2  # 初次 register_verified 为 v1
    d2 = desk.release(Shipment("M-FLIP", item, "Z-A"))
    assert d2.status == DETAINED
    assert d2.code == "MANIFEST_TAIL_DAMAGED"
    assert "暂扣" in d2.reason and "尾签受损" in d2.reason
    assert d2.slip is None
    # 不新增凭条；老条快照逐字节不变
    assert len(desk.slips) == 1
    old = desk.get_slip(slip.slip_no)
    assert old.snapshot_hash == hash_before
    assert json.dumps(old.to_dict(), sort_keys=True, ensure_ascii=False) == before
    assert capacity.remaining("Z-A") == 400  # 第一张条扣了 100，暂扣不再扣


def test_manifest_not_verified_rejected(station):
    embargo, capacity, registry, desk = station
    item = Item(1, "来历不明舱单货", "GEN", 10, 1)
    d = desk.release(Shipment("M-UNKNOWN", item, "Z-A"))
    assert d.status == REJECTED_MANIFEST
    assert d.code == "MANIFEST_NOT_VERIFIED"
    assert len(desk.slips) == 0


def test_embargo_addition_blocks_only_newly_banned_category(station):
    embargo, capacity, registry, desk = station
    # 合法验闭的 FWKS 舱单；初始禁运表已含 FWKS，先换成“表为空”的台验证增补动作
    embargo.unban("FWKS")
    fw = _verified_item(registry, "M-FW", "Z-A", Item(1, "节日烟花爆竹", "FWKS", 120, 1))
    d_ok = desk.release(Shipment("M-FW", fw, "Z-A"))
    assert d_ok.status == ISSUED  # 未禁运时可出
    capacity_before = capacity.remaining("Z-A")

    # 单把品目塞进禁运表（用中文品目名归一）
    code = embargo.ban("烟花爆竹", "应急管控：烟花爆竹禁止航空运输")
    assert code == "FWKS"
    d_block = desk.release(Shipment("M-FW", fw, "Z-A"))
    assert d_block.status == REJECTED_EMBARGO
    assert d_block.code == "CATEGORY_EMBARGOED"
    assert "禁运" in d_block.reason and "烟花爆竹" in d_block.reason
    assert d_block.details["embargo_revision"] == embargo.revision
    # 驳回不扣库容、不出新条
    assert capacity.remaining("Z-A") == capacity_before
    assert len(desk.slips) == 1

    # 隔壁合规且吨位充裕的 Z-B 照常出单
    gen = _verified_item(registry, "M-NB", "Z-B", Item(1, "隔壁普通货𪚥", "GEN", 90_000, 1))
    d_nb = desk.release(Shipment("M-NB", gen, "Z-B"))
    assert d_nb.status == ISSUED and d_nb.slip.zone == "Z-B"


def test_capacity_insufficient_rejects_with_gap_and_no_deduction(station):
    embargo, capacity, registry, desk = station
    capacity.set_remaining("Z-A", 100)  # 把目标区剩余吨位扣到不够
    heavy = _verified_item(registry, "M-CAP", "Z-A", Item(1, "精密仪器", "PREC", 800, 1))
    d = desk.release(Shipment("M-CAP", heavy, "Z-A"))
    assert d.status == REJECTED_CAPACITY
    assert d.code == "INSUFFICIENT_CAPACITY"
    assert d.details["needed_kg"] == 800
    assert d.details["remaining_kg"] == 100
    assert d.details["shortfall_kg"] == 700
    assert "缺口 700 kg" in d.reason
    assert capacity.remaining("Z-A") == 100  # 拒绝不改账
    assert len(desk.slips) == 0


def test_desk_reads_latest_capacity_no_stale_value(station):
    embargo, capacity, registry, desk = station
    item = _verified_item(registry, "M-REFRESH", "Z-A", Item(1, "设备", "PREC", 600, 1))
    # 初始 500 → 600 不足
    d1 = desk.release(Shipment("M-REFRESH", item, "Z-A"))
    assert d1.status == REJECTED_CAPACITY
    rev_before = capacity.revision
    # 仓储系统推送新读值：补足到 1000（模拟“读旧值停滞”被排除）
    capacity.set_remaining("Z-A", 1000)
    assert capacity.revision > rev_before
    d2 = desk.release(Shipment("M-REFRESH", item, "Z-A"))
    assert d2.status == ISSUED
    assert d2.slip.capacity_after_kg == 400
    assert d2.slip.capacity_revision == capacity.revision
    assert d2.slip.snapshot["capacity"]["table_revision"] == capacity.revision


def test_unknown_zone_rejected(station):
    embargo, capacity, registry, desk = station
    item = _verified_item(registry, "M-Z", "Z-A", Item(1, "货", "GEN", 1, 1))
    d = desk.release(Shipment("M-Z", item, "Z-X"))
    assert d.status == REJECTED_ZONE
    assert "Z-X" in d.reason


def test_inspect_is_read_only(station):
    embargo, capacity, registry, desk = station
    item = _verified_item(registry, "M-INSP", "Z-A", Item(1, "查验货", "GEN", 100, 1))
    d = desk.inspect(Shipment("M-INSP", item, "Z-A"))
    assert d.status == READY_TO_ISSUE and d.ok
    assert d.slip is None
    assert capacity.remaining("Z-A") == 500
    assert len(desk.slips) == 0


def test_old_slips_remain_unchanged_after_all_table_mutations(station):
    embargo, capacity, registry, desk = station
    item = _verified_item(registry, "M-OLD", "Z-A", Item(1, "老凭条货物", "GEN", 100, 1))
    d = desk.release(Shipment("M-OLD", item, "Z-A"))
    slip_no = d.slip.slip_no
    frozen = json.dumps(d.slip.to_dict(), sort_keys=True, ensure_ascii=False)

    # 之后：禁运增补、库容扣减/改写、舱单翻脸，全部发生
    embargo.ban("GEN", "事后把普通货也禁了")
    capacity.set_remaining("Z-A", 0)
    registry.mark_tail_damaged("M-OLD", "事后尾签受损")

    old = desk.get_slip(slip_no)
    assert json.dumps(old.to_dict(), sort_keys=True, ensure_ascii=False) == frozen
    assert old.snapshot_hash == snapshot_hash(old.snapshot)
    # 老条快照里固化的仍是出条时的表版本与库容前后值
    assert old.capacity_before_kg == 500
    assert old.capacity_after_kg == 400
    assert old.manifest_state == "VERIFIED_CLOSED"
    assert old.embargo_revision == 1  # 出条时禁运表只有 FWKS（revision=1）


def test_journal_mode_persists_immutable_snapshots(tmp_path):
    journal = tmp_path / "slips.jsonl"
    embargo = EmbargoTable()
    capacity = ZoneCapacityTable({"Z-A": 1000})
    registry = ManifestRegistry(record_history=False)
    desk = ReleaseDesk(
        embargo, capacity, registry,
        slip_journal_path=str(journal),
        retain_slip_objects=False,
        keep_slip_index=False,
    )
    for i, (mid, name, w) in enumerate([
        ("J1", "journal货一", 10), ("J2", "journal货二𪚥", 20), ("J3", "journal货三", 30)
    ], start=1):
        item = _verified_item(registry, mid, "Z-A", Item(i, name, "GEN", w, 1))
        d = desk.release(Shipment(mid, item, "Z-A"))
        assert d.status == ISSUED
    desk.close_journal()

    lines = journal.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 3
    for line in lines:
        rec = json.loads(line)
        assert set(rec) == {"snapshot_hash", "snapshot"}
        assert rec["snapshot_hash"] == snapshot_hash(rec["snapshot"])
        assert rec["snapshot"]["slip_no"].startswith("AF-")
    assert desk.slips == [] and desk.slip_index == []
    assert desk.outcome_counts[ISSUED] == 3
    # journal 是 append-only：再次以追加方式打开不覆盖（路径存在即写句柄模式 w
    # 由调用方管理；这里校验文件内容可被独立重放核验）
    assert all(json.loads(l)["snapshot"]["manifest_id"] in {"J1", "J2", "J3"} for l in lines)


def test_decision_counts_include_rejections(station):
    embargo, capacity, registry, desk = station
    ok = _verified_item(registry, "C1", "Z-B", Item(1, "邻区货", "GEN", 10, 1))
    desk.release(Shipment("C1", ok, "Z-B"))
    fw = _verified_item(registry, "C2", "Z-A", Item(1, "烟花", "FWKS", 10, 1))
    desk.release(Shipment("C2", fw, "Z-A"))
    capacity.set_remaining("Z-A", 0)
    cap = _verified_item(registry, "C3", "Z-A", Item(1, "重货", "PREC", 999, 1))
    desk.release(Shipment("C3", cap, "Z-A"))
    assert desk.counts() == {
        ISSUED: 1, REJECTED_EMBARGO: 1, REJECTED_CAPACITY: 1
    }
