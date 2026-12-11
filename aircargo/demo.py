"""``python -m aircargo demo`` 的中文情景演示：把任务故事线在真实组件上跑一遍。"""

from __future__ import annotations

import random

from .consumer import ManifestConsumer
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
from .pipeline import run_stream, simulate_break_resume
from .protocol import Item, build_manifest_bytes, generate_corpus, split_into_n


def _line(char: str = "─", n: int = 68) -> str:
    return char * n


def run_demo() -> None:
    print(_line("="))
    print("口岸货运舱单流消费器 × 放行台 · 情景演示")
    print(_line("="))

    # 1) 一份含生僻汉字的合法舱单，故意逐字节喂入（模拟慢滴 + 汉字腰斩）。
    items = [
        Item(1, "𪚥字高纯钽粉-出口专运", "PREC", 320, 12),
        Item(2, "龘牌稀土永磁体-口岸中转", "BAT", 88, 4),
        Item(3, "普通航空钢材", "GEN", 2400, 1),
    ]
    data = build_manifest_bytes("DEMO-0001", "Z-A", items)
    print("\n[1] 收进舱单 DEMO-0001（含 𪚥/龘 生僻字），逐字节慢滴：")
    consumer = ManifestConsumer()
    previews = []
    all_events: list[dict] = []
    for b in data:
        evs = consumer.feed(bytes([b]))
        all_events.extend(evs)
        for ev in evs:
            if ev["type"] == "item_preview":
                previews.append(ev)
                print(f"    · 首屏预览露头 @字节 {ev['preview_offset']:>4}: "
                      f"#{ev['seq']} {ev['name']}（{ev['category_label']} {ev['weight_kg']}kg）")
    all_events.extend(consumer.finish())
    verified_ev = next((e for e in all_events if e["type"] == "manifest_verified"), None)
    if verified_ev is not None:
        print(f"    · 尾签闭环 @字节 {verified_ev['offset']}: CRC={verified_ev['crc32']} "
              f"SHA={verified_ev['sha256_16']} → 整舱 {verified_ev['item_count']} 件入放行账")
    first_preview = previews[0]["preview_offset"]
    tail_start = verified_ev["tail_start_offset"] if verified_ev else -1
    print(f"    · 首个预览字节 {first_preview} < 尾签起始 {tail_start}："
          "预览可看，账要等验闭。")

    # 2) 坏尾签舱单：预览照样露头，但整舱拒收隔离。
    bad = bytearray(data)
    rng = random.Random(7)
    from .protocol import flip_body_byte
    bad_data = flip_body_byte(build_manifest_bytes("DEMO-BAD", "Z-A", items), rng)
    run_bad = run_stream(bad_data, split_into_n(bad_data, 13))
    print("\n[2] 尾签损坏舱单 DEMO-BAD（13 段任意劈分）：")
    for ev in run_bad.events:
        if ev["type"] == "item_preview":
            print(f"    · 预览露头（仅屏幕）: {ev['name']}")
        elif ev["type"] == "manifest_rejected":
            print(f"    · 整舱退回隔离: {ev['reason']} —— {ev['detail'][:80]}")
    print(f"    · 放行账入账舱单 = {run_bad.ledger.commit_count}（应为 0）")

    # 3) 断点续接：120 舱语料，在第 61 舱内部断链。
    corpus, _, _ = generate_corpus(120, seed=11)
    from .protocol import direct_parse
    cut = direct_parse(corpus).manifests[60].head_offset + 120
    resume = simulate_break_resume(corpus, cut)
    print("\n[3] 断链 + 偏移标记续读（120 舱语料）：")
    print(f"    · 断链点 {resume.cut_offset}，标记恢复点 {resume.resume_offset}，"
          f"续读重扫 {resume.overlap_bytes} 字节")
    print(f"    · 账一致={resume.ledger_matches}，漏项={len(resume.missing_keys)}，"
          f"重记={resume.duplicate_commits}，事件等价="
          f"{resume.continuation_trace_matches and resume.recovery_digest_matches_suffix}")

    # 4) 放行台四场景。
    print("\n[4] 口岸放行台三表联查：")
    emb = EmbargoTable({"FWKS": "烟花爆竹属危化品禁运表"})
    cap = ZoneCapacityTable({"Z-A": 500, "Z-B": 100_000})
    reg = ManifestRegistry()
    desk = ReleaseDesk(emb, cap, reg, clock=lambda: 1700000000.0)

    def desk_flow(mid: str, zone: str, its: list[Item], *, mutate=None):
        blob = build_manifest_bytes(mid, zone, its)
        run = run_stream(blob, [blob], registry=reg)
        cm = run.ledger.get(mid)
        if mutate:
            mutate()
        d = desk.release(Shipment(mid, cm.items[0], zone))
        tag = {"ISSUED": "出单", DETAINED: "暂扣", REJECTED_EMBARGO: "禁运驳回",
               REJECTED_CAPACITY: "库容驳回"}.get(d.status, d.status)
        slip = f" 凭条 {d.slip.slip_no}" if d.slip else ""
        print(f"    · {mid} → {tag}{slip}：{d.reason[:96]}")
        return d, cm

    d_ok, cm_ok = desk_flow("DEMO-OK", "Z-A", [Item(1, "航空钢材", "GEN", 300, 1)])
    reg.mark_tail_damaged("DEMO-OK", "尾签复算受损")
    d_flip = desk.release(Shipment("DEMO-OK", cm_ok.items[0], "Z-A"))
    print(f"    · DEMO-OK 验闭翻脸 → {d_flip.status}：{d_flip.reason[:80]}")
    old_slip = desk.get_slip(d_ok.slip.slip_no)
    print(f"    · 老凭条 {d_ok.slip.slip_no} 快照哈希不变、仍留存："
          f"{old_slip.snapshot_hash[:16]}…（当前凭条总数 {len(desk.slips)}）")
    desk_flow("DEMO-FW", "Z-A", [Item(1, "烟花爆竹", "FWKS", 120, 1)])
    cap.set_remaining("Z-A", 0)
    desk_flow("DEMO-CAP", "Z-A", [Item(1, "精密仪器", "PREC", 800, 1)])
    desk_flow("DEMO-NB", "Z-B", [Item(1, "隔壁仓充裕货", "GEN", 90_000, 1)])

    print("\n" + _line("="))
    print("演示完成：预览早于尾字节；验闭才落账；坏舱整退；续读不漏不重；")
    print("放行台状态准确，老凭条快照永久留存。运行 `python -m aircargo acceptance`")
    print("可获得含 32000 段/4000 舱单/计时/ RSS /重扫字节的完整指标报告。")
    print(_line("="))
