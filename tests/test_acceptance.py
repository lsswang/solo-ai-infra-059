"""交付指标测试：功能验收、三万二千段负载契约、36 MiB RSS、CLI 端到端。"""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from aircargo.benchmark import (
    BLOCK4K_LIMIT_S,
    RSS_LIMIT_MIB,
    SLOW_DRIP_LIMIT_S,
    load_matrix,
    run_acceptance,
)
from aircargo.protocol import iter_corpus_segments

ROOT = Path(__file__).resolve().parent.parent


def _run_isolated_subprocess(strategy: str, *, with_desk: bool = False) -> dict:
    """以独立进程运行探针（RSS/VmHWM 只反映探针自身），返回 JSON。"""
    import os
    cmd = [sys.executable, "-m", "aircargo.benchmark", "isolated", "--strategy", strategy]
    if with_desk:
        cmd.append("--with-desk")
    env = dict(os.environ)
    env["PYTHONPATH"] = str(ROOT)
    proc = subprocess.run(cmd, cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=240)
    assert proc.returncode == 0, proc.stderr[-3000:]
    return json.loads(proc.stdout.strip())


def test_functional_acceptance_all_checks_pass_without_load():
    report = run_acceptance(include_load=False)
    assert report["functional_ok"] is True
    failed = [c["id"] for c in report["functional_checks"] if not c["ok"]]
    assert failed == [], f"功能验收失败: {failed}"
    assert report["overall_ok"] is True


@pytest.mark.slow
def test_load_matrix_meets_all_contracts_and_metrics():
    m = load_matrix()
    c = m["corpus"]
    assert c["manifests"] == 4000
    assert c["segment_count"] == 32000
    assert 2.8 <= c["bytes_mib"] <= 3.6  # 约 3.2 MiB 口径

    # 等价性
    assert m["equivalence"]["all_equal"] is True
    assert m["checks"]["equivalence_all_modes"] is True
    assert m["checks"]["segmented_order_ok"] is True
    assert m["checks"]["segmented_4000_manifests"] is True

    # 预览字节数已上报且严格早于尾签
    fp = m["first_preview"]
    assert fp["first_preview_offset_bytes"] > 0
    assert fp["preview_before_tail"] is True

    # 时序硬指标（留足余量的断言写在 benchmark 阈值里）
    t = m["timing"]
    assert t["slow_drip_1byte_seconds"] < SLOW_DRIP_LIMIT_S
    assert t["block_4k_seconds"] < BLOCK4K_LIMIT_S
    assert t["segments_32000_consume_seconds"] < 5.0

    # 连账结果
    lr = m["load_run"]
    assert lr["verified"] == 4000
    assert lr["ledger"]["manifests"] == 4000
    assert lr["ledger"]["duplicate_commits"] == 0
    assert lr["desk"] is not None
    assert lr["desk"]["journal_lines"] == lr["desk"]["outcome_counts"]["ISSUED"]
    assert m["checks"]["desk_journal_complete"] is True

    # 断点续接
    assert m["resume"]["mid_manifest"]["ledger_matches"] is True
    assert m["resume"]["mid_manifest"]["overlap_rescan_bytes"] == 200
    assert m["resume"]["boundary"]["overlap_rescan_bytes"] == 0
    assert m["checks"]["resume_mid_ledger_match"] is True

    # 内存策略取舍数据
    mem = m["memory"]
    assert mem["compact_rescan_bytes"] == 0
    assert mem["offset_digest_rescan_bytes"] == c["bytes"]

    # 库内矩阵检查全部为真（RSS 权威判定在独立进程探针/CLI）
    assert all(m["checks"].values()), m["checks"]


def test_streaming_segment_source_is_exactly_32000():
    segs = iter_corpus_segments(4000, seed=20261210, segments_per_manifest=8)
    count = 0
    total = 0
    for s in segs:
        count += 1
        total += len(s)
    assert count == 32000
    assert total > 3_000_000


@pytest.mark.slow
def test_isolated_compact_probe_under_36mib():
    probe = _run_isolated_subprocess("compact_items")
    assert probe["verified"] == 4000
    assert probe["ledger"]["manifests"] == 4000
    assert probe["peak_rss_mib"] < RSS_LIMIT_MIB
    assert probe["rss_within_36mib"] is True


@pytest.mark.slow
def test_isolated_full_station_probe_under_36mib():
    probe = _run_isolated_subprocess("compact_items", with_desk=True)
    assert probe["journal_lines"] == probe["desk_counts"]["ISSUED"]
    assert probe["peak_rss_mib"] < RSS_LIMIT_MIB
    assert probe["rss_within_36mib"] is True


@pytest.mark.slow
def test_cli_acceptance_subprocess_end_to_end(tmp_path):
    report_path = tmp_path / "acceptance_report.json"
    env = dict(os.environ)
    env["PYTHONPATH"] = str(ROOT)
    proc = subprocess.run(
        [sys.executable, "-m", "aircargo.cli", "acceptance", "--out", str(report_path)],
        cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=240,
    )
    assert proc.returncode == 0, f"CLI 验收退出码 {proc.returncode}\n{proc.stderr[-3000:]}"
    report = json.loads(report_path.read_text(encoding="utf-8"))
    assert report["overall_ok"] is True
    assert report["functional_ok"] is True
    assert report["load"]["all_checks_ok"] is True
    assert report["load"]["checks"]["rss_isolated_within_36mib"] is True
    probes = report["memory_strategy_probes"]
    assert probes["compact_items"]["peak_rss_mib"] < 36
    assert probes["compact_items__full_desk_journal"]["peak_rss_mib"] < 36
    # 报告里必须给出两个要求上报的字节指标
    assert report["load"]["first_preview"]["first_preview_offset_bytes"] > 0
    assert report["load"]["resume"]["mid_manifest"]["overlap_rescan_bytes"] >= 0


def test_cli_consume_stdin_jsonl():
    from aircargo.protocol import build_manifest_bytes, Item
    msg = build_manifest_bytes("CLI-CONSUME", "Z-A", [Item(1, "标准输入舱", "GEN", 10, 1)])
    env = dict(os.environ)
    env["PYTHONPATH"] = str(ROOT)
    proc = subprocess.run(
        [sys.executable, "-m", "aircargo.cli", "consume"],
        cwd=str(ROOT), env=env, input=msg, capture_output=True, timeout=60,
    )
    assert proc.returncode == 0, proc.stderr.decode("utf-8", "replace")[-2000:]
    stdout = proc.stdout.decode("utf-8")
    stderr = proc.stderr.decode("utf-8")
    lines = [json.loads(line) for line in stdout.strip().splitlines() if line.strip()]
    types = [e["type"] for e in lines]
    assert "manifest_verified" in types
    summary_line = [l for l in stderr.strip().splitlines() if '"_summary"' in l][-1]
    summary = json.loads(summary_line)["_summary"]
    assert summary["verified_manifests"] == 1
    assert summary["rejected_manifests"] == 0


def test_solution_facade_imports_and_main():
    import solution  # noqa: F401  (root conftest 已把 /workspace 放进 sys.path)
    assert solution.ManifestConsumer is not None
    assert solution.ReleaseDesk is not None
    assert callable(solution.main)
    # 根级门面也能跑无负载功能验收入口（--no-load + --no-isolated 快速验证）
    rc = solution.main(["acceptance", "--no-load", "--no-isolated",
                        "--out", str(ROOT / "solution_smoke_report.json")])
    assert rc == 0
    Path(ROOT / "solution_smoke_report.json").unlink(missing_ok=True)
