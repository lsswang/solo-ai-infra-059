"""``python -m aircargo`` 命令行。

子命令
------
acceptance [--out PATH]
    跑全部功能等价/放行台场景 + 三万二千段负载矩阵，附加两种内存策略的
    独立进程 RSS 探针，写 JSON 报告并打印中文摘要；任一指标不过则退出码 1。
bench
    只跑负载矩阵并输出 JSON。
isolated --strategy {compact_items|offset_digest}
    单策略独立进程指标（RSS/重扫字节），供验收编排调用。
consume
    从 stdin 读入任意劈分前的完整字节流，输出 JSONL 事件与摘要
    （黑盒入口：外部可用自己的 ACM/1 报文喂入）。
demo
    打印“劈分消费 + 预览/验闭闸门 + 放行台四场景”的端到端中文演示。
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

from . import __version__
from .benchmark import (
    RSS_LIMIT_MIB,
    isolated_probe,
    print_human_summary,
    run_acceptance,
)
from .consumer import COMPACT_ITEMS, OFFSET_DIGEST, ManifestConsumer
from .protocol import RECORD_DELIM


def _workspace_root() -> Path:
    return Path(__file__).resolve().parent.parent


def _run_isolated(strategy: str, manifests: int, *, with_desk: bool = False) -> dict:
    env = dict(os.environ)
    root = str(_workspace_root())
    env["PYTHONPATH"] = root + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    cmd = [sys.executable, "-m", "aircargo.benchmark", "isolated",
           "--strategy", strategy, "--manifests", str(manifests)]
    if with_desk:
        cmd.append("--with-desk")
    proc = subprocess.run(
        cmd, cwd=root, env=env, capture_output=True, text=True, timeout=300,
    )
    if proc.returncode != 0:
        return {"strategy": strategy, "with_desk": with_desk, "error": proc.stderr[-2000:]}
    try:
        return json.loads(proc.stdout.strip())
    except json.JSONDecodeError:
        return {"strategy": strategy, "with_desk": with_desk,
                "error": f"bad probe output: {proc.stdout[-500:]!r} stderr: {proc.stderr[-1000:]}"}


def cmd_acceptance(args: argparse.Namespace) -> int:
    report = run_acceptance(include_load=not args.no_load)

    if not args.no_isolated and report.get("load"):
        n = report["load"]["corpus"]["manifests"]
        probes = {}
        # 消费器独立进程（默认 compact 策略）——36 MiB 常驻上限的主判定。
        probes["compact_items"] = _run_isolated(COMPACT_ITEMS, n)
        # 端到端：消费 + 放行台 + 全量凭条 JSONL journal。
        probes["compact_items__full_desk_journal"] = _run_isolated(
            COMPACT_ITEMS, n, with_desk=True
        )
        # 对照：offset_digest 策略的 RSS 与重扫字节。
        probes["offset_digest"] = _run_isolated(OFFSET_DIGEST, n)
        report["memory_strategy_probes"] = probes

        rss_gates = []
        compact_rss = probes["compact_items"].get("peak_rss_mib")
        full_rss = probes["compact_items__full_desk_journal"].get("peak_rss_mib")
        digest_rss = probes["offset_digest"].get("peak_rss_mib")
        if compact_rss is not None:
            report["load"]["memory"]["isolated_compact_peak_rss_mib"] = compact_rss
            rss_gates.append(compact_rss < RSS_LIMIT_MIB)
        if full_rss is not None:
            report["load"]["memory"]["isolated_full_desk_peak_rss_mib"] = full_rss
            rss_gates.append(full_rss < RSS_LIMIT_MIB)
        if digest_rss is not None:
            report["load"]["memory"]["isolated_digest_peak_rss_mib"] = digest_rss
        report["load"]["checks"]["rss_isolated_within_36mib"] = bool(rss_gates) and all(rss_gates)
        report["load"]["all_checks_ok"] = all(report["load"]["checks"].values())
        report["overall_ok"] = report["functional_ok"] and report["load"]["all_checks_ok"]

    out_path = Path(args.out) if args.out else Path.cwd() / "acceptance_report.json"
    out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print_human_summary(report)
    print(f"\nJSON 报告已写入: {out_path}")
    if report.get("memory_strategy_probes"):
        for strat, p in report["memory_strategy_probes"].items():
            if p.get("with_desk"):
                extra = f"journal={p.get('journal_lines')} 行, 流水线 {p.get('pipeline_seconds')}s"
            else:
                extra = f"重扫 {p.get('rescan_bytes')} B, {p.get('seconds')}s"
            print(f"  内存探针 {strat}: 峰值 RSS {p.get('peak_rss_mib')} MiB / {extra}")
    return 0 if report["overall_ok"] else 1


def cmd_bench(args: argparse.Namespace) -> int:
    from .benchmark import load_matrix
    report = load_matrix()
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report["all_checks_ok"] else 1


def cmd_isolated(args: argparse.Namespace) -> int:
    print(json.dumps(
        isolated_probe(args.strategy, manifest_count=args.manifests, with_desk=args.with_desk),
        ensure_ascii=False, indent=2))
    return 0


def cmd_consume(args: argparse.Namespace) -> int:
    data = sys.stdin.buffer.read()
    consumer = ManifestConsumer(strategy=args.strategy)
    events = consumer.feed(data)
    events.extend(consumer.finish())
    for ev in events:
        print(json.dumps(ev, ensure_ascii=False, separators=(",", ":")))
    summary = {
        "input_bytes": len(data),
        "record_delim_hex": RECORD_DELIM.hex(),
        "events": len(events),
        "verified_manifests": consumer.verified_count,
        "rejected_manifests": consumer.rejected_count,
        "incomplete_manifests": consumer.incomplete_count,
        "confirmed_ids": sorted(consumer.confirmed_ids),
        "rejected": [r.to_dict() for r in consumer.rejected],
    }
    print(json.dumps({"_summary": summary}, ensure_ascii=False), file=sys.stderr)
    return 0 if consumer.rejected_count == 0 or args.allow_rejected else 0


def cmd_demo(_args: argparse.Namespace) -> int:
    from .demo import run_demo
    run_demo()
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="aircargo",
        description="抗字节劈分的航空货运舱单流消费器 + 口岸货运舱单放行台",
    )
    p.add_argument("--version", action="version", version=f"aircargo {__version__}")
    sub = p.add_subparsers(dest="command")

    pa = sub.add_parser("acceptance", help="运行完整验收并写 acceptance_report.json")
    pa.add_argument("--out", default=None, help="JSON 报告输出路径")
    pa.add_argument("--no-load", action="store_true", help="跳过三万二千段负载矩阵")
    pa.add_argument("--no-isolated", action="store_true", help="跳过独立进程 RSS 探针")
    pa.set_defaults(func=cmd_acceptance)

    pb = sub.add_parser("bench", help="负载矩阵 JSON")
    pb.set_defaults(func=cmd_bench)

    pi = sub.add_parser("isolated", help="单策略独立进程指标")
    pi.add_argument("--strategy", choices=[COMPACT_ITEMS, OFFSET_DIGEST], default=COMPACT_ITEMS)
    pi.add_argument("--manifests", type=int, default=4000)
    pi.add_argument("--with-desk", action="store_true")
    pi.set_defaults(func=cmd_isolated)

    pc = sub.add_parser("consume", help="从 stdin 消费 ACM/1 字节流，输出 JSONL 事件")
    pc.add_argument("--strategy", choices=[COMPACT_ITEMS, OFFSET_DIGEST], default=COMPACT_ITEMS)
    pc.add_argument("--allow-rejected", action="store_true")
    pc.set_defaults(func=cmd_consume)

    pd = sub.add_parser("demo", help="中文端到端情景演示")
    pd.set_defaults(func=cmd_demo)

    # 默认子命令：acceptance
    p.set_defaults(func=cmd_acceptance, out=None, no_load=False, no_isolated=False)
    return p


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
