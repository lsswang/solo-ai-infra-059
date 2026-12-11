"""口岸货运舱单放行台。

消费器验闭通过的货项才会送到这里。放行台在出凭条前**每次决策都读取
最新的三张活表**，不缓存旧值：

* :class:`EmbargoTable`  危化品禁运表（按品目码/中文名匹配）；
* :class:`ZoneCapacityTable`  保税仓各库区剩余吨位（kg，出单即扣减）；
* :class:`ManifestRegistry`  舱单当前验闭状态（验闭通过 ↔ 尾签受损）。

决策状态：

* ``ISSUED``                全部通过，已出放行凭条；
* ``READY_TO_ISSUE``        只读查验（inspect）结果：当前可出单；
* ``DETAINED``              舱单验闭翻脸为尾签受损，立即暂扣待查；
* ``REJECTED_EMBARGO``      品目命中禁运表，驳回并注明原因；
* ``REJECTED_CAPACITY``     目标库区剩余吨位不足，驳回并注明缺口；
* ``REJECTED_MANIFEST``     舱单未验闭/状态未知；
* ``REJECTED_ZONE``         目标库区不存在。

每张 :class:`ReleaseSlip` 都是出条瞬间的**不可变快照**（含三张表的版本号
与快照哈希）；之后禁运表增补、库容扣减、舱单翻脸都不会改写老凭条。
"""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass
from typing import Callable

from .protocol import CATEGORY_LABELS, Item

# 决策状态码（同时是对外稳定字符串）。
ISSUED = "ISSUED"
READY_TO_ISSUE = "READY_TO_ISSUE"
DETAINED = "DETAINED_PENDING_INSPECTION"
REJECTED_EMBARGO = "REJECTED_EMBARGO"
REJECTED_CAPACITY = "REJECTED_CAPACITY"
REJECTED_MANIFEST = "REJECTED_MANIFEST"
REJECTED_ZONE = "REJECTED_ZONE"

STATUS_LABELS_CN = {
    ISSUED: "已出放行凭条",
    READY_TO_ISSUE: "查验通过，可出单",
    DETAINED: "暂扣待查（舱单尾签受损）",
    REJECTED_EMBARGO: "禁运品目驳回",
    REJECTED_CAPACITY: "库区库容不足驳回",
    REJECTED_MANIFEST: "舱单未验闭，驳回",
    REJECTED_ZONE: "目标库区不存在，驳回",
}

# 舱单验闭状态。
STATE_VERIFIED = "VERIFIED_CLOSED"
STATE_TAIL_DAMAGED = "TAIL_DAMAGED"
STATE_UNKNOWN = "UNKNOWN"


def canonical_json(obj: object) -> str:
    return json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def snapshot_hash(snapshot: dict) -> str:
    return hashlib.sha256(canonical_json(snapshot).encode("utf-8")).hexdigest()


# --------------------------------------------------------------------------- #
# 活表
# --------------------------------------------------------------------------- #

class EmbargoTable:
    """危化品禁运表：品目码（或中文品目名）-> 禁运原因。"""

    def __init__(self, entries: dict[str, str] | None = None) -> None:
        self._banned: dict[str, str] = {}
        self.revision: int = 0
        for code_or_label, reason in (entries or {}).items():
            self.ban(code_or_label, reason, bump=False)
        if entries:
            self.revision = 1

    @staticmethod
    def normalize(code_or_label: str) -> str:
        """把中文品目名归一到品目码；本身是码则原样返回。"""
        if code_or_label in CATEGORY_LABELS:
            return code_or_label
        for code, label in CATEGORY_LABELS.items():
            if label == code_or_label:
                return code
        return code_or_label

    def ban(self, code_or_label: str, reason: str | None = None, *, bump: bool = True) -> str:
        code = self.normalize(code_or_label)
        self._banned[code] = reason or f"品目「{CATEGORY_LABELS.get(code, code)}」列入危化品禁运表"
        if bump:
            self.revision += 1
        return code

    def unban(self, code_or_label: str) -> bool:
        code = self.normalize(code_or_label)
        if code in self._banned:
            del self._banned[code]
            self.revision += 1
            return True
        return False

    def reason_for(self, item: Item) -> str | None:
        """命中返回禁运原因；同时按品目码与中文标签匹配。"""
        if item.category in self._banned:
            return self._banned[item.category]
        label = item.category_label
        if label in self._banned:
            return self._banned[label]
        return None

    def banned_codes(self) -> tuple[str, ...]:
        return tuple(sorted(self._banned))

    def snapshot(self) -> dict:
        return {"revision": self.revision, "banned": dict(self._banned)}


class ZoneCapacityTable:
    """保税仓各区剩余吨位（内部统一用 kg 整数，避免浮点误差）。"""

    def __init__(self, remaining_kg: dict[str, int] | None = None) -> None:
        self._remaining: dict[str, int] = dict(remaining_kg or {})
        self.revision: int = 0
        self.deductions: list[dict] = []

    def add_zone(self, zone: str, remaining_kg: int) -> None:
        self._remaining[zone] = int(remaining_kg)
        self.revision += 1

    def remaining(self, zone: str) -> int | None:
        return self._remaining.get(zone)

    def set_remaining(self, zone: str, remaining_kg: int) -> None:
        """直接改写某区剩余吨位（模拟仓储系统推送最新读值）。"""
        if zone not in self._remaining:
            raise KeyError(f"未知库区 {zone!r}")
        self._remaining[zone] = int(remaining_kg)
        self.revision += 1

    def deduct(self, zone: str, kg: int) -> int:
        """原子扣减；不足时抛 :class:`InsufficientCapacity` 且不改值。"""
        if zone not in self._remaining:
            raise KeyError(f"未知库区 {zone!r}")
        before = self._remaining[zone]
        if before < kg:
            raise InsufficientCapacity(zone=zone, needed_kg=kg, remaining_kg=before)
        after = before - kg
        self._remaining[zone] = after
        self.revision += 1
        self.deductions.append(
            {"zone": zone, "kg": kg, "before": before, "after": after}
        )
        return after

    def snapshot(self) -> dict:
        return {"revision": self.revision, "remaining_kg": dict(self._remaining)}


class InsufficientCapacity(Exception):
    def __init__(self, *, zone: str, needed_kg: int, remaining_kg: int) -> None:
        self.zone = zone
        self.needed_kg = needed_kg
        self.remaining_kg = remaining_kg
        super().__init__(
            f"库区 {zone} 库容不足：需要 {needed_kg} kg，剩余 {remaining_kg} kg，"
            f"缺口 {needed_kg - remaining_kg} kg"
        )


class ManifestRegistry:
    """舱单验闭状态的当前值表（放行台每次决策实时读取）。"""

    def __init__(self, *, record_history: bool = True) -> None:
        self._state: dict[str, str] = {}
        self._version: dict[str, int] = {}
        self._reason: dict[str, str] = {}
        self._history: dict[str, list[dict]] = {}
        self.revision: int = 0
        self.record_history = record_history

    def register_verified(self, manifest_id: str, *, reason: str = "尾签校验闭环") -> int:
        return self._set(manifest_id, STATE_VERIFIED, reason)

    def mark_tail_damaged(self, manifest_id: str, reason: str = "尾签受损：复算校验不通过") -> int:
        """验闭翻脸：已通过的舱单被查出尾签受损。"""
        return self._set(manifest_id, STATE_TAIL_DAMAGED, reason)

    def mark_unknown(self, manifest_id: str, reason: str = "状态未知") -> int:
        return self._set(manifest_id, STATE_UNKNOWN, reason)

    def _set(self, mid: str, state: str, reason: str) -> int:
        self._state[mid] = state
        self._version[mid] = self._version.get(mid, 0) + 1
        self._reason[mid] = reason
        self.revision += 1
        if self.record_history:
            self._history.setdefault(mid, []).append(
                {"version": self._version[mid], "state": state, "reason": reason, "rev": self.revision}
            )
        return self._version[mid]

    def state(self, manifest_id: str) -> str:
        return self._state.get(manifest_id, STATE_UNKNOWN)

    def version(self, manifest_id: str) -> int:
        return self._version.get(manifest_id, 0)

    def reason(self, manifest_id: str) -> str:
        return self._reason.get(manifest_id, "舱单未登记")

    def history(self, manifest_id: str) -> tuple[dict, ...]:
        return tuple(self._history.get(manifest_id, ()))

    def snapshot(self) -> dict:
        return {
            "revision": self.revision,
            "states": dict(self._state),
            "versions": dict(self._version),
        }


# --------------------------------------------------------------------------- #
# 凭条与决策
# --------------------------------------------------------------------------- #

@dataclass(frozen=True, slots=True)
class ReleaseSlip:
    """放行凭条：出条瞬间的不可变快照。

    快照以规范化 JSON 字符串紧凑保存（``snapshot_json``），既保证老凭条
    永远留存出条上下文，又避免每张条都嵌套整张三表副本；``snapshot``
    属性按需反序列化。
    """

    slip_no: str
    issued_seq: int
    manifest_id: str
    manifest_state: str
    manifest_version: int
    item_seq: int
    item_name: str
    category: str
    category_label: str
    weight_kg: int
    qty: int
    zone: str
    capacity_before_kg: int
    capacity_after_kg: int
    embargo_revision: int
    capacity_revision: int
    registry_revision: int
    issued_at_unix: float
    logical_clock: int
    snapshot_json: str
    snapshot_hash: str

    @property
    def snapshot(self) -> dict:
        return json.loads(self.snapshot_json)

    def to_dict(self) -> dict:
        return {
            "slip_no": self.slip_no,
            "issued_seq": self.issued_seq,
            "manifest_id": self.manifest_id,
            "manifest_state": self.manifest_state,
            "manifest_version": self.manifest_version,
            "item_seq": self.item_seq,
            "item_name": self.item_name,
            "category": self.category,
            "category_label": self.category_label,
            "weight_kg": self.weight_kg,
            "qty": self.qty,
            "zone": self.zone,
            "capacity_before_kg": self.capacity_before_kg,
            "capacity_after_kg": self.capacity_after_kg,
            "embargo_revision": self.embargo_revision,
            "capacity_revision": self.capacity_revision,
            "registry_revision": self.registry_revision,
            "issued_at_unix": self.issued_at_unix,
            "logical_clock": self.logical_clock,
            "snapshot_hash": self.snapshot_hash,
            "snapshot": self.snapshot,
        }


@dataclass(frozen=True, slots=True)
class Shipment:
    """一票待查验货：舱单号 + 货项 + 目标库区（可覆盖舱单默认区）。"""

    manifest_id: str
    item: Item
    zone: str

    @property
    def key(self) -> tuple[str, int]:
        return (self.manifest_id, self.item.seq)


@dataclass(frozen=True, slots=True)
class Decision:
    ok: bool
    status: str
    code: str
    reason: str
    shipment_key: tuple[str, int]
    zone: str | None
    details: dict
    slip: ReleaseSlip | None = None

    def to_dict(self) -> dict:
        return {
            "ok": self.ok,
            "status": self.status,
            "status_label_cn": STATUS_LABELS_CN.get(self.status, self.status),
            "code": self.code,
            "reason": self.reason,
            "shipment_key": list(self.shipment_key),
            "zone": self.zone,
            "details": self.details,
            "slip_no": self.slip.slip_no if self.slip else None,
        }


Clock = Callable[[], float]


class ReleaseDesk:
    """放行台：查验三表 → 出凭条 / 驳回 / 暂扣。"""

    def __init__(
        self,
        embargo: EmbargoTable | None = None,
        capacity: ZoneCapacityTable | None = None,
        registry: ManifestRegistry | None = None,
        *,
        slip_prefix: str = "AF",
        clock: Clock | None = None,
        retain_decisions: bool = True,
        track_latest: bool = True,
        slip_journal_path: str | None = None,
        retain_slip_objects: bool = True,
        keep_slip_index: bool = True,
    ) -> None:
        self.embargo = embargo or EmbargoTable()
        self.capacity = capacity or ZoneCapacityTable()
        self.registry = registry or ManifestRegistry()
        self.slip_prefix = slip_prefix
        self._clock = clock or time.time
        self._slip_seq = 0
        self._logical_clock = 0
        self.slips: list[ReleaseSlip] = []
        self.decisions: list[Decision] = [] if retain_decisions else []
        self.retain_decisions = retain_decisions
        self.track_latest = track_latest
        #: 不论是否保留 Decision 对象，都累计各状态次数（压测用）。
        self.outcome_counts: dict[str, int] = {}
        #: 按货票键记录的最新决策（便于查验某票；高容量压测可关闭）。
        self.latest_by_key: dict[tuple[str, int], Decision] = {}
        #: 出条快照的 append-only JSONL  journal（大容量压测把全量快照落盘，
        #: 内存只留紧凑索引，落实“老放行条永远留存”同时压平内存曲线）。
        self.slip_journal_path = slip_journal_path
        self.retain_slip_objects = retain_slip_objects
        self.keep_slip_index = keep_slip_index
        self._journal = (
            open(slip_journal_path, "w", encoding="utf-8") if slip_journal_path else None
        )
        #: 每条出单的紧凑索引（不持有完整快照对象）；纯 journal 压测可关闭。
        self.slip_index: list[dict] = []

    def close_journal(self) -> None:
        if self._journal is not None:
            self._journal.flush()
            self._journal.close()
            self._journal = None

    def __enter__(self) -> "ReleaseDesk":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close_journal()

    # ------------------------------------------------------------------ #
    # 主入口
    # ------------------------------------------------------------------ #

    def inspect(self, shipment: Shipment) -> Decision:
        """只读查验：给出当前状态与原因，不扣库容、不出条。"""
        return self._evaluate(shipment, issue=False)

    def release(self, shipment: Shipment) -> Decision:
        """查验并在全部通过时出放行凭条（扣减库区吨位）。"""
        decision = self._evaluate(shipment, issue=True)
        self.outcome_counts[decision.status] = (
            self.outcome_counts.get(decision.status, 0) + 1
        )
        if self.retain_decisions:
            self.decisions.append(decision)
        if self.track_latest:
            self.latest_by_key[shipment.key] = decision
        return decision

    def release_item(self, manifest_id: str, item: Item, zone: str) -> Decision:
        return self.release(Shipment(manifest_id, item, zone))

    def get_slip(self, slip_no: str) -> ReleaseSlip | None:
        for s in self.slips:
            if s.slip_no == slip_no:
                return s
        return None

    def slips_for(self, manifest_id: str) -> tuple[ReleaseSlip, ...]:
        return tuple(s for s in self.slips if s.manifest_id == manifest_id)

    # ------------------------------------------------------------------ #
    # 决策内核（每次实时读表，绝不使用旧快照值做判断）
    # ------------------------------------------------------------------ #

    def _evaluate(self, ship: Shipment, *, issue: bool) -> Decision:
        item = ship.item
        key = ship.key
        zone = ship.zone

        # 1) 舱单验闭状态（验闭翻脸 → 立即暂扣待查）。
        mstate = self.registry.state(ship.manifest_id)
        mver = self.registry.version(ship.manifest_id)
        if mstate == STATE_TAIL_DAMAGED:
            return Decision(
                ok=False,
                status=DETAINED,
                code="MANIFEST_TAIL_DAMAGED",
                reason=(
                    f"舱单 {ship.manifest_id} 已由验闭通过转为尾签受损"
                    f"（v{mver}：{self.registry.reason(ship.manifest_id)}），"
                    "该票货立即暂扣待查，不得放行"
                ),
                shipment_key=key,
                zone=zone,
                details={
                    "manifest_state": mstate,
                    "manifest_version": mver,
                    "registry_revision": self.registry.revision,
                },
            )
        if mstate != STATE_VERIFIED:
            return Decision(
                ok=False,
                status=REJECTED_MANIFEST,
                code="MANIFEST_NOT_VERIFIED",
                reason=f"舱单 {ship.manifest_id} 当前状态为 {mstate}，未通过整舱验闭",
                shipment_key=key,
                zone=zone,
                details={"manifest_state": mstate, "manifest_version": mver},
            )

        # 2) 危化品禁运表（品目一塞进表，立刻阻断）。
        ban_reason = self.embargo.reason_for(item)
        if ban_reason is not None:
            return Decision(
                ok=False,
                status=REJECTED_EMBARGO,
                code="CATEGORY_EMBARGOED",
                reason=(
                    f"品目「{item.category_label}」({item.category}) 命中危化品禁运表："
                    f"{ban_reason}"
                ),
                shipment_key=key,
                zone=zone,
                details={
                    "category": item.category,
                    "category_label": item.category_label,
                    "embargo_revision": self.embargo.revision,
                    "embargo_banned": self.embargo.banned_codes(),
                },
            )

        # 3) 保税仓目标库区剩余吨位（实时读最新值）。
        remaining = self.capacity.remaining(zone)
        if remaining is None:
            return Decision(
                ok=False,
                status=REJECTED_ZONE,
                code="UNKNOWN_ZONE",
                reason=f"目标库区 {zone} 不在保税仓吨位台账中",
                shipment_key=key,
                zone=zone,
                details={"known_zones": sorted(self.capacity._remaining)},
            )
        if remaining < item.weight_kg:
            return Decision(
                ok=False,
                status=REJECTED_CAPACITY,
                code="INSUFFICIENT_CAPACITY",
                reason=(
                    f"库区 {zone} 剩余吨位不足：本票需 {item.weight_kg} kg，"
                    f"台账剩余 {remaining} kg，缺口 {item.weight_kg - remaining} kg；"
                    "驳回并请改配隔壁充裕仓区"
                ),
                shipment_key=key,
                zone=zone,
                details={
                    "zone": zone,
                    "needed_kg": item.weight_kg,
                    "remaining_kg": remaining,
                    "shortfall_kg": item.weight_kg - remaining,
                    "capacity_revision": self.capacity.revision,
                },
            )

        # 4) 全部通过。
        if not issue:
            return Decision(
                ok=True,
                status=READY_TO_ISSUE,
                code="READY",
                reason=f"三表查验通过：{zone} 剩余 {remaining} kg ≥ 需 {item.weight_kg} kg",
                shipment_key=key,
                zone=zone,
                details={
                    "capacity_before_kg": remaining,
                    "embargo_revision": self.embargo.revision,
                    "capacity_revision": self.capacity.revision,
                    "registry_revision": self.registry.revision,
                },
            )

        before = remaining
        try:
            after = self.capacity.deduct(zone, item.weight_kg)
        except InsufficientCapacity as exc:  # 并发/竞态兜底
            return Decision(
                ok=False,
                status=REJECTED_CAPACITY,
                code="INSUFFICIENT_CAPACITY_RACE",
                reason=str(exc),
                shipment_key=key,
                zone=zone,
                details={"needed_kg": item.weight_kg, "remaining_kg": before},
            )

        self._slip_seq += 1
        self._logical_clock += 1
        slip_no = f"{self.slip_prefix}-{self._slip_seq:08d}"
        # 出条快照只固化“本票决策上下文”：货项、目标区扣减前后值、三张表
        # 的版本与相关切片、舱单当前状态。刻意不内嵌整张活表，避免上万条
        # 凭条各自复制 4000 舱单状态而撑爆常驻内存。
        snapshot = {
            "slip_no": slip_no,
            "manifest_id": ship.manifest_id,
            "manifest_state": mstate,
            "manifest_version": mver,
            "item": dict(item.to_dict()),
            "zone": zone,
            "weight_kg": item.weight_kg,
            "qty": item.qty,
            "capacity": {
                "zone": zone,
                "before_kg": before,
                "after_kg": after,
                "table_revision": self.capacity.revision,
            },
            "embargo": {
                "revision": self.embargo.revision,
                "banned_codes": self.embargo.banned_codes(),
            },
            "manifest_registry": {
                "manifest_id": ship.manifest_id,
                "state": mstate,
                "version": mver,
                "revision": self.registry.revision,
                "reason": self.registry.reason(ship.manifest_id),
            },
            "logical_clock": self._logical_clock,
            "issued_at_unix": self._clock(),
        }
        snapshot_json = canonical_json(snapshot)
        slip = ReleaseSlip(
            slip_no=slip_no,
            issued_seq=self._slip_seq,
            manifest_id=ship.manifest_id,
            manifest_state=mstate,
            manifest_version=mver,
            item_seq=item.seq,
            item_name=item.name,
            category=item.category,
            category_label=item.category_label,
            weight_kg=item.weight_kg,
            qty=item.qty,
            zone=zone,
            capacity_before_kg=before,
            capacity_after_kg=after,
            embargo_revision=self.embargo.revision,
            capacity_revision=self.capacity.revision,
            registry_revision=self.registry.revision,
            issued_at_unix=snapshot["issued_at_unix"],
            logical_clock=self._logical_clock,
            snapshot_json=snapshot_json,
            snapshot_hash=snapshot_hash(snapshot),
        )
        if self.keep_slip_index:
            self.slip_index.append(
                {
                    "slip_no": slip_no,
                    "manifest_id": ship.manifest_id,
                    "item_seq": item.seq,
                    "zone": zone,
                    "status": ISSUED,
                    "snapshot_hash": slip.snapshot_hash,
                    "bytes": len(snapshot_json.encode("utf-8")),
                }
            )
        if self._journal is not None:
            # 直接写“哈希 + 出条快照”信封，每条凭条只序列化一次，
            # 避免大批量出单时的重复 dump/parse 瞬时内存与 CPU。
            self._journal.write(
                '{"snapshot_hash":' + json.dumps(slip.snapshot_hash, ensure_ascii=False)
                + ',"snapshot":' + snapshot_json + "}\n"
            )
        if self.retain_slip_objects:
            self.slips.append(slip)
        return Decision(
            ok=True,
            status=ISSUED,
            code="SLIP_ISSUED",
            reason=(
                f"放行凭条 {slip_no} 已出：{ship.manifest_id}#{item.seq} "
                f"「{item.name}」→ {zone}（扣 {item.weight_kg} kg，余 {after} kg）"
            ),
            shipment_key=key,
            zone=zone,
            details={
                "slip_no": slip_no,
                "capacity_before_kg": before,
                "capacity_after_kg": after,
                "snapshot_hash": slip.snapshot_hash,
            },
            slip=slip,
        )

    # ------------------------------------------------------------------ #
    # 统计
    # ------------------------------------------------------------------ #

    def counts(self) -> dict[str, int]:
        """各决策状态累计次数（``release`` 每次调用都计数）。"""
        return dict(self.outcome_counts)
