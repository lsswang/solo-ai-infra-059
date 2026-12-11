"""放行账（ledger）：只收录“整舱验闭通过”的舱单货项。

* 账是**只追加**的：已确认舱单按 ``manifest_id`` 去重，断点续接或重复
  投递同一舱单时不会二次记账（``duplicate_count`` 可观测）；
* 单件货项在消费器里收齐时只产生预览事件，只有 TAIL 尾签闭环过关后，
  整舱 ``Item`` 元组才会一次性进入这本账；
* 坏校验舱单永远到不了这里。
"""

from __future__ import annotations

from dataclasses import dataclass

from .protocol import Item


@dataclass(frozen=True, slots=True)
class ConfirmedManifest:
    """一舱通过验闭、可进放行账的不可变快照。"""

    manifest_id: str
    zone: str
    items: tuple[Item, ...]
    verified_end_offset: int
    head_offset: int
    crc32: int
    sha256_16: str
    ledger_seq: int = 0

    def item_by_seq(self, seq: int) -> Item | None:
        for it in self.items:
            if it.seq == seq:
                return it
        return None


class ReleaseLedger:
    """按舱单去重的放行账。"""

    def __init__(self) -> None:
        self._manifests: dict[str, ConfirmedManifest] = {}
        self._order: list[str] = []
        #: 真正新入账的舱单数。
        self.commit_count: int = 0
        #: 因舱单已确认而被幂等跳过的次数（续接/重投可观测）。
        self.duplicate_count: int = 0
        #: 累计入账货项数（含各舱单）。
        self.item_count: int = 0

    def commit(self, manifest: ConfirmedManifest) -> bool:
        """提交一舱；返回是否为新入账。重复舱单幂等忽略。"""
        if manifest.manifest_id in self._manifests:
            self.duplicate_count += 1
            return False
        self._manifests[manifest.manifest_id] = manifest
        self._order.append(manifest.manifest_id)
        self.commit_count += 1
        self.item_count += len(manifest.items)
        return True

    def has(self, manifest_id: str) -> bool:
        return manifest_id in self._manifests

    def get(self, manifest_id: str) -> ConfirmedManifest | None:
        return self._manifests.get(manifest_id)

    def manifest_ids(self) -> tuple[str, ...]:
        return tuple(self._order)

    def manifests(self) -> tuple[ConfirmedManifest, ...]:
        return tuple(self._manifests[mid] for mid in self._order)

    def all_items(self) -> tuple[tuple[str, Item, str], ...]:
        """按入账顺序返回 ``(manifest_id, item, zone)``。"""
        out: list[tuple[str, Item, str]] = []
        for mid in self._order:
            cm = self._manifests[mid]
            for it in cm.items:
                out.append((mid, it, cm.zone))
        return tuple(out)

    def confirmed_ids_set(self) -> frozenset[str]:
        return frozenset(self._manifests)

    def __len__(self) -> int:
        return len(self._order)

    def summary(self) -> dict:
        return {
            "manifests": self.commit_count,
            "items": self.item_count,
            "duplicate_commits": self.duplicate_count,
        }
