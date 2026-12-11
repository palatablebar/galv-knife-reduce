"""Data transfer objects for compensated deterministic air-knife shard reduction."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class ZoneShardAccumulator:
    """Compact O(1) compensated shifted-center accumulator for one strip zone."""

    zone_idx: int
    count: int
    anchor_gsm: float
    sum_dx_gsm: float
    comp_dx_gsm: float
    m2_gsm: float
    comp_m2_gsm: float
    anchor_pressure: float
    sum_dx_pressure: float
    comp_dx_pressure: float
    sum_gap_residual: float
    comp_gap_residual: float
    min_key: tuple[str, int, int] | None = None
    max_key: tuple[str, int, int] | None = None

    @property
    def mean_gsm(self) -> float:
        if self.count == 0:
            return 0.0
        return self.anchor_gsm + (self.sum_dx_gsm + self.comp_dx_gsm) / self.count

    @property
    def variance_gsm(self) -> float:
        if self.count == 0:
            return 0.0
        return max(0.0, (self.m2_gsm + self.comp_m2_gsm) / self.count)

    @property
    def mean_pressure_kpa(self) -> float:
        if self.count == 0:
            return 0.0
        return self.anchor_pressure + (self.sum_dx_pressure + self.comp_dx_pressure) / self.count

    @property
    def mean_gap_residual_mm(self) -> float:
        if self.count == 0:
            return 0.0
        return (self.sum_gap_residual + self.comp_gap_residual) / self.count

    def to_snapshot(self) -> ZoneMetricSnapshot:
        return ZoneMetricSnapshot(
            zone_idx=self.zone_idx,
            count=self.count,
            mean_gsm=self.mean_gsm,
            variance_gsm=self.variance_gsm,
            mean_pressure_kpa=self.mean_pressure_kpa,
            mean_gap_residual_mm=self.mean_gap_residual_mm,
        )

    def to_state_dict(self) -> dict[str, Any]:
        """Round-trip-safe full accumulator state for WAL payload rehydration."""
        return {
            "zone_idx": self.zone_idx,
            "count": self.count,
            "anchor_gsm": self.anchor_gsm,
            "sum_dx_gsm": self.sum_dx_gsm,
            "comp_dx_gsm": self.comp_dx_gsm,
            "m2_gsm": self.m2_gsm,
            "comp_m2_gsm": self.comp_m2_gsm,
            "anchor_pressure": self.anchor_pressure,
            "sum_dx_pressure": self.sum_dx_pressure,
            "comp_dx_pressure": self.comp_dx_pressure,
            "sum_gap_residual": self.sum_gap_residual,
            "comp_gap_residual": self.comp_gap_residual,
            "min_key": list(self.min_key) if self.min_key is not None else None,
            "max_key": list(self.max_key) if self.max_key is not None else None,
        }

    @classmethod
    def from_state_dict(cls, data: dict[str, Any]) -> ZoneShardAccumulator:
        """Rebuild a full accumulator from :meth:`to_state_dict` output."""
        min_key_raw = data.get("min_key")
        max_key_raw = data.get("max_key")
        return cls(
            zone_idx=int(data["zone_idx"]),
            count=int(data["count"]),
            anchor_gsm=float(data["anchor_gsm"]),
            sum_dx_gsm=float(data["sum_dx_gsm"]),
            comp_dx_gsm=float(data["comp_dx_gsm"]),
            m2_gsm=float(data["m2_gsm"]),
            comp_m2_gsm=float(data["comp_m2_gsm"]),
            anchor_pressure=float(data["anchor_pressure"]),
            sum_dx_pressure=float(data["sum_dx_pressure"]),
            comp_dx_pressure=float(data["comp_dx_pressure"]),
            sum_gap_residual=float(data["sum_gap_residual"]),
            comp_gap_residual=float(data["comp_gap_residual"]),
            min_key=tuple(min_key_raw) if min_key_raw is not None else None,  # type: ignore[arg-type]
            max_key=tuple(max_key_raw) if max_key_raw is not None else None,  # type: ignore[arg-type]
        )

    @classmethod
    def from_snapshot_dict(cls, zone_idx: int, data: dict[str, Any]) -> ZoneShardAccumulator:
        """Best-effort reconstruction from a read-only snapshot (legacy payloads)."""
        count = int(data.get("count", 0))
        mean_gsm = float(data.get("mean_gsm", 0.0))
        variance = max(0.0, float(data.get("variance_gsm", 0.0)))
        mean_pressure = float(data.get("mean_pressure_kpa", 0.0))
        mean_gap = float(data.get("mean_gap_residual_mm", 0.0))
        return cls(
            zone_idx=zone_idx,
            count=count,
            anchor_gsm=mean_gsm,
            sum_dx_gsm=0.0,
            comp_dx_gsm=0.0,
            m2_gsm=variance * count,
            comp_m2_gsm=0.0,
            anchor_pressure=mean_pressure,
            sum_dx_pressure=0.0,
            comp_dx_pressure=0.0,
            sum_gap_residual=mean_gap * count,
            comp_gap_residual=0.0,
            min_key=None,
            max_key=None,
        )


@dataclass(frozen=True)
class ZoneMetricSnapshot:
    """Readable summary metrics for a single aggregated air-knife zone."""

    zone_idx: int
    count: int
    mean_gsm: float
    variance_gsm: float
    mean_pressure_kpa: float
    mean_gap_residual_mm: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "zone_idx": self.zone_idx,
            "count": self.count,
            "mean_gsm": self.mean_gsm,
            "variance_gsm": self.variance_gsm,
            "mean_pressure_kpa": self.mean_pressure_kpa,
            "mean_gap_residual_mm": self.mean_gap_residual_mm,
        }


@dataclass(frozen=True)
class ShardAggregateBatch:
    """Aggregated multi-zone shard state ready for merging or persistence."""

    shard_id: str
    policy_version: int
    total_active_count: int
    zone_states: dict[int, ZoneShardAccumulator]
    digest: str

    def snapshots(self) -> dict[int, ZoneMetricSnapshot]:
        return {z_idx: acc.to_snapshot() for z_idx, acc in sorted(self.zone_states.items())}

    def to_dict(self) -> dict[str, Any]:
        return {
            "shard_id": self.shard_id,
            "policy_version": self.policy_version,
            "total_active_count": self.total_active_count,
            "digest": self.digest,
            "zones": {str(z): snap.to_dict() for z, snap in self.snapshots().items()},
        }

    def to_state_dict(self) -> dict[str, Any]:
        """Full accumulator state for lossless WAL payload rehydration."""
        return {
            "shard_id": self.shard_id,
            "policy_version": self.policy_version,
            "total_active_count": self.total_active_count,
            "digest": self.digest,
            "zones": {str(z): acc.to_state_dict() for z, acc in sorted(self.zone_states.items())},
        }

    @classmethod
    def from_state_dict(cls, data: dict[str, Any]) -> ShardAggregateBatch:
        """Rebuild a batch from :meth:`to_state_dict` payload (exact moments)."""
        zones: dict[int, ZoneShardAccumulator] = {}
        for raw_z, raw_acc in (data.get("zones") or {}).items():
            acc = ZoneShardAccumulator.from_state_dict(raw_acc)
            zones[int(raw_z)] = acc
        return cls(
            shard_id=str(data.get("shard_id", "rehydrated")),
            policy_version=int(data.get("policy_version", 1)),
            total_active_count=int(data.get("total_active_count", sum(a.count for a in zones.values()))),
            zone_states=zones,
            digest=str(data.get("digest", "")),
        )

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> ShardAggregateBatch:
        """Rehydrate from a coordinator commit payload, supporting legacy snapshot-only JSON."""
        state = payload.get("shard_state")
        if isinstance(state, dict) and state.get("zones"):
            return cls.from_state_dict(state)
        shard_summary = payload.get("shard")
        if isinstance(shard_summary, dict) and shard_summary.get("zones"):
            zones = {
                int(z_idx): ZoneShardAccumulator.from_snapshot_dict(int(z_idx), snap)
                for z_idx, snap in shard_summary["zones"].items()
            }
            return cls(
                shard_id=str(shard_summary.get("shard_id", "rehydrated")),
                policy_version=int(shard_summary.get("policy_version", 1)),
                total_active_count=int(shard_summary.get("total_active_count", sum(a.count for a in zones.values()))),
                zone_states=zones,
                digest=str(shard_summary.get("digest", "")),
            )
        return cls(
            shard_id="empty-rehydrated",
            policy_version=int(payload.get("policy_version", 1)),
            total_active_count=0,
            zone_states={},
            digest="",
        )
