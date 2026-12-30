"""Detect phase-green / same-numbered overlap yellow-or-red conflicts."""

from __future__ import annotations

from typing import TYPE_CHECKING, Optional, Union

import pandas as pd
from .phase_conflict_processing import run_conflict_queries, validate_timeline

if TYPE_CHECKING:
    import duckdb


OVERLAP_DUAL_INDICATION_COLUMNS = [
    "DeviceId",
    "Phase",
    "Date",
    "ConflictStart",
    "ConflictEnd",
    "DurationSeconds",
    "OverlapIndication",
]


# Reads the clean indications phase_conflict_processing builds (valid intervals
# overlapping no invalid interval of their signal), and the greens that began in
# their own overlap's yellow whose only invalid interval is that overlap's red
# with no logged end (UNENDED_RED_SQL).
CONFLICT_SQL = """
WITH clean_timeline AS (
    SELECT * FROM clean_indications
    UNION
    SELECT * FROM unended_red_indications
),
phase_green AS (
    SELECT
        CAST(DeviceId AS VARCHAR) AS DeviceId,
        TRY_CAST(EventValue AS INTEGER) AS Phase,
        StartTime,
        EndTime
    FROM clean_timeline
    WHERE EventClass = 'Green'
      AND TRY_CAST(EventValue AS INTEGER) IN ({phase_numbers})
),
overlap_not_green AS (
    SELECT
        CAST(DeviceId AS VARCHAR) AS DeviceId,
        TRY_CAST(EventValue AS INTEGER) AS Phase,
        EventClass,
        StartTime,
        EndTime
    FROM clean_timeline
    WHERE EventClass IN ('Overlap Yellow', 'Overlap Red')
      AND TRY_CAST(EventValue AS INTEGER) IN ({phase_numbers})
)
SELECT
    green.DeviceId,
    green.Phase,
    GREATEST(green.StartTime, overlap.StartTime) AS ConflictStart,
    LEAST(green.EndTime, overlap.EndTime) AS ConflictEnd,
    DATE_DIFF(
        'millisecond',
        GREATEST(green.StartTime, overlap.StartTime),
        LEAST(green.EndTime, overlap.EndTime)
    ) / 1000.0 AS DurationSeconds,
    overlap.EventClass AS OverlapIndication
FROM phase_green AS green
JOIN overlap_not_green AS overlap
  ON green.DeviceId = overlap.DeviceId
 AND green.Phase = overlap.Phase
 AND green.StartTime < overlap.EndTime
 AND overlap.StartTime < green.EndTime
ORDER BY green.DeviceId, ConflictStart, green.Phase
"""


def _empty_conflicts() -> pd.DataFrame:
    return pd.DataFrame(columns=OVERLAP_DUAL_INDICATION_COLUMNS)


def overlap_dual_indication_sql(config: Optional[dict] = None) -> Optional[str]:
    """The overlap dual indication query for this config, None when the check is off."""
    config = config or {}
    if not bool(config.get("overlap_dual_indications_enabled", False)):
        return None
    phases = sorted({
        int(phase)
        for phase in config.get("overlap_dual_indication_phases", [])
        if pd.notna(phase) and int(phase) > 0
    })
    if not phases:
        return None
    return CONFLICT_SQL.format(phase_numbers=", ".join(str(phase) for phase in phases))


def dual_indications_frame(conflicts: pd.DataFrame) -> pd.DataFrame:
    """The query's rows as the report's overlap dual indication alerts."""
    if conflicts.empty:
        return _empty_conflicts()

    conflicts["ConflictStart"] = pd.to_datetime(conflicts["ConflictStart"], errors="coerce")
    conflicts["ConflictEnd"] = pd.to_datetime(conflicts["ConflictEnd"], errors="coerce")
    conflicts["Date"] = conflicts["ConflictStart"].dt.normalize()
    conflicts["Phase"] = pd.to_numeric(conflicts["Phase"], errors="coerce").astype("Int64")
    conflicts = conflicts.dropna(subset=["ConflictStart", "ConflictEnd", "Date", "Phase"])
    conflicts = conflicts[conflicts["DurationSeconds"] > 0].copy()

    return conflicts.reindex(columns=OVERLAP_DUAL_INDICATION_COLUMNS)


LOGGING_ERROR_NOTE = "Data logging error, can be ignored for now"


def note_logging_errors(conflicts: pd.DataFrame, signals: Optional[pd.DataFrame], config: Optional[dict] = None) -> pd.DataFrame:
    """conflicts with a Note on the ones known_logging_errors names: {signal code or name: [phase or overlap numbers]}, places
    where the event log is known to miss the overlap turning green while the signal indications are correct."""
    known = (config or {}).get("known_logging_errors") or {}
    if conflicts is None or conflicts.empty or signals is None or not known:
        return conflicts
    names = signals.assign(DeviceId=signals["DeviceId"].astype(str)).drop_duplicates("DeviceId").set_index("DeviceId")["Name"].astype(str)

    def is_known(device, phase):
        name = names.get(str(device), "")
        return any((name == key or name.split("-")[0].strip() == key) and int(phase) in numbers for key, numbers in known.items())

    noted = conflicts.copy()
    noted["Note"] = [LOGGING_ERROR_NOTE if is_known(device, phase) else "" for device, phase in zip(noted["DeviceId"], noted["Phase"])]
    return noted


def process_overlap_dual_indications(
    timeline: Union[pd.DataFrame, "duckdb.DuckDBPyRelation", None],
    config: Optional[dict] = None,
) -> pd.DataFrame:
    """Return valid same-numbered phase-green/overlap-yellow-or-red conflicts."""
    sql = overlap_dual_indication_sql(config)
    if sql is None:
        return _empty_conflicts()
    df = validate_timeline(timeline, " for overlap dual indications")
    if df is None:
        return _empty_conflicts()
    return dual_indications_frame(run_conflict_queries(df, {"dual": sql})["dual"])
