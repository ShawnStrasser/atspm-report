"""Cycle Longer than Demand: signals that run together on a long cycle (MIN_CYCLE seconds or more) that even the busiest
of them does not need (research of 2026-12-09, weekdays 11-25 to 12-08). On by default (ENABLED; user, 2026-12-09).

One row per group of signals, keyed on its busiest member. For each signal and hour (HOURS) of the judged weekdays:

  needed cycle  each phase's share of the cycle at the cycle it would need, summed by ring and barrier (standard phasing:
                ring 1 is phases 1 to 4, ring 2 is 5 to 8; 1, 2, 5, 6 one side of the barrier, 3, 4, 7, 8 the other),
                yellow and red clearance included, found by iterating the cycle to a fixed point:
                - a coordinated phase needs its busiest lane's vehicles per cycle at SAT_FLOW, sized to TARGET_X, plus
                  STARTUP; the busiest lane is the advance or count zone of the phase with the most vehicles per lane;
                - a side-street phase needs the green it used (Green_Time of the split failure table) times SIDE_FACTOR,
                  scaled to the new cycle, in the share of cycles it was served (a phase called on few cycles counts
                  little);
                - every phase at least its minimum green, and a phase with ped service its walk plus ped clearance.
  coordinated   the phases event 152 names on the report day (when logged); else phases 2 and 6.
  judged        side-street phases end by gap-out on SIDE_GAP_SHARE of their greens and no phase has split failures on
                MAX_SPLIT_FAIL of its cycles: the side streets have time to spare and nothing waits past a green.

A group (the neighbour pairs the Coordination Plans check learns, joined) is long that hour when every member with a
steady cycle was judged, there are two or more of them, the longest cycle is MIN_CYCLE or more and every member needs no
more than RATIO of its own cycle. Listed when long DAY_HOURS hours a day on DAYS_SEEN of the judged days.

No measure from a faulting detector: an hour with a known fault on a phase's advance or count zone leaves that phase's
volume out (so a coordinated phase without it leaves the hour unjudged), and an hour with a fault on any stop-bar zone of
the signal is left out whole (its split failures cannot be trusted).
"""

from __future__ import annotations

import json
from typing import Optional

import numpy as np
import pandas as pd

from . import measure_inputs
from . import timing_insights as ti
from .coordination_check import COORDINATION_HISTORY_DAYS, CORRIDOR_COLUMN, LEARNED, plan_findings, signal_number
from .duckdb_utils import columns as table_columns, is_relation, query_table, to_pandas
from .preempt_cascade import signal_neighbours
from .utils import log_message

CHECK = ti.CYCLE_LONG              # its Timing Insights table
CONFIG_SWITCH = ti.CYCLE_CONFIG           # the report's switch (config key): cycle_demand_enabled
NOTE = ti.NOTES[CHECK]             # the table's note (findings only, no advice)
ENABLED = ti.CHECK_DEFAULTS[CONFIG_SWITCH]   # its default: on (user, 2026-12-09)

# ---- Thresholds: study of 2026-12-09 (week to 12/2: 10 groups, 31 signals at RATIO 0.75; 9 at 0.70, 10 at 0.80) -------
HOURS = (5, 21)                    # hours judged, 5:00 to 21:59
MIN_CYCLE = 90                     # the group's longest cycle in the hour, s (long cycles only: UDOT ATSPM Use Cases 2020
                                   # s2.4 cut a 110 s cycle to 90 s for main-street green going unused)
SAT_FLOW = 1800.0                  # veh/h/lane, practical saturation flow (FHWA Signal Timing Manual 2008 ch 3: base 1900)
TARGET_X = 0.8                     # degree of saturation the needed cycle is sized for (FHWA STM 2008 ch 6 / NCHRP 812:
                                   # 0.85 to 0.90 acceptable; 0.8 leaves margin)
SIDE_FACTOR = 1.3                  # side-street green used, raised toward its 85th percentile (UDOT natural cycle length)
STARTUP = 2.0                      # start-up lost time per phase, s (FHWA STM 2008)
SIDE_GAP_SHARE = 0.8               # side-street phases end by gap-out on this share of their greens (the user's idea)
MAX_SPLIT_FAIL = 0.10              # and no phase has split failures on this share of its cycles
RATIO = 0.75                       # every member needs at most this share of its cycle (study 2026-12-09; the reviewer's
                                   # alternative 0.8 adds two borderline groups, e.g. 2B036 needing 87-101 s of 120 s)
RARE_SHARE = 0.1                   # a side phase served on fewer cycles than this and without green data needs only its ped
DAY_HOURS, DAYS_SEEN = 2, 3        # long this many hours a day on this many of the judged days (as Timing Insights)
# A cycle is set for a whole corridor, never judged at one signal alone (user, 2026-12-09). The corridors are the signals
# table's corridor column (the Coordination Plans check's groups), else the learned neighbour pairs; and two signals
# within SAME_CYCLE_MILES that run the same cycle (or half or double) in SAME_CYCLE_SHARE of the judged hours either of
# them is coordinated (SAME_CYCLE_MIN_HOURS or more) join one corridor: the corridor groups stop at links over half a
# mile, which split 2B045 from 2B041-2B044 (0.52 mi, same 95-130 s plans) and 01068 from 01069 (0.68 mi, same 120 s).
SAME_CYCLE_MILES = 1.0
SAME_CYCLE_SHARE = 0.75
SAME_CYCLE_MIN_HOURS = 20
# The chart shades the hours the cycle is too high a little more loosely than the check lists a corridor, so one hour
# just short of a limit does not break the band (user, 2026-12-09): every member needs CHART_RATIO of its cycle or less,
# side streets gap out on CHART_SIDE_GAP_SHARE of greens, no phase fails on CHART_SPLIT_FAIL of cycles, on
# CHART_DAY_SHARE of the days the corridor was listed.
CHART_RATIO = 0.8
CHART_SIDE_GAP_SHARE = 0.75
CHART_SPLIT_FAIL = 0.15
CHART_DAY_SHARE = 0.5
CHART_TOP = 1.5                    # the chart's axis stops at this times the longest cycle
MAX_ITERATIONS = 30                # the needed cycle is iterated to its fixed point (as the study)

# The timings come from the report day's events (event_timings), never from controller settings. For a phase they do not
# show: phases 2 and 6 coordinated, yellow plus red clearance 5 s, walk (7 s, MUTCD 4E.06's minimum) plus ped clearance
# 17 s. The minimum green is not logged: MIN_GREEN, the least a phase is given.
DEFAULT_COORDINATED = (2, 6)
DEFAULT_CLEARANCE = 5.0
DEFAULT_PED = 24.0
MIN_GREEN = 5.0
COORD_PHASE_EVENT = 152            # logged each cycle, Parameter the coordinated phase
COORD_MIN_EVENTS, COORD_SHARE = 5, 0.2   # coordinated: this many of them, and this share of the signal's most logged phase
PED_QUANTILE = 0.1                 # walk plus ped clearance: this quantile of the day's (a walk can rest or be extended)
TIMING_COLUMNS = ['DeviceId', 'Phase', 'Clearance', 'Ped', 'Coordinated']

ALERT_COLUMNS = ti.ALERT_COLUMNS
LINE_COLOURS = list(ti.PHASE_COLOURS.values())
CYCLE_COLOUR, LISTED_BAND = ti.INK, '#d04a3c'


def _empty() -> pd.DataFrame:
    return pd.DataFrame(columns=ALERT_COLUMNS)


def _read(table, wanted: list, days: list, devices, required: list = ()) -> pd.DataFrame:
    """The rows of these days (of these devices) with the wanted columns the table has; the required ones must be there."""
    have = set(table_columns(table))
    missing = [c for c in list(required) + ['TimeStamp', 'DeviceId'] if c not in have]
    if missing:
        raise ValueError(f"cycle demand: a table lacks columns {missing}")
    return measure_inputs.rows_on_days(table, ', '.join(c for c in wanted if c in have), days, devices)


def _read_counts(actuations, zones: pd.DataFrame, days: list) -> pd.DataFrame:
    """The 15-minute counts of these zones (DeviceId, Detector) on these days, filtered before anything is read."""
    days = sorted(pd.Timestamp(d).normalize() for d in days)
    keys = ', '.join("'" + f"{d}|{int(z)}".replace("'", "''") + "'" for d, z in zip(zones['DeviceId'], zones['Detector']))
    where = (measure_inputs._where(days[0], days[-1] + pd.Timedelta(days=1), None, days)
             + f" AND (CAST(DeviceId AS VARCHAR) || '|' || CAST(CAST(Detector AS INTEGER) AS VARCHAR)) IN ({keys})")
    columns = 'TimeStamp, DeviceId, Detector, Total'
    if is_relation(actuations):
        return actuations.filter(where).project(columns).df()
    con = measure_inputs.connect()
    try:
        con.register('t', to_pandas(actuations))
        return con.execute(f"SELECT {columns} FROM t WHERE {where}").df()
    finally:
        con.close()


def _series(values: pd.Series) -> list:
    return [None if pd.isna(v) else round(float(v), 1) for v in values]


def _no_timings() -> pd.DataFrame:
    return pd.DataFrame({'DeviceId': pd.Series(dtype=str), 'Phase': pd.Series(dtype='int64'), 'Clearance': pd.Series(dtype=float),
                         'Ped': pd.Series(dtype=float), 'Coordinated': pd.Series(dtype='boolean')})


def event_timings(timeline_day: Optional[pd.DataFrame], controller_events=None, day=None) -> pd.DataFrame:
    """Each phase's timings as the signal ran them (TIMING_COLUMNS), from one day of timeline rows: the median yellow plus
    the median red clearance, and the PED_QUANTILE of walk plus ped clearance (Ped Service). Coordinated: named by event 152
    of `day` in controller_events, else (the signal logs none) empty."""
    parts = []
    if timeline_day is not None and not timeline_day.empty:
        rows = timeline_day.loc[timeline_day['EventClass'].isin(['Yellow', 'Red', 'Ped Service']),
                                [c for c in ('DeviceId', 'EventClass', 'EventValue', 'Duration', 'IsValid') if c in timeline_day.columns]]
        if 'IsValid' in rows.columns:
            rows = rows[rows['IsValid'].fillna(False).astype(bool)]
        rows = rows.assign(DeviceId=rows['DeviceId'].astype(str), EventClass=rows['EventClass'].astype(str),
                           Phase=pd.to_numeric(rows['EventValue'], errors='coerce'))
        rows = rows[rows['Phase'].between(1, 8) & (rows['Duration'] > 0)].astype({'Phase': 'int64'})
        ped = rows['EventClass'] == 'Ped Service'
        clear = rows[~ped].groupby(['DeviceId', 'Phase', 'EventClass'])['Duration'].median().unstack()
        clear = clear.reindex(columns=['Yellow', 'Red'])
        parts = [clear['Yellow'].add(clear['Red'], fill_value=0).where(clear['Yellow'].notna()).rename('Clearance'),
                 rows[ped].groupby(['DeviceId', 'Phase'])['Duration'].quantile(PED_QUANTILE).rename('Ped')]
    if controller_events is not None and day is not None:
        start = pd.Timestamp(day).normalize()
        named = query_table(controller_events, f"""
            SELECT * FROM (
                SELECT CAST(DeviceId AS VARCHAR) AS DeviceId, CAST(Parameter AS BIGINT) AS Phase, count(*) AS n FROM raw
                WHERE EventId = {COORD_PHASE_EVENT} AND Parameter BETWEEN 1 AND 16
                  AND TimeStamp >= TIMESTAMP '{start}' AND TimeStamp < TIMESTAMP '{start}' + INTERVAL 1 DAY GROUP BY ALL)
            QUALIFY n >= {COORD_MIN_EVENTS} AND n >= {COORD_SHARE} * max(n) OVER (PARTITION BY DeviceId)""")
        parts.append(named.assign(Coordinated=True).set_index(['DeviceId', 'Phase'])['Coordinated'].astype('boolean'))
    if not parts:
        return _no_timings()
    return pd.concat(parts, axis=1).rename_axis(['DeviceId', 'Phase']).reset_index().reindex(columns=TIMING_COLUMNS)


def _groups(pairs: pd.DataFrame, singles=()) -> pd.DataFrame:
    """DeviceId -> grp: the connected groups of the learned neighbour pairs (and these signals on their own)."""
    pairs = pairs[pairs['Kind'] == LEARNED]
    parent: dict = {str(x): str(x) for x in singles}

    def find(x):
        parent.setdefault(x, x)
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x
    for a, b in zip(pairs['DeviceId'].astype(str), pairs['NextDeviceId'].astype(str)):
        parent[find(a)] = find(b)
    return pd.DataFrame({'DeviceId': pd.Series(list(parent), dtype=str),
                         'grp': pd.Series([find(x) for x in parent], dtype=str)})


def build_cycle_alerts(split_failures, terminations, coordination_agg, report_day, signals: Optional[pd.DataFrame],
                       pedestrian=None, actuations=None, detectors: Optional[pd.DataFrame] = None,
                       faults: Optional[pd.DataFrame] = None, timings: Optional[pd.DataFrame] = None, pairs: Optional[pd.DataFrame] = None,
                       at_capacity=(), verbosity: int = 0, days_with_data: bool = True) -> pd.DataFrame:
    """The groups of signals running a cycle longer than their demand, as Timing Insights rows (ALERT_COLUMNS, Phase 0,
    Check CHECK), one per group keyed on its busiest member. Empty, quietly, without split failures, terminations,
    coordination, signals, actuations or detectors, or a report day.

    detectors: detector_info() rows (DeviceId, Detector, Phase, Function, Lanes): the advance and count zones give the
    busiest lane's volume. faults: SPAN_COLUMNS spans (measure_inputs.fault_spans with zones_of=WITH_COUNT_ZONES).
    timings: event_timings of the report day; without them the defaults above. pairs: the neighbour pairs the
    Coordination Plans check learned (its 'pairs'); without them they are learned here from coordination_agg's last
    COORDINATION_HISTORY_DAYS days. at_capacity: signals Max Capacity lists; a corridor with one of them is never told
    (the busiest signal sets the cycle; user, 2026-12-10). days_with_data: judge the last weekdays with data at half of
    the signals or more, not the last weekdays whether or not data came in."""
    if report_day is None or signals is None or 'DeviceId' not in signals.columns:
        return _empty()
    if not all(measure_inputs.present(t) for t in (split_failures, terminations, coordination_agg, actuations)):
        return _empty()
    if detectors is None or detectors.empty:
        return _empty()
    days = ti.judged_days(report_day)
    if days and days_with_data:
        # a corridor is judged on the same days at all its signals: the last weekdays with data at most signals
        days = ti.common_days(ti.judged_by_signal(terminations, report_day))
    if not days:
        return _empty()
    signals = to_pandas(signals)
    if CORRIDOR_COLUMN in signals.columns:
        given = signals.assign(DeviceId=signals['DeviceId'].astype(str),
                               corridor=signals[CORRIDOR_COLUMN].astype('string').str.strip())
        given = given[given['corridor'].notna() & (given['corridor'] != '')].drop_duplicates('DeviceId')
        groups = pd.DataFrame({'DeviceId': given['DeviceId'], 'grp': 'c:' + given['corridor'].astype(str)})
        alerts = corridor_alerts(days, split_failures, terminations, coordination_agg, signals, pedestrian, actuations,
                                 detectors, faults, timings, groups, at_capacity)
        log_message(f"Cycle longer than demand: {len(alerts)} corridors on {days[0]:%Y-%m-%d} ({len(days)} weekdays "
                    "judged).", 1, verbosity)
        return alerts
    if pairs is None:
        end = pd.Timestamp(report_day).normalize() + pd.Timedelta(days=1)
        history = measure_inputs.rows(coordination_agg, 'TimeStamp, DeviceId, Pattern, CycleLength',
                                      end - pd.Timedelta(days=COORDINATION_HISTORY_DAYS), end,
                                      sorted(signals['DeviceId'].astype(str).unique()))
        pairs = plan_findings(history, signals, report_day)['pairs']
    if pairs is None or pairs.empty:
        return _empty()
    missing = [c for c in ('DeviceId', 'NextDeviceId', 'Kind') if c not in pairs.columns]
    if missing:
        raise ValueError(f"cycle demand: the neighbour pairs lack columns {missing}")
    groups = _groups(pairs, signals['DeviceId'].astype(str))
    alerts = corridor_alerts(days, split_failures, terminations, coordination_agg, signals, pedestrian, actuations,
                             detectors, faults, timings, groups, at_capacity)
    log_message(f"Cycle longer than demand: {len(alerts)} groups on {days[0]:%Y-%m-%d} ({len(days)} weekdays judged).",
                1, verbosity)
    return alerts


def _same_cycle(con, groups: pd.DataFrame, signals: pd.DataFrame) -> pd.DataFrame:
    """groups with the corridors joined that two signals within SAME_CYCLE_MILES running the same cycle link (co_in on
    the connection: the judged days' coordination rows)."""
    near = signal_neighbours(signals, SAME_CYCLE_MILES)
    if near.empty:
        return groups
    h0, h1 = HOURS
    con.register('near_in', near[near['DeviceId'] < near['NextDeviceId']])
    links = con.execute(f"""
        WITH hc AS (SELECT CAST(DeviceId AS VARCHAR) AS DeviceId, CAST(TimeStamp AS DATE) AS dy, hour(TimeStamp) AS hr,
                           max(CycleLength)::DOUBLE AS cl
                    FROM co_in WHERE hour(TimeStamp) BETWEEN {h0} AND {h1} GROUP BY ALL)
        SELECT n.DeviceId, n.NextDeviceId FROM near_in n
        JOIN hc a ON a.DeviceId = n.DeviceId JOIN hc b ON b.DeviceId = n.NextDeviceId AND b.dy = a.dy AND b.hr = a.hr
        GROUP BY ALL
        HAVING count(*) FILTER (a.cl > 0 OR b.cl > 0) >= {SAME_CYCLE_MIN_HOURS}
           AND count(*) FILTER (a.cl > 0 AND b.cl > 0 AND (a.cl = b.cl OR a.cl = 2 * b.cl OR 2 * a.cl = b.cl))
               >= {SAME_CYCLE_SHARE} * count(*) FILTER (a.cl > 0 OR b.cl > 0)""").df()
    parent: dict = {}

    def find(x):
        parent.setdefault(x, x)
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x
    for d, g in zip(groups['DeviceId'], groups['grp']):
        parent[find('d:' + d)] = find('g:' + g)
    for a, b in zip(links['DeviceId'], links['NextDeviceId']):
        parent[find('d:' + a)] = find('d:' + b)
    devices = sorted({k[2:] for k in parent if k.startswith('d:')})
    return pd.DataFrame({'DeviceId': pd.Series(devices, dtype=str),
                         'grp': pd.Series([find('d:' + d) for d in devices], dtype=str)})


def corridor_alerts(days: list, split_failures, terminations, coordination_agg, signals: pd.DataFrame, pedestrian,
                    actuations, detectors: pd.DataFrame, faults, timings, groups: pd.DataFrame,
                    at_capacity=()) -> pd.DataFrame:
    """build_cycle_alerts over these judged days (newest first) and groups (DeviceId, grp), leaving out every corridor
    with a signal in at_capacity."""
    if groups.empty:
        return _empty()
    known = set(signals['DeviceId'].astype(str))
    groups = groups[groups['DeviceId'].isin(known)]
    h0, h1 = HOURS
    coord = _read(coordination_agg, ['TimeStamp', 'DeviceId', 'Pattern', 'CycleLength'], days,
                     sorted(known), required=['Pattern', 'CycleLength'])
    con = measure_inputs.connect()
    try:
        con.register('co_in', coord)
        groups = _same_cycle(con, groups, signals)
        # a corridor with a signal at capacity runs the cycle its busiest signal needs: never told
        full = set(groups.loc[groups['DeviceId'].isin({str(d) for d in at_capacity}), 'grp'])
        groups = groups[~groups['grp'].isin(full)]
        if groups.empty:
            return _empty()
        con.register('groups', groups)
        # each signal's steady cycle each hour (one cycle all hour, all four bins, none free or flash)
        con.execute(f"""CREATE TEMP TABLE ch AS
            SELECT CAST(DeviceId AS VARCHAR) AS DeviceId, CAST(TimeStamp AS DATE) AS dy, hour(TimeStamp) AS hr,
                   mode(Pattern ORDER BY Pattern) AS pattern, max(CycleLength)::DOUBLE AS cl
            FROM co_in WHERE hour(TimeStamp) BETWEEN {h0} AND {h1} GROUP BY ALL
            HAVING min(CycleLength) = max(CycleLength) AND max(CycleLength) > 0 AND count(DISTINCT TimeStamp) >= 4
               AND bool_and(coalesce(Pattern NOT IN (254, 255), TRUE))""")
        # only groups with a long-cycle hour are worth reading the other tables for
        devices = con.execute(f"""
            SELECT DISTINCT g.DeviceId FROM groups g WHERE g.grp IN (
                SELECT g2.grp FROM ch JOIN groups g2 USING (DeviceId) GROUP BY g2.grp, ch.dy, ch.hr
                HAVING max(ch.cl) >= {MIN_CYCLE} AND count(*) >= 2)""").df()['DeviceId'].tolist()
        if not devices:
            return _empty()
        devices = sorted(devices)
        sf = _read(split_failures, ['TimeStamp', 'DeviceId', 'Phase', 'Green_Time', 'Split_Failure', 'Cycles'], days,
                      devices, required=['Green_Time', 'Split_Failure', 'Cycles'])
        term = _read(terminations, ['TimeStamp', 'DeviceId', 'Phase', 'PerformanceMeasure', 'Total'], days, devices,
                        required=['PerformanceMeasure', 'Total'])
        ped = (_read(pedestrian, ['TimeStamp', 'DeviceId', 'Phase', 'PedServices'], days, devices, required=['PedServices'])
               if measure_inputs.present(pedestrian) else
               pd.DataFrame({'TimeStamp': pd.Series(dtype='datetime64[us]'), 'DeviceId': pd.Series(dtype=str),
                             'Phase': pd.Series(dtype='int64'), 'PedServices': pd.Series(dtype=float)}))
        missing = [c for c in ('DeviceId', 'Detector', 'Phase', 'Function') if c not in detectors.columns]
        if missing:
            raise ValueError(f"cycle demand: the detector table lacks columns {missing}")
        zones = detectors[detectors['Function'].isin(['Advance', 'Count']) & detectors['Phase'].notna()
                          & detectors['DeviceId'].astype(str).isin(devices)]
        zones = pd.DataFrame({
            'DeviceId': zones['DeviceId'].astype(str), 'Detector': pd.to_numeric(zones['Detector']).astype('int64'),
            'Phase': zones['Phase'].astype('int64'),
            'Zone': zones['Function'].map({'Advance': measure_inputs.ADVANCE, 'Count': measure_inputs.COUNT}),
            'lanes': pd.to_numeric(zones['Lanes'], errors='coerce').fillna(1).clip(lower=1) if 'Lanes' in zones.columns
            else 1.0})
        counts = (_read_counts(actuations, zones, days) if not zones.empty else
                  pd.DataFrame({'TimeStamp': pd.Series(dtype='datetime64[us]'), 'DeviceId': pd.Series(dtype=str),
                                'Detector': pd.Series(dtype='int64'), 'Total': pd.Series(dtype=float)}))
        timings = timings if timings is not None and not timings.empty else _no_timings()
        faults = faults if faults is not None else measure_inputs.fault_spans()
        for name, frame in (('sf_in', sf), ('term_in', term), ('ped_in', ped), ('zones', zones), ('cnt_in', counts),
                            ('timings', timings), ('faults', faults)):
            con.register(name, frame)
        p = con.execute(_phase_hours_sql()).df()
        if p.empty:
            return _empty()
        hours = _needed(p)
        con.register('need', hours)
        return _listed(con, days, signals)
    finally:
        con.close()


def _phase_hours_sql() -> str:
    """One row per signal, steady-cycle hour and phase served: its terminations, green used, split failure share, ped
    floor, clearance and minimum green, coordinated or not, and its busiest lane's volume."""
    return f"""
    WITH coord AS (SELECT DISTINCT DeviceId FROM timings WHERE Coordinated),
    term AS (
        SELECT CAST(DeviceId AS VARCHAR) AS DeviceId, CAST(Phase AS INTEGER) AS Phase, CAST(TimeStamp AS DATE) AS dy,
               hour(TimeStamp) AS hr,
               coalesce(sum(Total) FILTER (WHERE PerformanceMeasure = 'GapOut'), 0)::DOUBLE AS gap,
               coalesce(sum(Total) FILTER (WHERE PerformanceMeasure IN ('GapOut', 'MaxOut', 'ForceOff')), 0)::DOUBLE AS n
        FROM term_in WHERE Phase BETWEEN 1 AND 8 GROUP BY ALL),
    sfh AS (
        SELECT CAST(DeviceId AS VARCHAR) AS DeviceId, CAST(Phase AS INTEGER) AS Phase, CAST(TimeStamp AS DATE) AS dy,
               hour(TimeStamp) AS hr, sum(Green_Time * Cycles) / nullif(sum(Cycles), 0) AS green,
               sum(Split_Failure) / nullif(sum(Cycles), 0) AS sfr
        FROM sf_in GROUP BY ALL),
    -- a phase needs its walk and ped clearance in the hours it served a pedestrian (one ped call in the window must
    -- not set every hour's need)
    hasped AS (
        SELECT CAST(DeviceId AS VARCHAR) AS DeviceId, CAST(Phase AS INTEGER) AS Phase, CAST(TimeStamp AS DATE) AS dy,
               hour(TimeStamp) AS hr FROM ped_in
        GROUP BY ALL HAVING sum(PedServices) > 0),
    -- the busiest lane of each phase: the advance or count zone with the most vehicles per lane, faulted zones left out
    vol AS (
        SELECT CAST(DeviceId AS VARCHAR) AS DeviceId, CAST(Detector AS INTEGER) AS Detector,
               time_bucket(INTERVAL 1 HOUR, TimeStamp) AS hts, sum(Total)::DOUBLE AS veh
        FROM cnt_in GROUP BY ALL),
    cvol AS (
        SELECT z.DeviceId, z.Phase, CAST(v.hts AS DATE) AS dy, hour(v.hts) AS hr, max(v.veh / z.lanes) AS vcrit
        FROM vol v JOIN zones z ON z.DeviceId = v.DeviceId AND z.Detector = v.Detector
        WHERE NOT EXISTS (SELECT 1 FROM faults f WHERE f.DeviceId = z.DeviceId AND f.Phase = z.Phase AND f.Zone = z.Zone
                          AND f.s < v.hts + INTERVAL 1 HOUR AND f.e > v.hts)
        GROUP BY ALL),
    base AS (SELECT c.DeviceId, c.dy, c.hr, c.cl, t.Phase, t.gap, t.n FROM ch c JOIN term t USING (DeviceId, dy, hr))
    SELECT b.DeviceId, b.dy, b.hr, b.cl, b.Phase, b.gap, b.n,
           CASE WHEN co.DeviceId IS NOT NULL THEN coalesce(x.Coordinated, FALSE)
                ELSE b.Phase IN {tuple(DEFAULT_COORDINATED)} END AS isco,
           f.green, f.sfr, coalesce(x.Clearance, {DEFAULT_CLEARANCE}) AS clr, {MIN_GREEN} AS ming,
           CASE WHEN hp.Phase IS NOT NULL THEN coalesce(x.Ped, {DEFAULT_PED}) ELSE 0 END AS pedfloor,
           v.vcrit,
           EXISTS (SELECT 1 FROM faults m WHERE m.DeviceId = b.DeviceId AND m.Zone = '{measure_inputs.STOP_BAR}'
                   AND m.s < CAST(b.dy AS TIMESTAMP) + to_hours(b.hr + 1) AND m.e > CAST(b.dy AS TIMESTAMP) + to_hours(b.hr))
             AS stop_bar_fault
    FROM base b
    LEFT JOIN sfh f USING (DeviceId, Phase, dy, hr)
    LEFT JOIN timings x ON x.DeviceId = b.DeviceId AND x.Phase = b.Phase
    LEFT JOIN coord co ON co.DeviceId = b.DeviceId
    LEFT JOIN hasped hp ON hp.DeviceId = b.DeviceId AND hp.Phase = b.Phase AND hp.dy = b.dy AND hp.hr = b.hr
    LEFT JOIN cvol v ON v.DeviceId = b.DeviceId AND v.Phase = b.Phase AND v.dy = b.dy AND v.hr = b.hr"""


def _needed(p: pd.DataFrame) -> pd.DataFrame:
    """Per signal, day and hour judged: cl (its cycle), cstar (the cycle it needs) and r2 (cstar / cl when the side
    streets end their greens early and no phase fails, else 9: not short of demand)."""
    p = p.copy()
    p['isco'] = p['isco'].astype(bool)
    p['N'] = 3600.0 / p['cl']
    p['share'] = (p['n'] / p['N']).clip(upper=1.0)
    side = ~p['isco']
    p['ok'] = np.where(side, (p['share'] < RARE_SHARE) | p['green'].notna(), p['vcrit'].fillna(0) > 0)
    p['ok'] &= ~p['stop_bar_fault'].astype(bool)
    p['sgap'] = np.where(side, p['gap'], 0.0)
    p['sn'] = np.where(side, p['n'], 0.0)
    key = ['DeviceId', 'dy', 'hr']
    hours = p.groupby(key).agg(cl=('cl', 'first'), ok=('ok', 'all'), nco=('isco', 'sum'), sgap=('sgap', 'sum'),
                               sn=('sn', 'sum'), sfr=('sfr', 'max')).reset_index()
    hours = hours[hours['ok'] & (hours['nco'] >= 1)].reset_index(drop=True)
    columns = key + ['cl', 'cstar', 'r2', 'ratio', 'soft']
    if hours.empty:
        return pd.DataFrame({'DeviceId': pd.Series(dtype=str), 'dy': pd.Series(dtype='datetime64[us]'),
                             'hr': pd.Series(dtype='int64'), **{c: pd.Series(dtype=float) for c in ('cl', 'cstar', 'r2', 'ratio')},
                             'soft': pd.Series(dtype=bool)})
    p = p.merge(hours[key].assign(k=np.arange(len(hours))), on=key)
    k = p['k'].to_numpy()
    # ring and barrier slot: A1 phases 1-2, A2 5-6 (one side of the barrier), B1 3-4, B2 7-8
    ph = p['Phase'].to_numpy()
    slot = np.where(((ph - 1) % 4) // 2 == 0, 0, 2) + np.where(ph <= 4, 0, 1)
    isco = p['isco'].to_numpy()
    green = p['green'].to_numpy(dtype=float)
    no_green = np.isnan(green)
    green = np.nan_to_num(green)
    vcrit = p['vcrit'].fillna(0).to_numpy(dtype=float)
    ming, pedfloor, clr = (p[c].to_numpy(dtype=float) for c in ('ming', 'pedfloor', 'clr'))
    share, N = p['share'].to_numpy(dtype=float), p['N'].to_numpy(dtype=float)
    ped_only = np.where(pedfloor > 0, pedfloor + clr, 0.0)
    rare = ~isco & (share < RARE_SHARE) & no_green
    cl = hours['cl'].to_numpy(dtype=float)
    ratio = np.ones(len(hours))
    for _ in range(MAX_ITERATIONS):
        r = ratio[k]
        g_side = np.maximum(np.maximum(np.clip(SIDE_FACTOR * green - STARTUP, 0, None) * r + STARTUP, ming), pedfloor)
        g_co = np.maximum(np.maximum(vcrit / N * r * 3600.0 / SAT_FLOW / TARGET_X + STARTUP, ming), pedfloor)
        e = np.where(isco, g_co + clr, np.maximum(share * (g_side + clr), ped_only))
        e = np.where(rare, ped_only, e)
        sums = np.bincount(k * 4 + slot, weights=e, minlength=4 * len(hours)).reshape(-1, 4)
        cstar = np.maximum(sums[:, 0], sums[:, 1]) + np.maximum(sums[:, 2], sums[:, 3])
        new = np.clip(cstar / cl, 0.05, 3.0)
        done = np.allclose(new, ratio, atol=1e-4)
        ratio = new
        if done:
            break
    gap_share = (hours['sgap'] / hours['sn'].where(hours['sn'] > 0)).fillna(1).to_numpy()
    fails = hours['sfr'].fillna(0).to_numpy()
    satisfied = (gap_share >= SIDE_GAP_SHARE) & (fails < MAX_SPLIT_FAIL)
    hours['cstar'] = cstar
    hours['r2'] = np.where(satisfied, ratio, 9.0)
    hours['ratio'] = ratio
    hours['soft'] = (gap_share >= CHART_SIDE_GAP_SHARE) & (fails < CHART_SPLIT_FAIL)
    return hours[columns]


def _listed(con, days: list, signals: pd.DataFrame) -> pd.DataFrame:
    """The listed groups as alert rows, from ch, groups and need on the connection."""
    h0, h1 = HOURS
    con.execute("""CREATE TEMP TABLE j AS
        SELECT c.DeviceId, c.dy, c.hr, c.cl, g.grp, n.r2, n.cstar, n.ratio, n.soft
        FROM ch c JOIN groups g USING (DeviceId) LEFT JOIN need n USING (DeviceId, dy, hr)""")
    con.execute(f"""CREATE TEMP TABLE hit AS
        SELECT grp, dy, hr, max(cl) AS clmax FROM j GROUP BY ALL
        HAVING count(*) >= 2 AND count(r2) = count(*) AND max(cl) >= {MIN_CYCLE} AND max(r2) <= {RATIO}""")
    con.execute(f"""CREATE TEMP TABLE hit_days AS
        SELECT grp, dy FROM hit GROUP BY ALL HAVING count(*) >= {DAY_HOURS}""")
    found = con.execute(f"""
        SELECT grp, count(*) AS days_seen FROM hit_days GROUP BY ALL HAVING count(*) >= {DAYS_SEEN}""").df()
    if found.empty:
        return _empty()
    con.register('found', found)
    # the listed hours: long hours on the days that count
    con.execute("""CREATE TEMP TABLE lh AS
        SELECT h.* FROM hit h JOIN hit_days d USING (grp, dy) WHERE h.grp IN (SELECT grp FROM found)""")
    members = con.execute("""
        SELECT j.grp, j.DeviceId, max(j.cstar) AS need_max, avg(j.cstar) AS need_avg, count(*) AS n_hours
        FROM j JOIN lh USING (grp, dy, hr) GROUP BY ALL""").df()
    totals = con.execute("SELECT grp, count(*) AS n_hours, mode(clmax ORDER BY clmax) AS cycle FROM lh GROUP BY ALL").df()
    # the chart's cycle: every coordinated hour (a plan change inside the hour too), so the line does not break
    cycle_by_hour = con.execute(f"""
        SELECT grp, hr, avg(clmax) AS cycle FROM (
            SELECT g.grp, CAST(c.TimeStamp AS DATE) AS dy, hour(c.TimeStamp) AS hr, max(c.CycleLength)::DOUBLE AS clmax
            FROM co_in c JOIN groups g ON g.DeviceId = CAST(c.DeviceId AS VARCHAR)
            WHERE g.grp IN (SELECT grp FROM found) AND hour(c.TimeStamp) BETWEEN {h0} AND {h1} AND c.CycleLength > 0
            GROUP BY ALL)
        GROUP BY ALL""").df()
    need_by_hour = con.execute("""
        SELECT j.grp, j.DeviceId, j.hr, avg(j.cstar) AS need FROM j WHERE j.grp IN (SELECT grp FROM found)
          AND j.cstar IS NOT NULL GROUP BY ALL""").df()
    # the shaded hours: CHART_RATIO instead of RATIO, on any judged day
    listed_hours = con.execute(f"""
        SELECT grp, hr, count(*) AS n_days FROM (
            SELECT grp, dy, hr FROM j WHERE grp IN (SELECT grp FROM found) GROUP BY ALL
            HAVING count(*) >= 2 AND count(ratio) = count(*) AND bool_and(soft) AND max(cl) >= {MIN_CYCLE}
               AND max(ratio) <= {CHART_RATIO})
        GROUP BY ALL""").df()

    nd = len(days)
    names = signals.assign(DeviceId=signals['DeviceId'].astype(str)).drop_duplicates('DeviceId').set_index('DeviceId')['Name'] \
        if 'Name' in signals.columns else pd.Series(dtype=object)
    number = lambda d: signal_number(names.get(d, d))
    hours_axis = list(range(h0, h1 + 1))
    rows = []
    for r in found.itertuples(index=False):
        # the busiest: the member needing the longest cycle on average over the listed hours; the number told is the
        # longest any member needs in any listed hour
        mine = members[members['grp'] == r.grp].sort_values(['need_avg', 'need_max', 'DeviceId'],
                                                            ascending=[False, False, True])
        busiest = mine.iloc[0]
        peak = float(mine['need_max'].max())
        total = totals[totals['grp'] == r.grp].iloc[0]
        others = sorted(number(d) for d in mine['DeviceId'].iloc[1:])
        with_text = ' and '.join(', '.join(others).rsplit(', ', 1)) if others else ''
        per_day = float(total['n_hours']) / nd
        detail = (f"Runs a {float(total['cycle']):.0f} s cycle with {with_text} for {per_day:.1f} hours a day on "
                  f"{int(r.days_seen)} of {nd} weekdays; the busiest of them needs no more than about "
                  f"{peak:.0f} s: side streets end their greens early and no phase fails to clear "
                  "its queue.")
        cyc = cycle_by_hour[cycle_by_hour['grp'] == r.grp].set_index('hr')['cycle'].reindex(hours_axis)
        lh = listed_hours[listed_hours['grp'] == r.grp].set_index('hr')['n_days'].reindex(hours_axis).fillna(0)
        lines = []
        for d in mine['DeviceId']:
            need = need_by_hour[(need_by_hour['grp'] == r.grp) & (need_by_hour['DeviceId'] == d)].set_index('hr')['need']
            lines.append({'signal': number(d), 'need': _series(need.reindex(hours_axis)), 'busiest': d == busiest['DeviceId']})
        chart = {'hours': hours_axis, 'cycle': _series(cyc), 'members': lines, 'days': [f"{day:%Y-%m-%d}" for day in sorted(days)],
                 'listed': [bool(v >= max(1.0, r.days_seen * CHART_DAY_SHARE)) for v in lh]}
        rows.append(dict(DeviceId=str(busiest['DeviceId']), Phase=0, Check=CHECK, Severity=per_day, Rank=0,
                         Detail=detail, Donors='', DaysSeen=int(r.days_seen),
                         ChartData=json.dumps(chart, separators=(',', ':'))))
    alerts = pd.DataFrame(rows).assign(Date=pd.Timestamp(days[0]).normalize(), DaysJudged=nd)
    alerts['Date'] = alerts['Date'].astype('datetime64[us]')
    return alerts.sort_values(['Rank', 'Severity'], ascending=[True, False])[ALERT_COLUMNS].reset_index(drop=True)


# ======================================================================================================================
# Chart
# ======================================================================================================================

TITLE_H, LEGEND_ROW, PANEL_TITLE_H, PANEL_H, AXIS_H, DAYS_H = (ti.TITLE_H, ti.LEGEND_ROW, ti.PANEL_TITLE_H, ti.PANEL_H,
                                                               ti.AXIS_H, ti.DAYS_H)
DETAIL_LINE = 0.19       # inches per extra line of the detail under the title
DETAIL_CHARS = 105       # characters per detail line at the chart's width
LEGEND_COLUMNS = 6


def _layout(alert=None) -> tuple:
    """(detail lines, legend rows, figure height in inches) of an alert's chart."""
    import textwrap
    if alert is None:      # the usual chart: two lines of detail, one legend row
        return ['', ''], 1, TITLE_H + DETAIL_LINE + LEGEND_ROW + PANEL_TITLE_H + PANEL_H + AXIS_H + DAYS_H
    data = json.loads(alert['ChartData'])
    lines = textwrap.wrap(str(alert['Detail']), DETAIL_CHARS) or ['']
    entries = 1 + len(data['members']) + (1 if any(data.get('listed') or []) else 0)
    rows = -(-entries // LEGEND_COLUMNS)
    height = TITLE_H + (len(lines) - 1) * DETAIL_LINE + rows * LEGEND_ROW + PANEL_TITLE_H + PANEL_H + AXIS_H + DAYS_H
    return lines, rows, height


def cycle_chart(alert, name: str):
    """By hour of day: the cycle the group runs and the cycle each member needs (the busiest thick), the listed hours
    shaded; legend above, the judged weekdays under the axis."""
    from matplotlib.lines import Line2D
    from matplotlib.patches import Patch
    from .visualization import new_figure
    data = json.loads(alert['ChartData'])
    hours = data['hours']
    lines, legend_rows, height = _layout(alert)
    figure = new_figure((ti.CHART_WIDTH, height), dpi=110)
    ax = figure.add_axes([0.08, (AXIS_H + DAYS_H) / height, 0.905, PANEL_H / height])
    listed = data.get('listed') or []
    for hr, on in zip(hours, listed):
        if on:
            ax.axvspan(hr - 0.5, hr + 0.5, color=LISTED_BAND, alpha=0.08, lw=0, zorder=1)
    values = [v for v in data['cycle'] if v is not None]
    ax.plot(hours, [np.nan if v is None else v for v in data['cycle']], color=CYCLE_COLOUR, lw=2.4, zorder=4)
    handles, labels = [Line2D([0], [0], color=CYCLE_COLOUR, lw=2.4)], ['Cycle']
    for i, m in enumerate(data['members']):
        colour = LINE_COLOURS[i % len(LINE_COLOURS)]
        lw = 2.6 if m['busiest'] else 1.3
        ax.plot(hours, [np.nan if v is None else v for v in m['need']], color=colour, lw=lw, zorder=3 if m['busiest'] else 2)
        values += [v for v in m['need'] if v is not None]
        handles.append(Line2D([0], [0], color=colour, lw=lw))
        labels.append(f"{m['signal']} needs")
    if any(listed):
        handles.append(Patch(color=LISTED_BAND, alpha=0.2, lw=0))
        labels.append('Cycle Too High')
    cycles = [v for v in data['cycle'] if v is not None] or [60.0]
    ax.set_ylim(0, min(max(values + [60.0]) * 1.1, CHART_TOP * max(cycles)))
    ticks = [h for h in hours if h % 3 == 0]
    ax.set_xticks(ticks)
    ax.set_xticklabels([f'{h}:00' for h in ticks])
    ax.set_xlim(hours[0] - 0.5, hours[-1] + 0.5)
    ti._style(ax, 'Cycle and Needed Cycle', '', 'Seconds')
    figure.text(0.01, 1 - 0.08 / height, name, fontsize=11, fontweight='bold', va='top')
    figure.text(0.01, 1 - 0.34 / height, '\n'.join(lines), fontsize=9.5, color='#333333', va='top', linespacing=1.25)
    # The judged days go under the hour of day axis, not in the title (as Timing Insights).
    figure.text(0.5, 0.06 / height, ti.judged_label(alert, data), fontsize=9.5, ha='center', va='bottom')
    top = TITLE_H + (len(lines) - 1) * DETAIL_LINE
    figure.legend(handles, labels, loc='upper left', bbox_to_anchor=(0.01, 1 - top / height), ncol=LEGEND_COLUMNS,
                  fontsize=9, frameon=False, handlelength=1.8, columnspacing=0.9, handletextpad=0.4)
    figure.report_own_proportions = True     # drawn page-wide at its own height
    return figure


def chart_height_inches(alert=None) -> float:
    """The chart's height on the page, drawn 6.5 inches wide (of this alert's chart: its detail and legend can take
    more lines; without an alert, the usual two lines of detail and one legend row)."""
    return _layout(alert)[2] * 6.5 / ti.CHART_WIDTH
