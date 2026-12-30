"""How urgent each flagged detector or ped button is: the order and the Impact text of the Detector Health table.

The fault's hours are compared, phase by phase, with the same clock hours on other days of the same day type: weekdays with
weekdays, weekend days with the last WEEKEND_DAYS weekend days. The greens and walks of a holiday or the day before one are
compared with weekend days and other holidays, never with ordinary weekdays (Christmas Day against a usual Friday reads as
service lost at every quiet phase), and such a day is no weekday's normal either. Each row gets a tier:

- A, service lost: during the fault its own phase got far fewer greens, or ped walks, than normal for those hours.
- B, harm to other phases: during the fault other phases waited longer or maxed out more, weighted by the traffic on them at
  those hours, so night effects count for less, and the fault is the likelier cause of the rise (see below).
- C, data only: no operational effect measured. The detector still needs fixing for its data.
- Not measured: phase unknown, no normal to compare, too few services, or the whole signal stopped running.

Max outs on the detector's own phase do not count: a phase that maxes out from its own detector is getting more time.

Is the rise the fault, or an ordinary day? Waits differ from day to day with no fault at all, so a rise over the usual day proves
little. For every fault day the traffic-weighted change of the other phases is worked out, and the same for each normal day in
the same clock hours. Bayes' rule then weighs the explanations of the fault days (effect_probability): one more ordinary day,
drawn from the spread of the normal days; an unusual day for another reason, as often as the normal days had one; something
else that changed for all the fault days, when none of the report's own days is a normal day that would have shown it; or an
effect of the fault. It starts from how likely a fault of that kind is to hurt other phases at all (HARM_PRIOR, times the
health check's confidence in the fault, raised when the fault visibly made its own phase run more). A row is tier B only when
the chance that the fault caused a rise of HARM_WAIT_SECONDS or more (or HARM_MAX_OUT_POINTS for max outs) reaches
HARM_PROBABILITY. A few seconds count when the normal days agree closely; a large rise does not when they are few or scattered.

The assumptions are cautious, so the chances run low. They were checked on 5 to 9 November 2026 with placebo faults: the real
fault times moved to signals with no fault then. Of 1,591 placebo events 0.6% were called harm at HARM_PROBABILITY, against
1.3% for the fixed rise of 5 s this replaced; of 764 real events, 6.4% against 9.4%.

Faults that overlap. A change in the hours two faults share cannot be split between them. Faults of one signal with much the
same times (GROUP_OVERLAP) are one event: judged once, together, and carrying the same Group, so the tables tell them as one
row. An event is judged on the hours no other event of its signal was going on, when it has enough of them (SOLO_MIN_BINS,
SOLO_SHARE), and otherwise on all its hours.

This changes the order and the Impact text. It never changes which detectors alert.

Measured: greens, walks, presses, max outs and phase wait (the time from a phase's call to its green) during the fault hours.
Inferred: that the detector caused the change. Phase wait is a measure of the phases, not of how long each vehicle was held, so
the text says phase wait; the 'vehicle-hours' (ExtraVehHoursPerDay: the rise times rough detector counts) are a weight for the
threshold and the order, never told as a delay.
"""

from typing import Optional

import duckdb
import json
import math
import re

import numpy as np
import pandas as pd

from .duckdb_utils import TableLike, to_pandas
from .measure_inputs import holidays

MIN_CONFIDENCE = 0.5    # the health check's own suspect limit
MIN_BIN_MINUTES = 5.0   # a 15-minute bin counts as at fault with this many minutes of it at fault
MIN_NORMAL_DAYS = 3
# A normal day whose greens (per bin, those clock hours) are over OUTLIER_FACTOR x the other days' median, or under it divided by
# that, beyond a slack of a green an hour, is left out: 04103 Ph5 (2026-11-23) had a normal of 68 greens over 9 night hours from
# weekends its own detector made false calls on (97 and 38 greens against a usual 2 to 15).
OUTLIER_FACTOR, OUTLIER_SLACK_PER_BIN = 3.0, 0.25
# A fault in weekend hours is compared with the last WEEKEND_DAYS weekend days with data. The report's own 21 days hold only
# four or five, fewer after an outage or an earlier fault: weekend_history reaches WEEKEND_HISTORY_DAYS back for them.
WEEKEND_DAYS = 4
WEEKEND_HISTORY_DAYS = 42
# Service lost is judged without the normal days on which a detector of the phase was stuck on or counted too high for this
# many minutes: the greens of those days were its false calls, not traffic.
FALSE_CALL_MINUTES = 60.0
# A day the row's own detector was already at fault for this many minutes (atspm_detector_minutes, BadMinutes) is no normal day.
SAME_FAULT_MINUTES = 360.0
MIN_NORMAL_COVER = 0.8  # a normal day holds at least this share of the fault's clock bins
COFAULT_SHARE = 0.25    # another phase with its own fault in this share of the row's bins is left out: its change may be its own
# Tier A, vehicle: only a phase that almost disappears can be told from chance.
LOST_MIN_NORMAL_SERVICES = 8
LOST_RATIO = 0.3
LOST_RATIO_GAP = 0.5
LOST_MAX_OWN_MAX_OUT_UP = 20.0  # a phase that runs longer, and so less often, has not lost service
# Tier A, ped.
LOST_PED_MIN_NORMAL_WALKS = 3.0
LOST_PED_RATIO = 0.4
# Tier B: a rise this large, this likely to be the fault's, on this much traffic.
HARM_WAIT_SECONDS = 3.0
HARM_VEHICLE_HOURS_PER_DAY = 2.0
HARM_MAX_OUT_POINTS = 15.0
HARM_MAX_OUT_VEHICLES_PER_DAY = 100.0
HARM_PROBABILITY = 0.5
# How likely a fault of each kind is to hurt other phases at all, before looking at the phases. A stuck input holds or calls a
# phase; a detector that counts wrong does so less often (it can: one that sticks, or radar losing vehicles in rain).
HARM_PRIOR = {'Stuck on': 0.3, 'Silent': 0.15, 'Counts low': 0.15, 'Counts high': 0.15, 'No daily pattern': 0.05,
              'Ped stuck on': 0.3, 'Ped walks, no presses': 0.3, 'Ped erratic': 0.15, 'Ped silent': 0.05, 'Ped never calls': 0.05}
# The size of an effect when there is one: unknown, small more likely than large, half of them under this.
TYPICAL_WAIT_EFFECT = 10.0
TYPICAL_MAX_OUT_EFFECT = 20.0
# The day-to-day spread assumed before seeing a signal's normal days, worth NOISE_WEIGHT days: what signals usually show.
# The weighted wait spreads by about WAIT_NOISE_SHARE of its usual value and never under WAIT_NOISE seconds; the weighted
# share of max outs by MAX_OUT_NOISE points. Two normal days that happen to agree do not make a small rise certain.
WAIT_NOISE = 1.0
WAIT_NOISE_SHARE = 0.12
MAX_OUT_NOISE = 6.0
NOISE_WEIGHT = 2.0
# Fault days are compared when they have this many normal days. With one, the assumed spread carries the comparison.
EFFECT_MIN_DAYS = 1
# A normal day this many spreads from the others is unusual and set aside. Before seeing the days, UNUSUAL_SHARE of days are
# taken to be unusual, a belief worth UNUSUAL_PRIOR_DAYS days. An unusual day lands within UNUSUAL_WIDTH typical effects or so.
UNUSUAL_DAY = 4.0
UNUSUAL_SHARE = 0.03
UNUSUAL_PRIOR_DAYS = 3.0
UNUSUAL_WIDTH = 3.0
# The chance that something else changed how the signal ran over all the fault days, when no normal day of the report's own
# days is there to show it, and how large such a change is against a fault's typical effect.
OTHER_CHANGE = 0.1
OTHER_WIDTH = 0.3
# A fault that visibly made its own phase run more (this many times its normal greens or walks, or this many points more max
# outs) is that much more likely to have cost the other phases time.
ACTED_RATIO = 1.5
ACTED_MAX_OUT_UP = 20.0
ACTED_PRIOR = 2.0
MAX_PRIOR = 0.6
# Faults of one signal are one group when they overlap by this share of their time together.
GROUP_OVERLAP = 0.5
# A group is judged on the bins it has to itself when it has this many, and this share of its own.
SOLO_MIN_BINS = 4
SOLO_SHARE = 0.25
UNMEASURED_NORMAL_SERVICES = 4.0
# A phase is named in the Impact text from these changes, largest first, up to NAMED_PHASES.
NAMED_WAIT_SECONDS = 2.0
NAMED_MAX_OUT_POINTS = 5.0
NAMED_PHASES = 3
# Ped buttons silent all window.
SILENT_EXPECTED_PRESSES = 30.0
SILENT_MIN_DAY_BINS = 80

SAME_FAULT = 'the detector already had this fault on the days used for comparison'
SERVICE_LOST, OTHER_PHASES, DATA_ONLY, NOT_MEASURED = 'Service lost', 'Harm to other phases', 'Data only', 'Not measured'
# How the report says it: a phase that stopped being served is the most urgent problem it tells (user, 2026-11-23).
# Only of a phase that got no green at all; one that got a few is SERVED_LESS_WORDS (user, 2026-12-15).
SERVICE_LOST_WORDS = 'Phase stopped serving'
SERVED_LESS_WORDS = 'Phase served less'
PED_SERVICE_LOST_WORDS = 'Walks stopped serving'
PED_SERVED_LESS_WORDS = 'Fewer walks served'
URGENT_COLOUR = '#c4302b'
TIER_ORDER = {SERVICE_LOST: 1, OTHER_PHASES: 2, DATA_ONLY: 3, NOT_MEASURED: 3}

VEHICLE, PED = 'Vehicle', 'Ped'
# What kind of fault each finding is. Lane closures, timing plans, borderline rows and notes are not faults here.
FAULT_KINDS = {'stuck on': 'Stuck on', 'stuck on (together)': 'Stuck on', 'count zone held ON': 'Stuck on',
               'silent': 'Silent', 'silent at night': 'Silent',
               'counts dropped': 'Counts low', 'misses vehicles at night': 'Counts low',
               'too-fast actuations': 'Counts high', 'too many for the traffic': 'Counts high',
               'counts too high': 'Counts high', 'spiky counts': 'Counts high', 'busy at night': 'Counts high',
               'no daily pattern': 'No daily pattern'}
PED_KINDS = {'stuck on': 'Ped stuck on', 'long hold': 'Ped stuck on', 'sudden stop': 'Ped silent',
             'never calls a walk': 'Ped never calls', 'machine-regular': 'Ped erratic', 'sustained pressing': 'Ped erratic',
             'walks without presses': 'Ped walks, no presses'}
# The vehicle faults that call a phase with no vehicle there.
FALSE_CALL_KINDS = ('Stuck on', 'Counts high')
FALSE_CALL_LABELS = tuple(label for label, kind in FAULT_KINDS.items() if kind in FALSE_CALL_KINDS)
# Tier C and Not measured: the kinds most likely to hurt come first (share of each that did, in the study).
KIND_ORDER = {'Stuck on': 1, 'Silent': 2, 'Counts low': 3, 'Counts high': 4, 'No daily pattern': 5,
              'Ped stuck on': 1, 'Ped silent': 2, 'Ped never calls': 2, 'Ped erratic': 4, 'Ped walks, no presses': 4}
KIND_WORDS = {'Stuck on': 'stuck on', 'Silent': 'silent', 'Counts low': 'counts fall', 'Counts high': 'counts too high',
              'No daily pattern': 'traffic does not follow a time of day pattern', 'Ped stuck on': 'stuck on', 'Ped silent': 'silent',
              'Ped never calls': 'never calls a walk', 'Ped erratic': 'pressing like a machine',
              'Ped walks, no presses': 'walks without presses'}

RANK_COLUMNS = ['DeviceId', 'DetectorType', 'Detector', 'Phase', 'Kind', 'KindOrder', 'FaultHours', 'Tier', 'SignalWide', 'Lost',
                'ExtraVehHoursPerDay', 'MaxOutVehPerDay', 'OtherWaitUp', 'OtherMaxOutUp', 'OwnRatio', 'OtherRatio', 'HurtPhases',
                'ImpactText', 'ImpactLines', 'Coordinated', 'HarmProbability', 'Group']


def _sql_list(values) -> str:
    return ', '.join("'" + str(value).replace("'", "''") + "'" for value in values)


def _case(column: str, mapping: dict) -> str:
    return f"CASE {column} " + ' '.join(f"WHEN '{key}' THEN '{value}'" for key, value in mapping.items()) + ' END'


# The repeated hour of the clock change (first Sunday of November, 01:00 to 02:00) is not stored.
def _clock_change(column: str) -> str:
    return (f"(month({column}) = 11 AND day({column}) <= 7 AND isodow({column}) = 7 AND hour({column}) = 1)")


def usual_detector_counts(counts: TableLike, before=None) -> pd.DataFrame:
    """What the detectors usually count (DeviceId, Detector, weekend, clock, Total, Samples), for the traffic weights, from a table with
    TimeStamp, DeviceId, Detector, Total. Read over as many days as there are, so that one fault does not distort it. With `before`
    (the start of the health window), Lo and Hi too: the 2nd and 98th percentile of the quarter hour on the days before it (the
    fault charts' normal range)."""
    if counts is None:
        return None
    con = duckdb.connect()
    try:
        con.register('counts', to_pandas(counts))
        extra, params = '', []
        if before is not None:
            extra = ', quantile_cont(Total, 0.02) FILTER (TimeStamp < ?) AS Lo, quantile_cont(Total, 0.98) FILTER (TimeStamp < ?) AS Hi'
            params = [pd.Timestamp(before).to_pydatetime()] * 2
        return con.execute(f"""SELECT DeviceId::VARCHAR AS DeviceId, Detector::INT AS Detector, isodow(TimeStamp) >= 6 AS weekend,
                                      cast(TimeStamp AS TIME) AS clock, avg(Total) AS Total, count(*) AS Samples{extra}
                               FROM counts GROUP BY ALL""", params).df()
    finally:
        con.close()


def _groups(rows: list, overlaps: list) -> dict:
    """{row: the lowest row of its group} for rows joined by the overlaps (pairs of rows)."""
    lead = {row: row for row in rows}

    def find(row):
        while lead[row] != row:
            lead[row] = lead[lead[row]]
            row = lead[row]
        return row

    for first, second in overlaps:
        a, b = find(first), find(second)
        lead[max(a, b)] = min(a, b)
    return {row: find(row) for row in rows}


def _judged_bins(con) -> None:
    """jb: the bins each row (fr, fb) is judged on. judged: rid, alone, grp. ex: the bins that stay out of its normal.

    Rows of one signal whose fault times are much the same (GROUP_OVERLAP of their time together) are one group: one event, told
    once. A group is judged on the bins no other group of its signal is at fault in, when it has enough of them (alone), and
    otherwise on all its bins. Every row of a group is judged on the same bins."""
    rows = [row[0] for row in con.execute("SELECT rid FROM fr ORDER BY rid").fetchall()]
    overlaps = con.execute(f"""
        WITH n AS (SELECT rid, count(*) AS n FROM fb GROUP BY 1)
        SELECT a.rid AS first, b.rid AS second
        FROM fb a JOIN fr ra ON ra.rid = a.rid JOIN fr rb ON rb.did = ra.did AND rb.rid > ra.rid JOIN fb b ON b.rid = rb.rid AND b.ts = a.ts
        JOIN n na ON na.rid = a.rid JOIN n nb ON nb.rid = b.rid
        GROUP BY a.rid, b.rid, na.n, nb.n HAVING count(*) >= {GROUP_OVERLAP} * (na.n + nb.n - count(*))""").fetchall()
    groups = _groups(rows, overlaps)
    con.register('groups_in', pd.DataFrame({'rid': rows, 'grp': [groups[row] for row in rows]}, dtype='int64'))
    con.execute("CREATE TEMP TABLE gb AS SELECT DISTINCT g.grp, r.did, b.ts FROM groups_in g JOIN fr r USING (rid) JOIN fb b USING (rid)")
    con.execute("""CREATE TEMP TABLE own AS
        SELECT g.grp, g.ts FROM gb g JOIN (SELECT did, ts, count(*) AS n FROM gb GROUP BY ALL) y USING (did, ts) WHERE y.n = 1""")
    con.execute(f"""CREATE TEMP TABLE judged AS
        SELECT g.rid::INT AS rid, g.grp::INT AS grp, coalesce(o.n, 0) >= {SOLO_MIN_BINS} AND coalesce(o.n, 0) >= {SOLO_SHARE} * a.n AS alone
        FROM groups_in g JOIN (SELECT grp, count(*) AS n FROM gb GROUP BY 1) a USING (grp)
        LEFT JOIN (SELECT grp, count(*) AS n FROM own GROUP BY 1) o USING (grp)""")
    con.execute("""CREATE TEMP TABLE jb AS
        SELECT j.rid, o.ts FROM judged j JOIN own o USING (grp) WHERE j.alone
        UNION ALL
        SELECT j.rid, g.ts FROM judged j JOIN gb g USING (grp) WHERE NOT j.alone""")
    # Every bin a detector of the row's group has any finding, whichever kind, stays out of its normal.
    con.execute("""CREATE TEMP TABLE ex AS
        SELECT DISTINCT j.rid, b.ts
        FROM judged j JOIN judged m ON m.grp = j.grp JOIN fr rm ON rm.rid = m.rid
        JOIN fr r2 ON r2.did = rm.did AND r2.DetectorType = rm.DetectorType AND r2.Detector = rm.Detector
        JOIN fb b ON b.rid = r2.rid""")


def _prepare(con, findings, detectors, ped_inputs, terminations, phase_wait, has_data, pedestrian, usual_counts, coordination,
             window_start, window_end, baseline_days, wait_days, holiday_days=(), weekend_days=0, false_calls=None, fault_days=None):
    """The tables of the comparison on con: fr rows, fb their bins, jb the bins they are judged on, pb the phases' bins, tr
    traffic, coord coordinated hours, dt the days' types, fc the phases' days of false calls (false_calls: DeviceId, Phase,
    Date), ff the days (dy) a row's own detector was already at fault (fault_days: DeviceId, DetectorType, Detector, Date).
    holiday_days: the dates compared as weekends. The tables hold weekend days back to weekend_days before the window."""
    start, end = f"TIMESTAMP '{pd.Timestamp(window_start)}'", f"TIMESTAMP '{pd.Timestamp(window_end)}'"
    con.register('findings_in', findings)
    con.register('detectors_in', detectors)
    con.register('ped_inputs_in', ped_inputs)
    con.execute(f"""CREATE TEMP TABLE fx AS
        SELECT DetectorType, DeviceId, Detector::INT AS Detector,
               CASE WHEN DetectorType = '{PED}' THEN {_case('Label', PED_KINDS)} ELSE {_case('Label', FAULT_KINDS)} END AS Kind,
               greatest("Start", {start}) AS s, least("End", {end}) AS e, Confidence
        FROM findings_in
        WHERE Confidence >= {MIN_CONFIDENCE} AND "Start" < {end} AND "End" > {start}
          AND ((DetectorType = '{PED}' AND Label IN ({_sql_list(PED_KINDS)})) OR (DetectorType <> '{PED}' AND Label IN ({_sql_list(FAULT_KINDS)})))""")
    con.execute("""CREATE TEMP TABLE dmap AS SELECT DeviceId, row_number() OVER ()::INT AS did FROM (SELECT DISTINCT DeviceId FROM fx)""")
    con.execute("""CREATE TEMP TABLE fr AS
        SELECT row_number() OVER (ORDER BY f.DeviceId, f.DetectorType, f.Detector, f.Kind)::INT AS rid, f.*, m.did,
               CASE WHEN f.DetectorType = 'Ped' THEN i.Phase ELSE d.Phase END::INT AS Phase, d.Function
        FROM (SELECT DeviceId, DetectorType, Detector, Kind, least(max(Confidence), 1.0) AS Confidence FROM fx GROUP BY ALL) f
        JOIN dmap m USING (DeviceId)
        LEFT JOIN (SELECT DeviceId, Detector::INT AS Detector, any_value(Phase) AS Phase, any_value(Function) AS Function FROM detectors_in GROUP BY ALL) d
               ON d.DeviceId = f.DeviceId AND d.Detector = f.Detector
        LEFT JOIN (SELECT DeviceId, Input::INT AS Input, any_value(Phase) AS Phase FROM ped_inputs_in GROUP BY ALL) i
               ON i.DeviceId = f.DeviceId AND i.Input = f.Detector""")
    con.execute(f"""CREATE TEMP TABLE fb AS
        SELECT rid, ts FROM (
          SELECT r.rid, x.ts, sum(epoch(least(x.e, x.ts + INTERVAL 15 MINUTE) - greatest(x.s, x.ts))) / 60.0 AS mins
          FROM (SELECT *, unnest(generate_series(time_bucket(INTERVAL 15 MINUTE, s), e - INTERVAL 1 MICROSECOND, INTERVAL 15 MINUTE)) AS ts FROM fx WHERE e > s) x
          JOIN fr r USING (DeviceId, DetectorType, Detector, Kind) GROUP BY ALL)
        WHERE mins >= {MIN_BIN_MINUTES} AND NOT {_clock_change('ts')}""")
    _judged_bins(con)

    # wk weekend, hol a holiday on a weekday, eve the weekday before a holiday; rest: the days a weekend, a holiday and its eve
    # are compared with.
    con.register('holidays_in', pd.DataFrame({'dy': pd.to_datetime(pd.Series(list(holiday_days), dtype=object))}))
    con.execute(f"""CREATE TEMP TABLE dt AS
        SELECT dy, wk, hol AND NOT wk AS hol, eve AND NOT hol AND NOT wk AS eve, wk OR hol AS rest FROM (
          SELECT cast(d AS DATE) AS dy, isodow(d) >= 6 AS wk, cast(d AS DATE) IN (SELECT cast(dy AS DATE) FROM holidays_in) AS hol,
                 cast(d + INTERVAL 1 DAY AS DATE) IN (SELECT cast(dy AS DATE) FROM holidays_in) AS eve
          FROM generate_series({start} - INTERVAL {max(baseline_days, weekend_days)} DAY, {end}, INTERVAL 1 DAY) t(d))""")
    false_calls = false_calls if false_calls is not None and not false_calls.empty else pd.DataFrame({
        'DeviceId': pd.Series(dtype=str), 'Phase': pd.Series(dtype=float), 'Date': pd.Series(dtype='datetime64[us]')})
    con.register('false_calls_in', false_calls)
    con.execute("""CREATE TEMP TABLE fc AS SELECT DISTINCT m.did, f.Phase::SMALLINT AS Phase, cast(f.Date AS DATE) AS dy
                   FROM false_calls_in f JOIN dmap m USING (DeviceId) WHERE f.Phase IS NOT NULL""")

    fault_days = fault_days if fault_days is not None and not fault_days.empty else pd.DataFrame({
        'DeviceId': pd.Series(dtype=str), 'DetectorType': pd.Series(dtype=str), 'Detector': pd.Series(dtype='int64'),
        'Date': pd.Series(dtype='datetime64[us]')})
    con.register('fault_days_in', fault_days)
    con.execute(f"""CREATE TEMP TABLE ff AS SELECT DISTINCT r.rid, cast(f.Date AS DATE) AS dy
                    FROM fault_days_in f JOIN fr r USING (DeviceId, DetectorType, Detector) WHERE f.Date < {start}""")

    history = f"TimeStamp >= {start} - INTERVAL {max(baseline_days, weekend_days)} DAY AND TimeStamp < {end}"
    con.register('terminations_in', terminations)
    con.register('wait_in', phase_wait)
    con.register('has_data_in', has_data)
    con.register('ped_in', pedestrian)
    con.register('coordination_in', coordination)
    con.execute(f"""CREATE TEMP TABLE pb AS
      WITH h AS (SELECT DISTINCT TimeStamp AS ts, m.did FROM has_data_in JOIN dmap m USING (DeviceId) WHERE {history}),
      t AS (SELECT TimeStamp AS ts, m.did, Phase, coalesce(sum(Total) FILTER (PerformanceMeasure IN ('MaxOut', 'ForceOff')), 0) AS maxouts,
                   coalesce(sum(Total) FILTER (PerformanceMeasure = 'GapOut'), 0) AS gapouts
            FROM terminations_in JOIN dmap m USING (DeviceId) WHERE {history} GROUP BY ALL),
      w AS (SELECT TimeStamp AS ts, m.did, Phase, avg(AvgPhaseWait) AS wait FROM wait_in JOIN dmap m USING (DeviceId) WHERE {history} GROUP BY ALL),
      p AS (SELECT TimeStamp AS ts, m.did, Phase, sum(PedServices) AS walks, sum(PedActuation) AS presses FROM ped_in JOIN dmap m USING (DeviceId) WHERE {history} GROUP BY ALL),
      c AS (SELECT TimeStamp AS ts, m.did, max(CycleLength) AS cl FROM coordination_in JOIN dmap m USING (DeviceId) WHERE {history} GROUP BY ALL),
      ph AS (SELECT DISTINCT did, Phase FROM (SELECT did, Phase FROM t UNION SELECT did, Phase FROM w UNION SELECT did, Phase FROM p WHERE walks > 0 OR presses > 0)
             WHERE Phase BETWEEN 1 AND 16)
      SELECT h.did, ph.Phase::SMALLINT AS Phase, h.ts, cast(h.ts AS DATE) AS dy, cast(h.ts AS TIME) AS clock, dt.wk, dt.rest, dt.eve,
             coalesce(t.maxouts, 0)::INT AS maxouts, coalesce(t.gapouts, 0)::INT AS gapouts, w.wait::FLOAT AS wait,
             coalesce(p.walks, 0)::INT AS walks, coalesce(p.presses, 0)::INT AS presses, c.cl::SMALLINT AS cl
      FROM h JOIN ph USING (did) JOIN dt ON dt.dy = cast(h.ts AS DATE)
      LEFT JOIN t USING (ts, did, Phase) LEFT JOIN w USING (ts, did, Phase) LEFT JOIN p USING (ts, did, Phase) LEFT JOIN c USING (ts, did)
      WHERE NOT {_clock_change('h.ts')} AND (h.ts >= {start} - INTERVAL {baseline_days} DAY OR dt.rest)""")
    # Rough vehicles per bin on each phase on a usual day: its largest detector function, leaving out bike detectors.
    con.register('usual_in', usual_counts)
    con.execute("""CREATE TEMP TABLE tr AS
      WITH a AS (SELECT m.did, d.Phase::SMALLINT AS Phase, d.Function, u.weekend AS wk, u.clock, sum(u.Total) AS v
                 FROM usual_in u JOIN dmap m ON m.DeviceId = u.DeviceId
                 JOIN detectors_in d ON d.DeviceId = u.DeviceId AND d.Detector::INT = u.Detector
                 WHERE d.Phase IS NOT NULL AND coalesce(d.Function, '') <> 'Bike' GROUP BY ALL)
      SELECT did, Phase, wk, clock, max(v)::FLOAT AS veh FROM a GROUP BY ALL""")
    # A phase behaves as coordinated at an hour when the signal runs a cycle, it is served every cycle and almost never gaps out.
    con.execute(f"""CREATE TEMP TABLE coord AS
      SELECT did, Phase, wk, hour(ts) AS hr, avg(CASE WHEN cl > 0 THEN 1 ELSE 0 END) AS cyc_share,
             median((maxouts + gapouts) * cl / 900.0) FILTER (cl > 0) AS served,
             sum(gapouts) FILTER (cl > 0) * 1.0 / nullif(sum(maxouts + gapouts) FILTER (cl > 0), 0) AS gap_share
      FROM pb WHERE ts >= {start} - INTERVAL {baseline_days} DAY GROUP BY ALL""")


def _compare(con, wait_start) -> None:
    """pr: one row per fr row and phase of its signal, the hours it is judged on against the same hours on other days.
    days: the same day by day (the fault day and each normal day), for the Bayes test.

    A fault day has two sets of normal days: for the service (greens, walks) and for the harm (waits, max outs). They are the same
    days, weekdays or the last WEEKEND_DAYS weekend days, except for a holiday or the day before one (days off): its service is
    compared with weekend days and holidays (use 1), its waits and max outs with ordinary weekdays (use 2), since a signal runs
    its weekday plans on most of them. On the holiday itself some phases have next to no traffic, so its greens count only
    when the phase got none at all through the fault."""
    con.execute("""CREATE TEMP TABLE ep AS
       SELECT r.rid, r.did, b.ts, dt.dy AS fday, cast(b.ts AS TIME) AS clock, dt.wk, dt.hol, NOT dt.wk AND (dt.rest OR dt.eve) AS day_off
       FROM fr r JOIN jb b USING (rid) JOIN dt ON dt.dy = cast(b.ts AS DATE)""")
    con.execute("""CREATE TEMP TABLE per_day AS
       WITH same AS (SELECT e.rid, e.fday, CASE WHEN e.day_off THEN 2 ELSE 0 END AS use, p.*
                     FROM ep e JOIN pb p ON p.did = e.did AND p.clock = e.clock AND p.wk = e.wk
                     WHERE p.dy <> e.fday AND (p.wk OR NOT (p.rest OR p.eve))
                     UNION ALL
                     SELECT e.rid, e.fday, 1, p.*
                     FROM (SELECT * FROM ep WHERE day_off) e JOIN pb p ON p.did = e.did AND p.clock = e.clock AND p.rest
                     WHERE p.dy <> e.fday),
       found AS (SELECT s.* FROM same s ANTI JOIN ex x ON x.rid = s.rid AND x.ts = s.ts
                 UNION ALL SELECT e.rid, e.fday, NULL, p.* FROM ep e JOIN pb p ON p.did = e.did AND p.ts = e.ts)
       SELECT rid, fday, use, Phase, dy, any_value(rest) AS rest, count(*) AS nb, sum(maxouts) AS maxouts, sum(maxouts + gapouts) AS services,
              sum(walks) AS walks, sum(presses) AS presses, avg(wait) AS wait
       FROM found GROUP BY ALL""")
    con.execute(f"""CREATE TEMP TABLE norm AS
       WITH fd AS (SELECT rid, fday, Phase, nb FROM per_day WHERE dy = fday),
       o0 AS (SELECT o.* FROM per_day o JOIN fd f USING (rid, fday, Phase) ANTI JOIN ff ON ff.rid = o.rid AND ff.dy = o.dy
              WHERE o.dy <> o.fday AND o.nb >= {MIN_NORMAL_COVER} * f.nb
              -- weekend days: twice the days wanted, so that weeks long past do not decide which of the latest are odd
              QUALIFY NOT o.rest OR row_number() OVER (PARTITION BY rid, fday, use, Phase ORDER BY o.dy DESC) <= {2 * WEEKEND_DAYS}),
       -- a day far off the others in the phase's own greens (the detector's own earlier faults, false calls) is no normal
       m AS (SELECT rid, fday, use, Phase, median(services * 1.0 / nb) AS m1 FROM o0 GROUP BY ALL),
       o AS (SELECT o0.* FROM o0 JOIN m USING (rid, fday, use, Phase)
             WHERE services * 1.0 / nb <= {OUTLIER_FACTOR} * m.m1 + {OUTLIER_SLACK_PER_BIN}
               AND services * 1.0 / nb >= m.m1 / {OUTLIER_FACTOR} - {OUTLIER_SLACK_PER_BIN}
             QUALIFY NOT rest OR row_number() OVER (PARTITION BY rid, fday, use, Phase ORDER BY dy DESC) <= {WEEKEND_DAYS}),
       -- the greens of a day whose detectors made false calls to the phase are not its usual greens, where enough other days are left
       oc AS (SELECT o.*, fc.dy IS NOT NULL AS false_calls, count(*) FILTER (fc.dy IS NULL) OVER (PARTITION BY rid, fday, use, o.Phase) AS clean
              FROM o JOIN fr r USING (rid) LEFT JOIN fc ON fc.did = r.did AND fc.Phase = o.Phase AND fc.dy = o.dy)
       SELECT rid, fday, use, Phase, count(*) AS ndays, any_value(clean) < {MIN_NORMAL_DAYS} AS few_clean,
              median(services * 1.0 / nb) AS s_all,
              median(services * 1.0 / nb) FILTER (NOT false_calls OR clean < {MIN_NORMAL_DAYS}) AS s_n,
              quantile_cont(services * 1.0 / nb, 0.1) FILTER (NOT false_calls OR clean < {MIN_NORMAL_DAYS}) AS s_q10,
              median(100.0 * maxouts / nullif(services, 0)) AS pct_n,
              median(walks * 1.0 / nb) AS wk_n, min(walks * 1.0 / nb) AS wk_min, median(presses * 1.0 / nb) AS pr_n,
              median(wait) FILTER (dy >= DATE '{wait_start}' OR rest) AS wait_n
       FROM oc GROUP BY ALL HAVING count(*) >= {MIN_NORMAL_DAYS}""")
    con.execute("""CREATE TEMP TABLE veh AS
       SELECT e.rid, e.fday, t.Phase, sum(t.veh) AS veh FROM ep e JOIN tr t ON t.did = e.did AND t.clock = e.clock AND t.wk = e.wk GROUP BY ALL""")
    # n the harm's normal, s the service's.
    con.execute(f"""CREATE TEMP TABLE cmp AS
       WITH f AS (SELECT p.*, dt.hol AND sum(CASE WHEN r.DetectorType = '{PED}' THEN p.walks ELSE p.services END)
                                             OVER (PARTITION BY p.rid, p.Phase) > 0 AS quiet
                  FROM per_day p JOIN fr r USING (rid) JOIN dt ON dt.dy = p.fday WHERE p.dy = p.fday)
       SELECT f.rid, f.fday, f.Phase, f.nb, f.services, f.maxouts, f.wait, f.walks, f.presses, coalesce(v.veh, 0) AS veh, n.ndays,
              n.s_all * f.nb AS sn_m, n.pct_n, n.wait_n, s.ndays AS sdays, s.s_n * f.nb AS sn, s.s_q10 * f.nb AS sq10,
              s.wk_n * f.nb AS wkn, s.wk_min * f.nb AS wkmin, s.few_clean
       FROM f LEFT JOIN norm n ON n.rid = f.rid AND n.fday = f.fday AND n.Phase = f.Phase AND n.use IN (0, 2)
       LEFT JOIN norm s ON s.rid = f.rid AND s.fday = f.fday AND s.Phase = f.Phase AND s.use IN (0, 1) AND NOT f.quiet
       LEFT JOIN veh v ON v.rid = f.rid AND v.fday = f.fday AND v.Phase = f.Phase""")
    con.execute(f"""CREATE TEMP TABLE days AS
       SELECT d.rid, d.fday, d.Phase, d.dy, d.dy = d.fday AS fault, d.wait, d.dy >= DATE '{wait_start}' OR d.rest AS waits,
              100.0 * d.maxouts / nullif(d.services, 0) AS pct, coalesce(v.veh, 0) AS veh
       FROM per_day d JOIN (SELECT rid, fday, Phase, nb FROM per_day WHERE dy = fday) f USING (rid, fday, Phase)
       LEFT JOIN veh v USING (rid, fday, Phase) ANTI JOIN ff ON ff.rid = d.rid AND ff.dy = d.dy
       WHERE d.dy = d.fday OR (d.use <> 1 AND d.nb >= {MIN_NORMAL_COVER} * f.nb)
       QUALIFY NOT d.rest OR d.dy = d.fday OR row_number() OVER (PARTITION BY d.rid, d.fday, d.Phase, d.dy = d.fday ORDER BY d.dy DESC) <= {WEEKEND_DAYS}""")
    # hours and services: of the days with a normal for the service, as their usual greens (sn); hours_m, services_m and sn_m: of
    # those with a normal for the harm. Hours of all the days when none has one.
    con.execute("""CREATE TEMP TABLE pr AS
       SELECT rid, Phase, coalesce(sum(nb) FILTER (sdays IS NOT NULL), sum(nb)) / 4.0 AS hours, count(sdays) AS sdays,
              coalesce(sum(nb) FILTER (ndays IS NOT NULL), sum(nb)) / 4.0 AS hours_m, count(ndays) AS mdays,
              coalesce(bool_or(few_clean), FALSE) AS false_calls,
              sum(services) FILTER (sdays IS NOT NULL) AS services, sum(sn) AS sn, sum(sq10) AS sq10,
              sum(services) FILTER (ndays IS NOT NULL) AS services_m, sum(sn_m) AS sn_m,
              sum(maxouts) FILTER (ndays IS NOT NULL) AS maxouts, sum(services * pct_n / 100.0) FILTER (ndays IS NOT NULL) AS maxouts_n,
              sum(veh) FILTER (ndays IS NOT NULL) AS veh_m,
              sum(nb * wait) FILTER (wait_n IS NOT NULL) / nullif(sum(nb) FILTER (wait_n IS NOT NULL AND wait IS NOT NULL), 0) AS wait,
              sum(nb * wait_n) FILTER (wait IS NOT NULL) / nullif(sum(nb) FILTER (wait_n IS NOT NULL AND wait IS NOT NULL), 0) AS wait_n,
              sum(veh * (wait - wait_n)) FILTER (wait IS NOT NULL AND wait_n IS NOT NULL) AS extra_veh_s,
              sum(veh) FILTER (wait IS NOT NULL AND wait_n IS NOT NULL) AS veh_w,
              sum(walks) FILTER (sdays IS NOT NULL) AS walks, sum(wkn) AS wkn, sum(wkmin) AS wkmin
       FROM cmp GROUP BY ALL""")
    con.execute(f"""CREATE TEMP TABLE cofault AS
       WITH n AS (SELECT rid, count(*) AS nb FROM ep GROUP BY 1),
       other AS (SELECT DISTINCT r2.did, r2.Phase, r2.DetectorType, r2.Detector, b.ts FROM fr r2 JOIN fb b USING (rid) WHERE r2.Phase IS NOT NULL)
       SELECT e.rid, o.Phase, count(DISTINCT e.ts) * 1.0 / n.nb AS share
       FROM ep e JOIN fr r USING (rid) JOIN n USING (rid)
       JOIN other o ON o.did = e.did AND o.ts = e.ts AND NOT (o.DetectorType = r.DetectorType AND o.Detector = r.Detector)
       GROUP BY e.rid, o.Phase, n.nb""")
    con.execute(f"""CREATE TEMP TABLE pr_flag AS
       SELECT p.*, coalesce(c.share, 0) >= {COFAULT_SHARE} AS own_fault FROM pr p LEFT JOIN cofault c USING (rid, Phase)""")
    con.execute("""CREATE TEMP TABLE own_c AS
       SELECT e.rid, avg(CASE WHEN c.cyc_share >= 0.5 AND c.served >= 0.95 AND c.gap_share <= 0.25 THEN 1 ELSE 0 END) AS coord_share
       FROM ep e JOIN fr r USING (rid) LEFT JOIN coord c ON c.did = e.did AND c.Phase = r.Phase AND c.wk = e.wk AND c.hr = hour(e.ts) GROUP BY ALL""")


def _roll_up(group: pd.DataFrame, days: float) -> dict:
    """The row's numbers over a set of phases."""
    with_services = group[group['services_m'] > 0]
    weight_m = with_services['veh_m'].sum()
    weight_w = group['veh_w'].sum()
    change = (with_services['maxouts'] - with_services['maxouts_n']) / with_services['services_m']
    return {
        'OtherWaitUp': group['extra_veh_s'].sum() / weight_w if weight_w > 0 else float('nan'),
        'ExtraVehHoursPerDay': group['extra_veh_s'].sum() / 3600.0 / days,
        'OtherMaxOutUp': (with_services['veh_m'] * 100.0 * change).sum() / weight_m if weight_m > 0 else float('nan'),
        'MaxOutVehPerDay': (with_services['veh_m'] * change).sum() / days,
    }


def _weighted_change(table: pd.DataFrame, fault_day, weights: pd.Series):
    """(the fault day's traffic-weighted change from each phase's usual value, the same for each normal day as a Series by day,
    the usual value weighted the same way) from a table of one measure, a row per day and a column per phase. None when too
    little is known to compare."""
    if fault_day not in table.index:
        return None
    fault, normal = table.loc[fault_day], table.drop(index=fault_day)
    phases = [phase for phase in table.columns
              if pd.notna(fault[phase]) and weights.get(phase, 0.0) > 0 and normal[phase].notna().sum() >= EFFECT_MIN_DAYS]
    if not phases:
        return None
    weight = weights[phases].astype(float)
    usual = normal[phases].median()
    change = float(((fault[phases] - usual) * weight).sum() / weight.sum())
    apart = normal[phases] - usual
    known = apart.notna() * weight
    covered = known.sum(axis=1)
    daily = (apart.fillna(0.0) * weight).sum(axis=1)[covered >= MIN_NORMAL_COVER * weight.sum()] / covered[covered >= MIN_NORMAL_COVER * weight.sum()]
    return (change, daily, float((usual * weight).sum() / weight.sum())) if len(daily) >= EFFECT_MIN_DAYS else None


def _day_changes(days: pd.DataFrame, phases, window_start=None) -> tuple:
    """([(change, normal changes, spread assumed before seeing them)] of the wait, the same of the max outs, whether a normal
    day of the report's own days was among them), one per fault day, over these phases. Waits spread more from day to day where
    they are long."""
    waits, max_outs, control = [], [], False
    days = days[days['Phase'].isin(list(phases))]
    for fault_day, one in days.groupby('fday'):
        weights = one[one['fault']].set_index('Phase')['veh']
        for column, rows, found in (('wait', one[one['waits'] | one['fault']], waits), ('pct', one, max_outs)):
            found_change = _weighted_change(rows.pivot(index='dy', columns='Phase', values=column), fault_day, weights)
            if found_change is not None:
                change, normals, usual = found_change
                noise = max(WAIT_NOISE, WAIT_NOISE_SHARE * usual) if column == 'wait' else MAX_OUT_NOISE
                found.append((change, normals.tolist(), noise))
                control = control or (window_start is not None and bool((pd.to_datetime(normals.index) >= window_start).any()))
    return waits, max_outs, control


def _ordinary_days(normals, noise: float) -> tuple:
    """(middle, spread of the next ordinary day, degrees of freedom, share of days that are unusual, the unusual days) from
    the normal days.

    A normal day far from the others (another fault that day, a crash, a closure) is not left to widen what counts as ordinary:
    it is set aside, up to a third of the days, and counted, since the fault day could be such a day too. `noise` is the spread
    assumed before seeing the days, worth NOISE_WEIGHT of them."""
    values = np.asarray(normals, dtype=float)
    kept = values
    while len(kept) > 2 and len(values) - len(kept) < len(values) // 3:
        far = int(np.argmax(np.abs(kept - np.median(kept))))
        rest = np.delete(kept, far)
        spread = math.sqrt((NOISE_WEIGHT * noise ** 2 + ((rest - rest.mean()) ** 2).sum()) / (NOISE_WEIGHT + len(rest) - 1))
        if abs(kept[far] - np.median(rest)) <= UNUSUAL_DAY * spread:
            break
        kept = rest
    freedom = NOISE_WEIGHT + len(kept) - 1
    variance = (NOISE_WEIGHT * noise ** 2 + ((kept - kept.mean()) ** 2).sum()) / freedom
    unusual = (len(values) - len(kept) + UNUSUAL_PRIOR_DAYS * UNUSUAL_SHARE) / (len(values) + UNUSUAL_PRIOR_DAYS)
    aside = values[~np.isin(values, kept)] if len(kept) < len(values) else values[:0]
    return float(kept.mean()), math.sqrt(variance * (1.0 + 1.0 / len(kept))), freedom, unusual, aside


def effect_probability(changes: list, least: float, prior: float, typical: float, other: float = 0.0) -> float:
    """How likely it is that a fault raised a measure by `least` or more, by Bayes' rule.

    changes: one (change on the fault day, [the same change on each normal day], the day-to-day spread assumed before seeing
    them) per fault day. Three explanations of a fault day are weighed.
    - An ordinary day. What an ordinary day gives is predicted from the normal days: a Student t around their middle, wide when
      they are few or disagree (see _ordinary_days).
    - An unusual day for some other reason, as often as the normal days had one (rare unless they show otherwise). It lands
      near the unusual days they had, or almost anywhere.
    - The fault: an ordinary or unusual day moved up by the fault's effect. Its size is unknown, small more likely than large,
      around `typical`, the same on each fault day.
    `prior` is the chance of an effect before looking at the days. `other` is the chance that something else moved all the
    fault days together (a timing change, road works, the season): it explains them as well as the fault does, and is told from
    it only by its size, which is mostly small (OTHER_WIDTH of `typical`). It is for faults with no normal day among the
    report's own days, which would have shown such a change.
    Returns the chance, after the days, of an effect of `least` or more.
    """
    changes = [change for change in changes if len(change[1]) >= EFFECT_MIN_DAYS]
    if not changes or not 0.0 < prior < 1.0 - other:
        return 0.0
    top = max(20.0 * typical, 3.0 * max(value for value, _, _ in changes), 2.0 * least)
    effect = np.linspace(0.0, top, 4001)
    log_likelihood = np.zeros_like(effect)
    for value, normals, noise in changes:
        middle, spread, freedom, unusual, aside = _ordinary_days(normals, noise)
        constant = math.exp(math.lgamma((freedom + 1.0) / 2.0) - math.lgamma(freedom / 2.0)) / math.sqrt(freedom * math.pi) / spread

        def around(centre):
            return constant * (1.0 + ((value - centre - effect) / spread) ** 2 / freedom) ** (-(freedom + 1.0) / 2.0)

        ordinary = around(middle)
        wide = UNUSUAL_WIDTH * typical
        elsewhere = 1.0 / (math.pi * wide * (1.0 + ((value - middle - effect) / wide) ** 2))
        if len(aside):
            elsewhere = 0.5 * elsewhere + 0.5 * sum(around(day) for day in aside) / len(aside)
        log_likelihood += np.log((1.0 - unusual) * ordinary + unusual * elsewhere)
    likelihood = np.exp(log_likelihood - log_likelihood.max())
    def sizes(scale):
        density = 1.0 / (1.0 + (effect / scale) ** 2)
        return likelihood * density / density.sum()

    weighted = sizes(typical)
    with_effect = prior * weighted.sum()
    enough = prior * weighted[effect >= least].sum()
    something_else = other * sizes(OTHER_WIDTH * typical).sum() if other > 0 else 0.0
    return float(enough / ((1.0 - prior - other) * likelihood[0] + with_effect + something_else))


def _plain(number: float) -> str:
    return f"{number:.0f}"


def _phase_list(items: list) -> str:
    shown = ', '.join(items[:NAMED_PHASES])
    return f"{shown} and {len(items) - NAMED_PHASES} more" if len(items) > NAMED_PHASES else shown


def _phase_wait_words(row: pd.Series, over: str, named: list) -> str:
    """The rise in phase wait (the time from a phase's call to its green), averaged over the phases by their traffic: 'Phase
    wait on other phases up 20 s on average over 4 h: Ph4 20 to 40 s'. It is a measure of the phases, not of how long each
    vehicle was held; where vehicle delay was measured, _delay_words tells that instead."""
    whose = 'its phases' if row['SignalWide'] else 'other phases'
    return f"Phase wait on {whose} up {row['OtherWaitUp']:.0f} s on average {over}: {_phase_list(named)}"


# Delay per vehicle in the wording (approach_delay and arrival_on_green): a harmed phase's delay is told in place of its
# phase wait when it had DELAY_MIN_VEHICLES_PER_HOUR arrivals an hour or more through the fault, on DELAY_MIN_COVER of the
# fault's bins, against MIN_NORMAL_DAYS normal days. Never for a phase one of whose advance zones is the faulty detector
# (the delay is measured by it), nor in bins whose advance zones had a fault. It changes the words and the number shown,
# never the tier: harm is still judged on phase wait. When delay did not rise by DELAY_MIN_RISE_SECONDS on average the
# phase-wait wording stays, as the measure the harm was judged on.
DELAY_MIN_VEHICLES_PER_HOUR = 30.0
DELAY_MIN_COVER = 0.8
DELAY_MIN_RISE_SECONDS = 1.0


def _delay_split(waits: pd.DataFrame, delay: Optional[dict]) -> Optional[tuple]:
    """(average rise in delay per vehicle, the phases whose delay rose, the waits of the phases without a usable delay) of
    a wait harm's named phases (waits), or None when none has a usable delay or it did not rise: then it is told by phase
    wait. The phases with a usable delay that did not rise are in the average but named in neither."""
    usable = [p for p in waits.itertuples() if int(p.Phase) in (delay or {})]
    if not usable:
        return None
    vehicles = sum(delay[int(p.Phase)]['veh'] for p in usable)
    rise = sum(delay[int(p.Phase)]['veh'] * (delay[int(p.Phase)]['dpv'] - delay[int(p.Phase)]['dpv_n']) for p in usable) / vehicles
    if rise < DELAY_MIN_RISE_SECONDS:
        return None
    rose = [int(p.Phase) for p in usable if delay[int(p.Phase)]['dpv'] - delay[int(p.Phase)]['dpv_n'] >= DELAY_MIN_RISE_SECONDS]
    return rise, rose, waits[~waits['Phase'].astype(int).isin(delay)]


def _delay_named(phases: list, delay: dict) -> list:
    return [f"Ph{phase} {delay[phase]['dpv_n']:.0f} to {delay[phase]['dpv']:.0f} s" for phase in phases]


def _delay_words(row: pd.Series, over: str, waits: pd.DataFrame, delay: dict) -> Optional[str]:
    """'Delay per vehicle on other phases up 8 s on average over 4 h: Ph4 10 to 18 s', with the named phases that have no
    delay told by their phase wait after it; None when no named phase has a usable delay, or it did not rise."""
    split = _delay_split(waits, delay)
    if split is None:
        return None
    rise, rose, rest = split
    whose = 'its phases' if row['SignalWide'] else 'other phases'
    # As with the waits, the phases named are the ones whose delay rose; the average is over all of them.
    text = f"Delay per vehicle on {whose} up {rise:.0f} s on average {over}: {_phase_list(_delay_named(rose, delay))}"
    if not rest.empty:
        text += f"; phase wait {_phase_list([f'Ph{int(p.Phase)} {p.wait_n:.0f} to {p.wait:.0f} s' for p in rest.itertuples()])}"
    return text


def _impact_text(row: pd.Series, phases: pd.DataFrame, delay: Optional[dict] = None) -> tuple:
    """(what the fault did, naming its phases; the phases measured to be hurt). delay: {phase: dpv_n, dpv, veh} of the
    phases with a usable delay per vehicle (_delays), told in place of their phase wait."""
    hours = row['FaultHours']
    over = f"over {hours * 60:.0f} min" if hours < 1 else f"over {round(hours * 2) / 2:g} h"
    tier = row['Tier']
    if tier == SERVICE_LOST:
        phase = int(row['Phase']) if pd.notna(row['Phase']) else None
        if row['DetectorType'] == PED:
            if row['Kind'] == 'Ped never calls':
                return f"Ph{phase}: pressed, no walk ever followed" if phase else 'Pressed, no walk ever followed', []
            return f"Ph{phase}: {_plain(row['Walks'])} walks against {_plain(row['NormalWalks'])} normal {over}", []
        greens = 'green' if round(row['Services']) == 1 else 'greens'
        return f"Ph{phase} got {_plain(row['Services'])} {greens} against {_plain(row['NormalServices'])} normal {over}", []
    if tier == NOT_MEASURED:
        return f"Not measured: {row['NotMeasured']}", []
    hurt = []
    if tier == OTHER_PHASES:
        parts = []
        waits = phases[(phases['wait'] - phases['wait_n'] >= NAMED_WAIT_SECONDS) & phases['veh_w'].gt(0)].sort_values('extra_veh_s', ascending=False)
        if row['WaitHarm']:
            named = [f"Ph{int(p.Phase)} {p.wait_n:.0f} to {p.wait:.0f} s" for p in waits.itertuples()]
            told = _delay_words(row, over, waits, delay) if delay else None
            parts.append(told if told is not None else _phase_wait_words(row, over, named))
            hurt += waits['Phase'].astype(int).tolist()
        if row['MaxOutHarm']:
            served = phases[phases['services_m'] > 0].assign(
                pct_n=lambda t: 100.0 * t['maxouts_n'] / t['services_m'], pct=lambda t: 100.0 * t['maxouts'] / t['services_m'])
            moved = served[served['pct'] - served['pct_n'] >= NAMED_MAX_OUT_POINTS].sort_values('pct', ascending=False)
            named = [f"Ph{int(p.Phase)} {p.pct_n:.0f}% to {p.pct:.0f}%" for p in moved.itertuples()]
            if parts:
                parts.append(f"Max outs up on {_phase_list(named)}")
            else:
                subject = 'Its phases max out more' if row['SignalWide'] else 'Other phases max out more'
                parts.append(f"{subject} {over}: {_phase_list(named)}")
            hurt += moved['Phase'].astype(int).tolist()
        text = '. '.join(parts)
        return text, sorted(set(hurt))
    text = f"No effect on other phases {over}"
    if row['Coordinated']:
        text += ', phase behaves as coordinated in these hours'
    return text, []


def _impact_facts(row: pd.Series, phases: pd.DataFrame, delay: Optional[dict] = None) -> list:
    """What a fault that hurt service was measured to do, in full, every phase named, with no estimates: one {text, chart, phases} per
    measure, chart being the kind of chart that shows it. Empty for a fault with no measured effect. delay: as for _impact_text;
    the phases whose harm it tells as delay per vehicle get a 'delay' fact (and chart) in place of their phase wait."""
    hours = row['FaultHours']
    during = f"during the fault ({hours * 60:.0f} min)" if hours < 1 else f"during the fault ({round(hours * 2) / 2:g} h)"
    tier = row['Tier']
    if tier == SERVICE_LOST:
        phase = int(row['Phase']) if pd.notna(row['Phase']) else None
        # The phase first: what stopped, then by how much (user, 2026-11-30).
        where = f"Phase {phase}" if phase else 'The phase'
        known = [phase] if phase else []
        if row['DetectorType'] == PED:
            if row['Kind'] == 'Ped never calls':
                return [{'text': f"{where} walks stopped: pressed, no walk ever followed", 'chart': 'ped', 'phases': known}]
            return [{'text': f"{where} walks stopped: {_plain(row['Walks'])} {during}, usually {_plain(row['NormalWalks'])}",
                     'chart': 'ped', 'phases': known}]
        got = _plain(row['Services'])
        # Stopped only when it got no green at all; else how often it was served (user, 2026-12-15).
        told = (f"{where} stopped being served: 0 greens {during}" if got == '0' else
                f"{where} served {'once' if got == '1' else got + ' times'} {during}")
        return [{'text': f"{told}, usually {_plain(row['NormalServices'])}",
                 'chart': 'green', 'phases': known}]
    if tier != OTHER_PHASES:
        return []
    facts = []
    if row['WaitHarm']:
        waits = phases[(phases['wait'] - phases['wait_n'] >= NAMED_WAIT_SECONDS) & phases['veh_w'].gt(0)].sort_values('extra_veh_s', ascending=False)
        split = _delay_split(waits, delay)
        if split is not None:
            _, rose, waits = split
            if rose:
                facts.append({'text': f"Delay per vehicle, normal to {during}: {', '.join(_delay_named(rose, delay))}",
                              'chart': 'delay', 'phases': rose})
        if split is None or not waits.empty:
            named = ', '.join(f"Ph{int(p.Phase)} {p.wait_n:.0f} to {p.wait:.0f} s" for p in waits.itertuples())
            facts.append({'text': f"Phase wait, normal to {during}: {named}", 'chart': 'wait', 'phases': waits['Phase'].astype(int).tolist()})
    if row['MaxOutHarm']:
        served = phases[phases['services_m'] > 0].assign(
            pct_n=lambda t: 100.0 * t['maxouts_n'] / t['services_m'], pct=lambda t: 100.0 * t['maxouts'] / t['services_m'])
        moved = served[served['pct'] - served['pct_n'] >= NAMED_MAX_OUT_POINTS].sort_values('pct', ascending=False)
        named = ', '.join(f"Ph{int(p.Phase)} {p.pct_n:.0f}% to {p.pct:.0f}%" for p in moved.itertuples())
        facts.append({'text': f"Max outs, normal to {during}: {named}", 'chart': 'max out', 'phases': moved['Phase'].astype(int).tolist()})
    return facts


def _harm_priors(rows: pd.DataFrame) -> pd.Series:
    """The chance, before looking at the other phases, that each row's fault hurts them: its kind's share times the health
    check's confidence in it, raised when the fault visibly made its own phase run more (_acted). Rows judged as one group share
    the chance that any of their detectors does."""
    own = rows['Kind'].map(HARM_PRIOR).fillna(min(HARM_PRIOR.values())) * rows['Confidence'].fillna(MIN_CONFIDENCE).clip(0.0, 1.0)
    own = (own * rows['_acted'].map({True: ACTED_PRIOR, False: 1.0})).clip(upper=MAX_PRIOR)
    per_detector = own.groupby([rows['grp'], rows['DetectorType'], rows['Detector']]).max()
    together = (1.0 - (1.0 - per_detector).groupby(level=0).prod()).clip(upper=MAX_PRIOR)
    members = per_detector.groupby(level=0).size()
    return own.where(rows['grp'].map(members) <= 1, rows['grp'].map(together))


def _own_phase(row: dict, mine: pd.DataFrame, days: float) -> dict:
    """What a row's own phase and the phases it is judged on did during the fault."""
    empty = mine.head(0)
    own = mine[mine['Phase'] == row['Phase']] if pd.notna(row['Phase']) else empty
    others = mine[(mine['Phase'] != row['Phase']) & mine['sn_m'].gt(0)]
    counted = others[~others['own_fault']]
    all_phases = mine[mine['sn_m'].gt(0)]
    # No other phase free of faults of its own: judge the whole signal, its own phase included.
    signal_wide = counted.empty and len(all_phases) > 1
    judged = all_phases if signal_wide else counted
    first = own.iloc[0] if not own.empty else None
    get = lambda name: float(first[name]) if first is not None and pd.notna(first[name]) else float('nan')
    sn, services, walks, wkn = get('sn'), get('services'), get('walks'), get('wkn')
    maxouts, maxouts_n = get('maxouts'), get('maxouts_n')
    services_m, sn_m = get('services_m'), get('sn_m')
    own_ratio = services / sn if sn > 0 else float('nan')
    ratio_m = services_m / sn_m if sn_m > 0 else float('nan')
    other_sn = counted['sn'].sum()
    own_up = 100.0 * (maxouts - maxouts_n) / services_m if services_m > 0 else float('nan')
    vehicle = row['DetectorType'] != PED
    if vehicle:
        acted = sn_m >= UNMEASURED_NORMAL_SERVICES and (ratio_m >= ACTED_RATIO or own_up >= ACTED_MAX_OUT_UP)
    else:
        acted = walks >= ACTED_RATIO * max(wkn, 1.0)
    return dict(judged=judged, counted=counted, signal_wide=signal_wide, first=first, numbers=_roll_up(judged, days), sn=sn, sn_m=sn_m, services=services,
                sq10=get('sq10'), walks=walks, wkn=wkn, wkmin=get('wkmin'), own_ratio=own_ratio, own_up=own_up, vehicle=vehicle,
                other_ratio=counted['services'].sum() / other_sn if other_sn > 0 else float('nan'),
                false_calls=bool(first is not None and first['false_calls']),
                measured_days=int(first['mdays']) if first is not None and pd.notna(first['mdays']) else 0, acted=bool(acted))


def _tiers(rows: pd.DataFrame, phases: pd.DataFrame, days: float, daily: pd.DataFrame, window_start=None) -> pd.DataFrame:
    """The tier and the numbers of every row (fr, own_c, judged), from its phases (pr_flag) and their days (days)."""
    records = []
    phases_of = dict(tuple(phases.groupby('rid'))) if not phases.empty else {}
    daily_of = dict(tuple(daily.groupby('rid'))) if not daily.empty else {}
    empty = phases.head(0)
    measured = {row['rid']: _own_phase(row, phases_of.get(row['rid'], empty), days) for row in rows.to_dict('records')}
    rows = rows.assign(_acted=[measured[rid]['acted'] for rid in rows['rid']])
    rows = rows.assign(_prior=_harm_priors(rows))
    members = {group: len(set(zip(found['DetectorType'], found['Detector']))) for group, found in rows.groupby('grp')}
    for row in rows.to_dict('records'):
        found = measured[row['rid']]
        judged, counted, signal_wide, first, numbers = (found[name] for name in ('judged', 'counted', 'signal_wide', 'first', 'numbers'))
        sn, services, sq10, walks, wkn, wkmin = (found[name] for name in ('sn', 'services', 'sq10', 'walks', 'wkn', 'wkmin'))
        own_ratio, other_ratio, own_up, measured_days, vehicle = (found[name] for name in ('own_ratio', 'other_ratio', 'own_up', 'measured_days', 'vehicle'))
        xveh = numbers['ExtraVehHoursPerDay']

        # Is the rise the fault, or an ordinary day?
        wait_days, max_out_days, control = (_day_changes(daily_of[row['rid']], judged['Phase'], window_start)
                                            if row['rid'] in daily_of else ([], [], False))
        other = 0.0 if control else OTHER_CHANGE
        wait_chance = effect_probability(wait_days, HARM_WAIT_SECONDS, row['_prior'], TYPICAL_WAIT_EFFECT, other)
        max_out_chance = effect_probability(max_out_days, HARM_MAX_OUT_POINTS, row['_prior'], TYPICAL_MAX_OUT_EFFECT, other)
        wait_harm = bool(wait_chance >= HARM_PROBABILITY and numbers['OtherWaitUp'] >= HARM_WAIT_SECONDS and xveh >= HARM_VEHICLE_HOURS_PER_DAY)
        max_out_harm = bool(max_out_chance >= HARM_PROBABILITY and numbers['OtherMaxOutUp'] >= HARM_MAX_OUT_POINTS
                            and numbers['MaxOutVehPerDay'] >= HARM_MAX_OUT_VEHICLES_PER_DAY)

        tier, why = DATA_ONLY, ''
        if pd.isna(row['Phase']):
            tier, why = NOT_MEASURED, 'phase unknown'
        elif measured_days == 0:
            tier, why = NOT_MEASURED, SAME_FAULT if row['same_fault'] else 'no normal to compare'
        elif vehicle and (0.0 if pd.isna(found['sn_m']) else found['sn_m']) < UNMEASURED_NORMAL_SERVICES and xveh < HARM_VEHICLE_HOURS_PER_DAY:
            tier, why = NOT_MEASURED, 'too few services'
        if wait_harm or max_out_harm:
            tier = OTHER_PHASES
        if vehicle:
            lost = (sn >= LOST_MIN_NORMAL_SERVICES and own_ratio <= LOST_RATIO
                    and (1.0 if pd.isna(other_ratio) else other_ratio) - own_ratio >= LOST_RATIO_GAP
                    and services < sq10 and (0.0 if pd.isna(own_up) else own_up) < LOST_MAX_OWN_MAX_OUT_UP)
        else:
            lost = ((wkn >= LOST_PED_MIN_NORMAL_WALKS and walks <= LOST_PED_RATIO * wkn and walks < wkmin)
                    or (row['Kind'] == 'Ped silent' and wkn >= 1 and walks <= LOST_PED_RATIO * wkn))
        # An input stuck on calls its phase all the time: fewer greens then are longer ones, so a phase that was served
        # at all has not lost service (for example 1 green against 24, 43 min of green against 25). One
        # that counts too high calls it too often: it does not take greens away either. Nor are fewer greens a loss when the
        # usual ones were a detector's false calls. A phase with no green at all is told whatever its usual days were.
        if vehicle and services > 0 and (row['Kind'] in FALSE_CALL_KINDS or found['false_calls']):
            lost = False
        if lost:
            tier = SERVICE_LOST
        if own_ratio <= LOST_RATIO and other_ratio <= LOST_RATIO:
            tier, why = NOT_MEASURED, 'the whole signal stopped or its log was lost'
        if row['Kind'] == 'Ped never calls':
            tier = SERVICE_LOST
        record = {**row, **numbers, 'Tier': tier, 'NotMeasured': why, 'SignalWide': signal_wide, 'OwnRatio': own_ratio, 'OtherRatio': other_ratio,
                  'FaultHours': float(first['hours' if tier == SERVICE_LOST else 'hours_m']) if first is not None else float(row['fault_hours']),
                  'Services': services, 'NormalServices': sn, 'Walks': walks, 'NormalWalks': wkn,
                  'Lost': (wkn - walks if not vehicle else sn - services) / days,
                  'Coordinated': vehicle and pd.notna(row['coord_share']) and row['coord_share'] >= 0.5,
                  'WaitHarm': wait_harm, 'MaxOutHarm': max_out_harm, 'WaitProbability': wait_chance, 'MaxOutProbability': max_out_chance,
                  'HarmProbability': max(wait_chance, max_out_chance),
                  'Group': float(row['grp']) if members.get(row['grp'], 1) > 1 else float('nan')}
        if tier == SERVICE_LOST and pd.isna(record['Lost']):
            record['Lost'] = 0.0
        text, hurt = _impact_text(pd.Series(record), judged)
        record['ImpactText'], record['HurtPhases'] = text, ','.join(str(phase) for phase in hurt)
        record['ImpactLines'] = json.dumps(_impact_facts(pd.Series(record), judged))
        records.append(record)
    return pd.DataFrame(records)


def _harmed_waits(phases: pd.DataFrame) -> pd.DataFrame:
    """The phases _impact_text names for a wait harm, in its order."""
    return phases[(phases['wait'] - phases['wait_n'] >= NAMED_WAIT_SECONDS) & phases['veh_w'].gt(0)].sort_values('extra_veh_s', ascending=False)


def _delays(con, wanted: pd.DataFrame, approach_delay, arrival_on_green, faults, wait_start, window_start, window_end) -> pd.DataFrame:
    """Delay per vehicle of the wanted (rid, Phase) over the row's judged bins (dpv, veh) and the median of its normal days in the
    same clock bins (dpv_n), as the phase wait is compared: rid, Phase, dpv, dpv_n, veh, hours, cover, ndays. Bins whose
    advance zones had a fault are left out."""
    from . import measure_inputs as mi
    con.register('wanted_in', wanted)
    devices = [row[0] for row in con.execute(
        "SELECT DISTINCT m.DeviceId FROM fr r JOIN dmap m USING (did) WHERE r.rid IN (SELECT rid FROM wanted_in)").fetchall()]
    start = pd.Timestamp(wait_start)
    bins = mi.rows(arrival_on_green, 'DeviceId, Phase, TimeStamp, Total_Actuations', start, window_end, devices).merge(
        mi.delay_rows(approach_delay, start, window_end, devices), on=['DeviceId', 'Phase', 'TimeStamp'])
    bins = pd.DataFrame({'DeviceId': bins['DeviceId'].astype(str), 'Phase': bins['Phase'].astype('int64'),
                         'ts': pd.to_datetime(bins['TimeStamp']).astype('datetime64[us]'),
                         'dsum': bins['Delay'].astype(float),
                         'veh': bins['Total_Actuations'].astype(float)})
    bins = mi.unmasked(bins, faults, mi.ADVANCE, '15 MINUTE', 'ts')
    con.register('dl_in', bins)
    return con.execute(f"""
        WITH d AS (SELECT m.did, dl.Phase, dl.ts, dt.dy, cast(dl.ts AS TIME) AS clock, dt.wk, dt.rest, dt.eve,
                          dl.dsum, dl.veh FROM dl_in dl JOIN dmap m USING (DeviceId) JOIN dt ON dt.dy = cast(dl.ts AS DATE)),
        fbins AS (SELECT rid, fday, count(*) AS nb FROM ep WHERE rid IN (SELECT rid FROM wanted_in) GROUP BY ALL),
        per AS (SELECT e.rid, e.fday, w.Phase, d.dy, count(*) AS nb, sum(d.dsum) AS ds, sum(d.veh) AS v
                FROM ep e JOIN wanted_in w USING (rid)
                JOIN d ON d.did = e.did AND d.Phase = w.Phase AND d.clock = e.clock
                      AND (d.dy = e.fday OR d.wk = e.wk AND (d.wk OR NOT (d.rest OR d.eve)))
                ANTI JOIN ex x ON x.rid = e.rid AND x.ts = d.ts AND d.dy <> e.fday
                GROUP BY ALL),
        n AS (SELECT p.rid, p.fday, p.Phase, median(p.ds / p.v) AS dpv_n, count(*) AS nd
              FROM per p JOIN fbins f USING (rid, fday)
              WHERE p.dy <> p.fday AND p.dy >= DATE '{wait_start}' AND p.nb >= {MIN_NORMAL_COVER} * f.nb AND p.v > 0
              GROUP BY ALL HAVING count(*) >= {MIN_NORMAL_DAYS}),
        t AS (SELECT rid, sum(nb) AS nb FROM fbins GROUP BY 1)
        SELECT p.rid, p.Phase, sum(p.ds) / nullif(sum(p.v), 0) AS dpv, sum(p.v * n.dpv_n) / nullif(sum(p.v), 0) AS dpv_n,
               sum(p.v) AS veh, any_value(t.nb) / 4.0 AS hours, sum(p.nb) / any_value(t.nb) AS cover, min(n.nd) AS ndays
        FROM per p JOIN n USING (rid, fday, Phase) JOIN t USING (rid)
        WHERE p.dy = p.fday GROUP BY p.rid, p.Phase""").df()


def _retell_with_delay(con, ranked: pd.DataFrame, phases: pd.DataFrame, days: float, approach_delay, arrival_on_green, faults,
                       wait_start, window_start, window_end, notes: Optional[list]) -> pd.DataFrame:
    """ranked with the ImpactText of its wait-harm rows told as delay per vehicle where it was measured (see _delay_words)."""
    if approach_delay is None or arrival_on_green is None or ranked.empty:
        return ranked
    harmed = ranked[(ranked['Tier'] == OTHER_PHASES) & ranked['WaitHarm'].astype(bool)]
    if harmed.empty:
        return ranked
    phases_of = dict(tuple(phases.groupby('rid')))
    judged = {row['rid']: _harmed_waits(_own_phase(row, phases_of.get(row['rid'], phases.head(0)), days)['judged'])
              .astype({'Phase': 'int64'})
              for row in harmed.to_dict('records')}
    # Never a phase one of whose advance zones is a faulty detector of the event (the delay is measured by it).
    own_advance = con.execute("""SELECT DISTINCT j.rid, m.Phase FROM judged j JOIN judged g ON g.grp = j.grp
                                 JOIN fr m ON m.rid = g.rid WHERE m.Function = 'Advance' AND m.Phase IS NOT NULL""").df()
    blocked = set(zip(own_advance['rid'].astype(int), own_advance['Phase'].astype(int)))
    wanted = pd.DataFrame([(rid, int(p)) for rid, w in judged.items() for p in w['Phase'] if (int(rid), int(p)) not in blocked],
                          columns=['rid', 'Phase']).astype('int64')
    found = _delays(con, wanted, approach_delay, arrival_on_green, faults, wait_start, window_start, window_end) \
        if not wanted.empty else pd.DataFrame(columns=['rid', 'Phase', 'dpv', 'dpv_n', 'veh', 'hours', 'cover', 'ndays'])
    usable = found[(found['veh'] >= DELAY_MIN_VEHICLES_PER_HOUR * found['hours']) & (found['cover'] >= DELAY_MIN_COVER)
                   & found['dpv'].notna() & found['dpv_n'].notna()]
    ranked = ranked.copy()
    # For review only: the phases with any delay measured at all in the days compared (else no advance zones there).
    measured = set()
    if notes is not None and not wanted.empty:
        measured = {(str(d), int(p)) for d, p in con.execute("SELECT DISTINCT DeviceId, Phase FROM dl_in").fetchall()}
    for idx, row in harmed.iterrows():
        mine = usable[usable['rid'] == row['rid']]
        delay = {int(r.Phase): {'dpv': float(r.dpv), 'dpv_n': float(r.dpv_n), 'veh': float(r.veh)} for r in mine.itertuples()}
        mine_judged = _own_phase(row.to_dict(), phases_of.get(row['rid'], phases.head(0)), days)['judged']
        text, _ = _impact_text(row, mine_judged, delay)
        ranked.at[idx, 'ImpactText'] = text
        if delay:
            # The Signal Focus lines and their charts tell the same: the delay chart for the phases told by delay.
            ranked.at[idx, 'ImpactLines'] = json.dumps(_impact_facts(row, mine_judged, delay))
        if notes is not None:
            seen = set(found.loc[found['rid'] == row['rid'], 'Phase'].astype(int))
            told_delay = text.startswith('Delay per vehicle') or '. Delay per vehicle' in text
            for p in judged[row['rid']]['Phase'].astype(int):
                how = ('delay' if p in delay and told_delay else 'delay did not rise' if p in delay
                       else 'its advance zone is the faulty detector' if (int(row['rid']), p) in blocked
                       else 'too few arrivals or normal days' if p in seen
                       else 'fewer than 3 normal days with delay' if (str(row['DeviceId']), p) in measured
                       else 'no delay measured (no advance zone)')
                notes.append((row['DeviceId'], row['Detector'], p, how))
    return ranked


def weekend_dates(window_start, window_end, history_days: int = WEEKEND_HISTORY_DAYS) -> list:
    """The dates of weekend_history: the weekend days and holidays of the history_days before the health window. None when the
    window has no weekend day, holiday or day before one, whose faults alone are compared with them."""
    window_start, window_end = pd.Timestamp(window_start).normalize(), pd.Timestamp(window_end).normalize()
    first = window_start - pd.Timedelta(days=history_days)
    off = {pd.Timestamp(day) for day in holidays(first, window_end)}
    window = pd.date_range(window_start, window_end, inclusive='left')
    if not any(day.day_of_week >= 5 or day in off or day + pd.Timedelta(days=1) in off for day in window):
        return []
    return [day.date() for day in pd.date_range(first, window_start, inclusive='left') if day.day_of_week >= 5 or day in off]


def _with_weekends(table: pd.DataFrame, earlier: TableLike) -> pd.DataFrame:
    """A 15-minute table with the rows of `earlier` from before its own first day in front, in the columns both have."""
    if earlier is None or table.empty:
        return table
    earlier = to_pandas(earlier)
    first = pd.to_datetime(table['TimeStamp']).min().normalize()
    earlier = earlier[pd.to_datetime(earlier['TimeStamp']) < first]
    if earlier.empty:
        return table
    columns = [column for column in table.columns if column in earlier.columns]
    return pd.concat([earlier[columns].assign(DeviceId=earlier['DeviceId'].astype(str)), table.assign(DeviceId=table['DeviceId'].astype(str))],
                     ignore_index=True)


def false_call_days(minutes: Optional[pd.DataFrame], detectors: pd.DataFrame) -> pd.DataFrame:
    """The days (DeviceId, Phase, Date) a vehicle detector of a phase was stuck on or counted too high for FALSE_CALL_MINUTES or
    more, from the daily minutes (atspm_detector_minutes, FalseCallMinutes; days stored before it was kept count as none)."""
    columns = ['DeviceId', 'Phase', 'Date']
    if minutes is None or minutes.empty or 'FalseCallMinutes' not in minutes or detectors is None or detectors.empty:
        return pd.DataFrame(columns=columns)
    days = minutes[(minutes['DetectorType'] != PED) & (pd.to_numeric(minutes['FalseCallMinutes'], errors='coerce') >= FALSE_CALL_MINUTES)]
    days = days[['DeviceId', 'Detector', 'Date']].astype({'DeviceId': str, 'Detector': int})
    found = days.merge(detectors[['DeviceId', 'Detector', 'Phase']].astype({'DeviceId': str, 'Detector': int}), on=['DeviceId', 'Detector'])
    return found[found['Phase'].notna()][columns].drop_duplicates().reset_index(drop=True)


def same_fault_days(minutes: Optional[pd.DataFrame]) -> pd.DataFrame:
    """The days (DeviceId, DetectorType, Detector, Date) a detector or button was at fault for SAME_FAULT_MINUTES or more, from the
    daily minutes (atspm_detector_minutes, BadMinutes)."""
    columns = ['DeviceId', 'DetectorType', 'Detector', 'Date']
    if minutes is None or minutes.empty:
        return pd.DataFrame(columns=columns)
    days = minutes[pd.to_numeric(minutes['BadMinutes'], errors='coerce') >= SAME_FAULT_MINUTES]
    return days[columns].astype({'DeviceId': str, 'Detector': 'int64'}).drop_duplicates().reset_index(drop=True)


def rank_detectors(findings: pd.DataFrame, detectors: pd.DataFrame, terminations: TableLike, phase_wait: TableLike,
                   has_data: TableLike, report_day, days: int = 3, baseline_days: int = 18, wait_days: int = 11,
                   pedestrian: TableLike = None, ped_inputs: pd.DataFrame = None, usual_counts: pd.DataFrame = None,
                   coordination: TableLike = None, approach_delay: TableLike = None, arrival_on_green: TableLike = None,
                   measure_faults: pd.DataFrame = None, delay_notes: Optional[list] = None,
                   weekend_history: Optional[dict] = None, weekend_history_days: int = WEEKEND_HISTORY_DAYS,
                   holidays_as_weekends: bool = True, false_calls: pd.DataFrame = None,
                   fault_days: pd.DataFrame = None) -> pd.DataFrame:
    """One row per flagged detector or ped button at its most urgent fault, most urgent first (RANK_COLUMNS).

    findings: the health findings of the window. detectors: detector_info() rows (DeviceId, Detector, Phase, Function).
    terminations, phase_wait, has_data, pedestrian (PedServices, PedActuation) and coordination (CycleLength): the report's
    15-minute inputs, reaching baseline_days and wait_days before the window. ped_inputs: DeviceId, Input, Phase, the phase each
    button calls. usual_counts: usual_detector_counts(), the traffic weights; without it no harm to other phases can be measured.
    approach_delay and arrival_on_green (atspm's tables, optional): the harm to other phases is then told as delay per vehicle
    where it was measured (_delay_words); measure_faults: measure_inputs.fault_spans(), the bins whose advance zones it leaves out.
    weekend_history (optional): {terminations, has_data, phase_wait, pedestrian} of the weekend days and holidays before those
    tables' first day, back to weekend_history_days before the window. holidays_as_weekends: a holiday (measure_inputs.holidays)
    and the day before have their greens compared with weekend days and holidays, and are no weekday's normal. false_calls: false_call_days(),
    the days whose greens are left out of a phase's usual ones when service lost is judged. fault_days: same_fault_days(), the days
    before the window on which a detector was already at fault: none is a normal day for that detector's own row.
    delay_notes: a list to which each harmed phase's (DeviceId, Detector, Phase, how it was told) is added, for review.
    """
    empty = pd.DataFrame(columns=RANK_COLUMNS)
    if findings is None or findings.empty or detectors is None or detectors.empty:
        return empty
    if any(table is None for table in (terminations, phase_wait, has_data)):
        return empty
    window_end = pd.Timestamp(report_day).normalize() + pd.Timedelta(days=1)
    window_start = window_end - pd.Timedelta(days=days)
    weekend_history = weekend_history if weekend_history_days > baseline_days and weekend_history else {}
    longer = lambda name, table: _with_weekends(to_pandas(table), weekend_history.get(name))
    frames = dict(
        terminations=longer('terminations', terminations), phase_wait=longer('phase_wait', phase_wait),
        has_data=longer('has_data', has_data),
        pedestrian=longer('pedestrian', pedestrian) if pedestrian is not None else pd.DataFrame({
            'TimeStamp': pd.Series(dtype='datetime64[us]'), 'DeviceId': pd.Series(dtype=str), 'Phase': pd.Series(dtype=int),
            'PedServices': pd.Series(dtype=int), 'PedActuation': pd.Series(dtype=int)}),
        ped_inputs=ped_inputs if ped_inputs is not None else pd.DataFrame({
            'DeviceId': pd.Series(dtype=str), 'Input': pd.Series(dtype=int), 'Phase': pd.Series(dtype=float)}),
        usual_counts=usual_counts if usual_counts is not None else pd.DataFrame({
            'DeviceId': pd.Series(dtype=str), 'Detector': pd.Series(dtype=int), 'weekend': pd.Series(dtype=bool),
            'clock': pd.Series(dtype=object), 'Total': pd.Series(dtype=float)}),
        coordination=to_pandas(coordination) if coordination is not None and 'CycleLength' in to_pandas(coordination).columns else pd.DataFrame({
            'TimeStamp': pd.Series(dtype='datetime64[us]'), 'DeviceId': pd.Series(dtype=str), 'CycleLength': pd.Series(dtype=float)}),
    )
    detector_table = detectors.assign(Function=detectors['Function'] if 'Function' in detectors.columns else None)
    wait_start = (window_start - pd.Timedelta(days=wait_days)).date()
    weekend_days = weekend_history_days if weekend_history else 0
    con = duckdb.connect()
    try:
        _prepare(con, findings.assign(DeviceId=findings['DeviceId'].astype(str)), detector_table, frames['ped_inputs'],
                 frames['terminations'], frames['phase_wait'], frames['has_data'], frames['pedestrian'], frames['usual_counts'],
                 frames['coordination'], window_start, window_end, baseline_days, wait_days,
                 holidays(window_start - pd.Timedelta(days=max(baseline_days, weekend_days)), window_end) if holidays_as_weekends else (),
                 weekend_days, false_calls, fault_days)
        _compare(con, wait_start)
        rows = con.execute("""SELECT r.DeviceId, r.DetectorType, r.Detector, r.Kind, r.Phase, r.rid, r.Confidence, j.grp, j.alone, c.coord_share,
                                     r.rid IN (SELECT rid FROM ff) AS same_fault,
                                     (SELECT count(*) FROM fb b WHERE b.rid = r.rid) / 4.0 AS fault_hours
                              FROM fr r JOIN judged j USING (rid) LEFT JOIN own_c c USING (rid) WHERE r.rid IN (SELECT rid FROM fb)""").df()
        phases = con.execute("SELECT * FROM pr_flag").df()
        daily = con.execute("SELECT * FROM days").df()
        if rows.empty:
            return empty
        ranked = _tiers(rows, phases, float(days), daily, window_start)
        # The tiers are fixed: delay per vehicle only changes the words of the rows with harm to other phases' waits.
        ranked = _retell_with_delay(con, ranked, phases, float(days), approach_delay, arrival_on_green, measure_faults, wait_start,
                                    window_start, window_end, delay_notes)
    finally:
        con.close()
    ranked['KindOrder'] = ranked['Kind'].map(KIND_ORDER)
    urgent = ranked['Tier'].isin((SERVICE_LOST, OTHER_PHASES))
    how_much = ranked['Lost'].where(ranked['Tier'] == SERVICE_LOST, ranked['ExtraVehHoursPerDay']).fillna(0.0).where(urgent, 0.0)
    ranked = ranked.assign(_tier=ranked['Tier'].map(TIER_ORDER), _first=-how_much, _second=ranked['KindOrder'].where(~urgent, 0),
                           _third=-ranked['FaultHours'])
    ranked = ranked.sort_values(['_tier', '_first', '_second', '_third', 'DeviceId', 'Detector'], kind='stable')
    return ranked.drop_duplicates(['DeviceId', 'DetectorType', 'Detector'], keep='first')[RANK_COLUMNS].reset_index(drop=True)


def attach_triage(alerts: pd.DataFrame, ranked: Optional[pd.DataFrame]) -> pd.DataFrame:
    """The health alerts with the ranking of their fault rows: columns Tier, Kind, ImpactLabel, TriagePhase, TriageRank and so on.

    TriageRank runs from 0: service lost, then harm to other phases, in ranked order; then the others, bad before suspect, by kind
    and longest fault. A fault without a ranked row comes last of them. Information rows have no rank. Without a ranking the
    alerts come back unchanged.
    """
    if alerts is None or alerts.empty or ranked is None or ranked.empty:
        return alerts
    keys = ['DeviceId', 'DetectorType', 'Detector']
    merged = alerts.merge(ranked.rename(columns={'Phase': 'TriagePhase'}).assign(_order=range(len(ranked))), on=keys, how='left')
    faults = merged['Status'].isin(('bad', 'suspect'))
    ranked_columns = [column for column in merged.columns if column not in alerts.columns]
    merged[ranked_columns] = merged[ranked_columns].astype(object)
    merged.loc[~faults, ranked_columns] = None
    merged['ImpactLabel'] = None
    merged.loc[faults, 'ImpactLabel'] = [
        impact_label(row) for _, row in merged[faults].iterrows()
    ]
    above = merged[faults & merged['Tier'].isin((SERVICE_LOST, OTHER_PHASES))].assign(
        _o=lambda t: pd.to_numeric(t['_order'])).sort_values('_o', kind='stable')
    below = merged[faults & ~merged['Tier'].isin((SERVICE_LOST, OTHER_PHASES))].assign(
        _status=lambda t: (t['Status'] != 'bad').astype(int),
        _kind=lambda t: pd.to_numeric(t['KindOrder'], errors='coerce').fillna(len(KIND_ORDER) + 1),
        _hours=lambda t: -pd.to_numeric(t['FaultHours'], errors='coerce').fillna(0.0),
    ).sort_values(['_status', '_kind', '_hours', 'DeviceId', 'Detector'], kind='stable')
    merged['TriageRank'] = float('nan')
    merged.loc[list(above.index) + list(below.index), 'TriageRank'] = [float(rank) for rank in range(len(above) + len(below))]
    for column in ('FaultHours', 'KindOrder', 'ExtraVehHoursPerDay', 'MaxOutVehPerDay', 'OtherWaitUp', 'OtherMaxOutUp', 'OwnRatio', 'OtherRatio', 'Lost', 'TriagePhase',
                   'HarmProbability', 'Group'):
        if column in merged:
            merged[column] = pd.to_numeric(merged[column], errors='coerce')
    return merged.drop(columns='_order')


def impact_label(row) -> str:
    """The Impact column of a ranked row: its tier in bold and what it did, naming the phases."""
    tier = row.get('Tier')
    text = row.get('ImpactText')
    if not isinstance(tier, str) or not isinstance(text, str):
        return 'Not measured'
    if tier == NOT_MEASURED:
        return text
    if tier == SERVICE_LOST:   # the most urgent: the phase is not being served (its walks, for a ped button)
        words = ((PED_SERVICE_LOST_WORDS if re.search(r': 0 walks\b|no walk ever', text) else PED_SERVED_LESS_WORDS) if row.get('DetectorType') == PED else
                 SERVICE_LOST_WORDS if re.search(r'\bgot 0 greens\b', text) else SERVED_LESS_WORDS)
        return f"<font color='{URGENT_COLOUR}'><b>{words}.</b></font> {text}"
    return f"<b>{tier}.</b> {text}"


def silent_ped_phases(pedestrian: TableLike, terminations: TableLike, has_data: TableLike, report_day, days: int = 3) -> pd.DataFrame:
    """Ped phases with no press in the window that normally get SILENT_EXPECTED_PRESSES or more. A button with no press at all is
    not on the ped health list, so this looks at the phases instead. Rows for review, not alerts: DeviceId, Phase, Presses, Walks,
    Services, ExpectedPresses, ExpectedWalks, Tier, Note."""
    columns = ['DeviceId', 'Phase', 'Presses', 'Walks', 'Services', 'ExpectedPresses', 'ExpectedWalks', 'Tier', 'Note']
    if pedestrian is None or terminations is None or has_data is None:
        return pd.DataFrame(columns=columns)
    window_end = pd.Timestamp(report_day).normalize() + pd.Timedelta(days=1)
    window_start = window_end - pd.Timedelta(days=days)
    start, end = f"TIMESTAMP '{window_start}'", f"TIMESTAMP '{window_end}'"
    con = duckdb.connect()
    try:
        con.register('ped_in', to_pandas(pedestrian))
        con.register('terminations_in', to_pandas(terminations))
        con.register('has_data_in', to_pandas(has_data))
        found = con.execute(f"""
          WITH pb AS (
            SELECT h.ts, h.DeviceId, ph.Phase, cast(h.ts AS DATE) AS dy, isodow(h.ts) >= 6 AS wk, coalesce(p.walks, 0) AS walks, coalesce(p.presses, 0) AS presses, coalesce(t.services, 0) AS services
            FROM (SELECT DISTINCT TimeStamp AS ts, DeviceId FROM has_data_in WHERE TimeStamp < {end}) h
            JOIN (SELECT DISTINCT DeviceId, Phase FROM ped_in WHERE PedServices > 0 OR PedActuation > 0) ph USING (DeviceId)
            LEFT JOIN (SELECT TimeStamp AS ts, DeviceId, Phase, sum(PedServices) AS walks, sum(PedActuation) AS presses FROM ped_in GROUP BY ALL) p USING (ts, DeviceId, Phase)
            LEFT JOIN (SELECT TimeStamp AS ts, DeviceId, Phase, sum(Total) FILTER (PerformanceMeasure IN ('MaxOut', 'ForceOff', 'GapOut')) AS services FROM terminations_in GROUP BY ALL) t USING (ts, DeviceId, Phase)
            WHERE NOT {_clock_change('h.ts')}),
          wd AS (SELECT DeviceId, Phase, sum(presses) AS Presses, sum(walks) AS Walks, sum(services) AS Services FROM pb WHERE ts >= {start} GROUP BY ALL),
          dy AS (SELECT DeviceId, Phase, dy, wk, sum(presses) AS p, sum(walks) AS w FROM pb WHERE ts < {start} GROUP BY ALL HAVING count(*) >= {SILENT_MIN_DAY_BINS}),
          n AS (SELECT DeviceId, Phase, wk, median(p) AS p_day, median(w) AS w_day FROM dy GROUP BY ALL HAVING count(*) >= {MIN_NORMAL_DAYS}),
          wt AS (SELECT DeviceId, Phase, wk, count(*) AS nb FROM pb WHERE ts >= {start} GROUP BY ALL),
          e AS (SELECT wt.DeviceId, wt.Phase, sum(n.p_day * wt.nb / 96.0) AS ExpectedPresses, sum(n.w_day * wt.nb / 96.0) AS ExpectedWalks FROM wt JOIN n USING (DeviceId, Phase, wk) GROUP BY ALL)
          SELECT wd.*, e.ExpectedPresses, e.ExpectedWalks FROM wd JOIN e USING (DeviceId, Phase) WHERE wd.Presses = 0 AND e.ExpectedPresses >= {SILENT_EXPECTED_PRESSES}
          ORDER BY DeviceId, Phase""").df()
    finally:
        con.close()
    tiers, notes = [], []
    for row in found.itertuples():
        if row.Services == 0:
            tiers.append(NOT_MEASURED)
            notes.append('the phase was not served at all')
        elif row.ExpectedWalks >= 1 and row.Walks <= LOST_PED_RATIO * row.ExpectedWalks:
            tiers.append(SERVICE_LOST)
            notes.append(f"{row.Walks:.0f} walks against {row.ExpectedWalks:.0f} expected")
        else:
            tiers.append(DATA_ONLY)
            notes.append(f"{row.Walks:.0f} walks against {row.ExpectedWalks:.0f} expected"
                         + ('; inferred recall, or a button stuck with its ON lost' if row.Walks > 2 * max(row.ExpectedWalks, 1) else ''))
    return found.assign(Tier=tiers, Note=notes)[columns]
