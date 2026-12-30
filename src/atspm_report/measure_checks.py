"""Checks on atspm's per-phase measures (see measure_inputs): a sudden rise in delay per vehicle, and two trends, rising
split failures and a falling platoon ratio. Each has its own switch, off by default, and its own report section; none is
part of Signal Focus. Each judges every day from the first day the last report did not cover to the report day
(check_days: a Monday run judges Friday, Saturday and Sunday); a phase flagged on several of them is told once, on its
latest flagged day, and the text names the day when it is not the report day.

Sudden rise in delay per vehicle (delay_rise_alerts). Each hour of a judged day, per phase, against the same hour on
earlier days of the same kind (weekdays, Saturdays, Sundays; holidays left out, and no check on a holiday). An hour is
flagged when delay per vehicle is STEP_MIN_RISE_SECONDS and STEP_MIN_RISE_SHARE over the average of those days, on
STEP_MIN_BASELINE_DAYS or more of them, and STEP_MIN_SD standard deviations above them (the spread taken as at least
STEP_SD_FLOOR_SECONDS). A phase alerts with STEP_MIN_FLAGGED_HOURS or more flagged hours in the day. The platoon
ratio (not arrivals on green, since 2026-11-30) is told as supporting evidence when the platoon ratio fell too (STEP_PLATOON_DROP and STEP_MIN_SD, its
spread at least STEP_PLATOON_SD_FLOOR) in half or more of the flagged hours: alone it flagged 8 to 10 signals a day, so it
never raises the alert. These are the study's numbers (2026-11-16, ODOT data 11-09 to 11-15). It needs 3 to 5 days of the
same kind before it can judge an hour, so weekends start after three weekends of data.
Two rules from the review of 11-13 and 11-16 (2026-11-17): an earlier day's hour counts only when it ran the same timing
plan as the judged day (coordination_agg's Pattern; a Friday afternoon plan was flagged against Monday to Thursday plans;
about 2 % of hours differ), and a phase is judged only in hours it usually gets STEP_MIN_GREEN_SECONDS of green (a phase
almost never served had a delay figure near zero, then 64 s on the day it was served; 1.9 % of phase-hours). Known
detector faults on another phase of the signal, STEP_OTHER_FAULT_MINUTES or more in the flagged hours, are told in the
text, not left out (leaving those hours out would blank about a quarter of all signal-hours): a held or lost call on one
phase changes how the others are served. A few minutes of erratic calls are not told.
From the replay of 11-12 to 11-25 (2026-11-30): STEP_CONFIRM_NEXT_DAY, a rise alerts only when the next day of the
same kind still has it, in the same hours, against the same earlier days (the alert comes a day later and names
both days). Of 37 weekday rises from 11-13 to 11-23, 23 were gone the next weekday (a one-afternoon incident, a few
bad hours, a detector fault that cleared); 14 held, and those were mostly real: main-street detectors that stopped
counting, an advance detector gone silent with its phase then maxing out every cycle, a detection change.

Trends (trend_alerts). One value per phase and day: the share of cycles that failed, or the platoon ratio. Each judged
day is compared with the phase's earlier days of the same kind only (weekdays with weekdays, weekend days with weekend
days; holidays left out) inside the history window: its latest TREND_RECENT_DAYS days of the kind (ending on the judged
day) against the days before them (TREND_MIN_BASELINE_DAYS or more). A day is flagged either way:
- one day (only with a `jump`; None by default since 2026-11-30): the day alone is `jump` over the earlier days'
  average and `zscore` of their spread above it;
- several days: the recent days' average is `rise` over the earlier days' average and `zscore` standard errors above it
  (the spread times the square root of 1/recent + 1/earlier days), with the judged day itself `rise` above it and,
  since 2026-11-30, each recent day half the rise above it. A step that lasted a few days and a steady climb are caught;
  one bad day, on the judged day or echoing in the recent average, is not.
The spread is the day-to-day one, from each earlier day to the next (so a steady climb does not hide itself by widening
it), taken as at least rise / zscore: for a steady phase the rise decides, for a noisy one the z-score. The
rises are the study's (+10 points of split failures, 0.2 of platoon ratio). The one-day jump is twice that: on 11-13 and
11-16, judged against the weekdays before, a one-day +0.10 passed at 4 to 7 phases a day for split failures and a 0.2 fall
at 20 to 39 for platoon ratio; twice those, 0 to 3 and 8 to 12. Provisional until about three weeks of data are reviewed.
The review of 11-24 to 11-29 (2026-11-30, the first days with enough history) dropped the one-day rule and asks every
recent day to carry half the rise: 3 of 5 split failure alerts were one Saturday in Thanksgiving week (2 % of cycles, 26 to 28 %
on 11-28, 0 to 5 % on 11-29; a big enough single day also lifted the recent average), and all 62 platoon ratio alerts
fell in Thanksgiving week; the lasting split failure rise (17 % to 31 % of cycles from 11-18) still alerts.
Platoon ratio, from the review of 2026-11-30: judged only in coordinated hours (coordination_agg: cycle length over 0,
plan not 254 free or 255 flash; ODOT's free plans 21 to 23 run cycle length 0) and only from PLATOON_FROM (2026-11-16),
when atspm's platoon ratio and arrivals on green changed at 79 signals at once.
Left out: hours with a known fault on the zones the measure comes from (measure_inputs), and then the whole phase-day,
since a day with hours missing is not comparable with full days; days with too few cycles or arrivals; and a phase's
split failures for the whole day when its zones fail overnight (TREND_NIGHT_SPLIT_FAIL_SHARE of cycles from 0 to 5 h:
a zone held on fails every cycle).

Lasting rise in split failures (split_failure_change_alerts, its own switch). One value per phase and day (failed cycles
over cycles, hours a stop-bar zone faulted left out, the rest kept) and traffic_anomaly's changepoint: a week before a
day against the week after (CHANGE_WINDOW_DAYS), standard variance, score over CHANGE_SCORE_THRESHOLD, and the first
and last CHANGE_HOLD_DAYS of the week after nearer the new level than the old, so a one-day spike or a few bad days that
go away are not told; told when the week after averages CHANGE_MIN_RISE over the week before and its middle day is
CHANGE_MIN_RISE over the week before's middle day (one big day in a noisy phase is not a step). A change is told
_change_lag_days() (9) after it, once it can no longer move. Study of 2026-11-30 (ODOT 11-09 to 11-29, changes
judgeable 11-16 to 11-22), replayed for the runs of 11-23 to 11-29: 4 alerts, all steps on 11-18 that held, both the
review's real ones (03072 and 04012) among them; the middle-day rule dropped a fifth (one 54 % day in a noisy phase).
Robust variance put steps a day early. About 1 second a run for all signals.
"""

from __future__ import annotations

from typing import Optional

import numpy as np
import pandas as pd

from . import measure_inputs as mi
from .duckdb_utils import columns as table_columns
from .statistical_analysis import PLATOON_FALL_COLUMN, SPLIT_FAIL_COLUMN

DELAY_RISE = 'delay_rise'
SPLIT_FAIL_TREND = 'split_failure_trend'
PLATOON_TREND = 'platoon_ratio_trend'
SPLIT_FAIL_CHANGE = 'split_failure_change'
DELAY_CHANGE = 'delay_change'
PLATOON_CHANGE = 'platoon_ratio_change'
LONG_WAIT = 'long_wait'
SECTION_TITLES = {LONG_WAIT: 'Long Waits', DELAY_RISE: 'Sudden Rise in Delay', DELAY_CHANGE: 'Lasting Rise in Delay',
                  SPLIT_FAIL_CHANGE: 'Lasting Rise in Split Failures', SPLIT_FAIL_TREND: 'Rising Split Failures',
                  PLATOON_CHANGE: 'Lasting Fall in Platoon Ratio', PLATOON_TREND: 'Falling Platoon Ratio'}
# Every measure-check alert type, in report order.
MEASURE_ALERT_TYPES = [LONG_WAIT, DELAY_RISE, DELAY_CHANGE, SPLIT_FAIL_CHANGE, SPLIT_FAIL_TREND, PLATOON_CHANGE, PLATOON_TREND]
ID_COLUMNS = ['DeviceId', 'Phase']

# ---- Sudden rise in delay per vehicle: the study's proposal (2026-11-16, ODOT data 11-09 to 11-15) ------------------------
STEP_MIN_RISE_SECONDS = 5.0
STEP_MIN_RISE_SHARE = 0.5
STEP_MIN_SD = 3.0
STEP_SD_FLOOR_SECONDS = 1.5
STEP_MIN_BASELINE_DAYS = 3
STEP_MAX_BASELINE_DAYS = 5          # the latest days of the kind
STEP_LOOKBACK_DAYS = 35             # five weeks: five Saturdays
STEP_MIN_FLAGGED_HOURS = 4
STEP_MIN_ARRIVALS_PER_HOUR = 30     # 08043's side streets carry 30 to 90 an hour
STEP_MIN_GREEN_SECONDS = 60.0       # green in the hour, on average over the earlier days
STEP_OTHER_FAULT_MINUTES = 15.0     # another phase's faults in the flagged hours worth telling (one 15-minute bin)
STEP_PLATOON_DROP = 0.2
STEP_PLATOON_SD_FLOOR = 0.05
STEP_CONFIRM_NEXT_DAY = True       # alert only when the next day of the kind still has the rise (review of 11-30)

# ---- Trends -----------------------------------------------------------------------------------------------------------
WEEKDAY, WEEKEND = 'weekdays', 'weekend days'
SPLIT_FAIL_TREND_DEFAULTS = {'rise': 0.10, 'jump': None, 'zscore': 4.0, 'min_volume': 30}
PLATOON_TREND_DEFAULTS = {'rise': 0.2, 'jump': None, 'zscore': 4.0, 'min_volume': 300}
TREND_RECENT_DAYS = {WEEKDAY: 3, WEEKEND: 2}
TREND_MIN_BASELINE_DAYS = {WEEKDAY: 8, WEEKEND: 3}
TREND_HISTORY_DAYS = 21
TREND_NIGHT_SPLIT_FAIL_SHARE = 0.3
TREND_NIGHT_MIN_CYCLES = 20
# platoon ratio only in coordinated hours (cycle length over 0, plan not 254 free or 255 flash), and only from the day
# atspm's platoon ratio (and arrivals on green) changed: values before it are not comparable with those after
PLATOON_FROM = pd.Timestamp('2026-11-16')
FREE_PATTERNS = (254, 255)

# ---- Lasting rise in split failures: changepoints (study of 2026-11-30, ODOT data 11-09 to 11-29) ---------------------
CHANGE_WINDOW_DAYS = 14             # a week before the change against the week after
CHANGE_SCORE_THRESHOLD = 15.0
CHANGE_MIN_SEPARATION_DAYS = 3
CHANGE_MIN_DAYS = 5                 # days with a value on each side
CHANGE_HOLD_DAYS = 2                # the first 2 and the last 2 days of the week after both nearer the new level
CHANGE_MIN_RISE = 0.10              # of cycles, week after against week before
CHANGE_MIN_CYCLES = 30
# Lasting rise in delay per vehicle: one value per phase, period of the day and day (study of 2026-11-30: one value a
# day found 1 of 5 real rises, as most rise in some hours only)
DELAY_CHANGE_PERIODS = ((0, 6), (6, 10), (10, 15), (15, 19), (19, 24))
DELAY_CHANGE_SCORE_THRESHOLD = 20.0
DELAY_CHANGE_MIN_RISE_SECONDS = 5.0
DELAY_CHANGE_MIN_RISE_SHARE = 0.5
DELAY_CHANGE_MIN_VEHICLES = 60      # in the period of the day, its fault-free hours
# Lasting fall in platoon ratio: coordinated hours only, from PLATOON_FROM
PLATOON_CHANGE_SCORE_THRESHOLD = 15.0
PLATOON_CHANGE_MIN_FALL = 0.2
PLATOON_RANDOM = 1.0               # traffic arriving at random: a fall that stays at or over it is not told
PLATOON_CHANGE_MIN_ARRIVALS = 300
PLATOON_CHANGE_MIN_HOURS = 4        # coordinated, fault-free hours in the day (a signal coordinated an hour or two is noise)

ALERT_COLUMNS = ['DeviceId', 'Date', 'Phase', 'Text', 'Hours', 'Value', 'Usual']

# ---- Long waits (atspm phase_wait's TotalLongWaits: a called phase not passed by, not running free, waiting over 1.5
# times the cycle length) ------------------------------------------------------------------------------------------------------------
# A signal alerts on a day with this many long waits or more over all its phases. Two weeks at one agency: 4 long
# waits on 3 signals, each one missed cycle under a flashing yellow arrow (user, 2026-12-18: ship at 3, adjust later).
LONG_WAIT_MIN_PER_DAY = 3


def _empty() -> pd.DataFrame:
    return pd.DataFrame(columns=ALERT_COLUMNS)


def _hour_spans(hours) -> str:
    """'8:00-10:00, 13:00-17:00' from a list of hours of the day."""
    hours = sorted(int(h) for h in hours)
    spans, start = [], None
    for k, h in enumerate(hours):
        if start is None:
            start = h
        if k + 1 == len(hours) or hours[k + 1] != h + 1:
            spans.append(f"{start}:00-{h + 1}:00")
            start = None
    return ', '.join(spans)


def _kind_days(day, earlier: list) -> str:
    kind = mi.day_kind(day).lower()
    n = len(earlier)
    return f"the last {n} {kind}" if n != 1 else f"the last {kind[:-1]}"


def _day_label(day) -> str:
    day = pd.Timestamp(day)
    return f"{day:%a} {day.month}/{day.day}"


def judged_days(report_day, check_days: int = 1) -> list:
    """The check_days days ending on report_day, oldest first."""
    day = pd.Timestamp(report_day).normalize()
    return list(pd.date_range(day - pd.Timedelta(days=max(int(check_days), 1) - 1), day))


def _latest_per_phase(frames: list, report_day) -> pd.DataFrame:
    """One row per phase, its latest flagged day; the text names the day when it is not the report day."""
    frames = [f for f in frames if f is not None and not f.empty]
    if not frames:
        return _empty()
    out = pd.concat(frames, ignore_index=True)
    out = out.assign(Date=pd.to_datetime(out['Date']).dt.normalize()).sort_values('Date')
    out = out.drop_duplicates(['DeviceId', 'Phase'], keep='last').reset_index(drop=True)
    earlier = out['Date'] < pd.Timestamp(report_day).normalize()
    out.loc[earlier, 'Text'] = [f"On {_day_label(d)}: {t}" for d, t in zip(out.loc[earlier, 'Date'], out.loc[earlier, 'Text'])]
    return out.sort_values(['DeviceId', 'Phase']).reset_index(drop=True)[ALERT_COLUMNS]


# ======================================================================================================================
# Sudden rise in delay per vehicle
# ======================================================================================================================

def _hourly_plans(coordination, start, end, devices, days) -> pd.DataFrame:
    """The timing plan (Pattern) each signal ran most of each hour (DeviceId, hr, pat); empty without the column."""
    empty = pd.DataFrame({'DeviceId': pd.Series(dtype=str), 'hr': pd.Series(dtype='datetime64[us]'),
                          'pat': pd.Series(dtype='float64')})
    if not mi.present(coordination) or 'Pattern' not in table_columns(coordination):
        return empty
    plans = mi._rollup(coordination, f"CAST(DeviceId AS VARCHAR) AS DeviceId, {mi.HOUR} AS hr, "
                       "CAST(mode(Pattern ORDER BY Pattern) AS DOUBLE) AS pat", '1, 2', start, end, devices, days)
    return plans if not plans.empty else empty


def _other_phase_faults(faults: Optional[pd.DataFrame], device, phase, day, hours) -> list:
    """Other phases of the signal with known detector faults of STEP_OTHER_FAULT_MINUTES or more in these hours of the
    day (a few minutes of erratic calls do not explain hours of delay)."""
    if faults is None or faults.empty:
        return []
    f = faults[(faults['DeviceId'].astype(str) == str(device)) & (faults['Phase'] != int(phase))]
    minutes = {}
    for h in hours if not f.empty else []:
        a = pd.Timestamp(day) + pd.Timedelta(hours=int(h))
        z = a + pd.Timedelta(hours=1)
        hit = f[(f['s'] < z) & (f['e'] > a)]
        overlap = (hit['e'].clip(upper=z) - hit['s'].clip(lower=a)).dt.total_seconds() / 60
        for p, m in overlap.groupby(hit['Phase']).sum().items():
            minutes[int(p)] = minutes.get(int(p), 0.0) + m
    return sorted(p for p, m in minutes.items() if m >= STEP_OTHER_FAULT_MINUTES)


def _previous_day_of_kind(day, weeks=mi.HOLIDAY_WEEKS):
    """The last day of the same kind before day, days_left_out skipped, inside STEP_LOOKBACK_DAYS; None without one."""
    start = day - pd.Timedelta(days=STEP_LOOKBACK_DAYS)
    off = set(mi.days_left_out(start, day, weeks))
    earlier = [d for d in pd.date_range(start, day - pd.Timedelta(days=1)) if mi.day_kind(d) == mi.day_kind(day)
               and d.date() not in off]
    return earlier[-1] if earlier else None


def _confirmed_rise_day(approach_delay, arrival_on_green, day, faults, platoon_ratio, devices, coordination,
                        weeks=mi.HOLIDAY_WEEKS) -> pd.DataFrame:
    """delay_rise_alerts for one judged day with STEP_CONFIRM_NEXT_DAY: the rises of the previous day of the kind that
    held on this day (delay per vehicle in the same hours still STEP_MIN_RISE_SECONDS and STEP_MIN_RISE_SHARE over the
    usual, in half or more of those hours with data). Dated this day."""
    if mi.in_holiday_weeks(day, weeks) or day.date() in mi.holidays(day, day):
        return _empty()
    before = _previous_day_of_kind(day, weeks)
    if before is None:
        return _empty()
    return _delay_rise_day(approach_delay, arrival_on_green, before, faults, platoon_ratio, devices, coordination,
                           confirm_on=day, weeks=weeks)


def _still_risen(found: pd.DataFrame, approach_delay, arrival_on_green, day, faults) -> pd.Series:
    """Delay per vehicle on day in each found row's hours (NaN when under half of them have data), by row."""
    hours = mi.hourly_delay(approach_delay, arrival_on_green, day, day + pd.Timedelta(days=1),
                            found['DeviceId'].astype(str).unique().tolist())
    if hours.empty:
        return pd.Series(np.nan, index=found.index)
    con = mi.connect()
    try:
        con.register('h', hours)
        con.register('faults', faults)
        hours = con.execute(f"""
            SELECT DeviceId, Phase, hour(hr) AS hh, dsum, veh FROM h
            WHERE bins = 4 AND veh >= {STEP_MIN_ARRIVALS_PER_HOUR} AND NOT {mi.masked_sql('h', mi.ADVANCE)}
        """).df()
    finally:
        con.close()
    values = []
    for row in found.itertuples():
        x = hours[(hours['DeviceId'].astype(str) == str(row.DeviceId)) & (hours['Phase'] == int(row.Phase))
                  & hours['hh'].isin([int(h) for h in row.Hours])]
        values.append(x['dsum'].sum() / x['veh'].sum() if len(x) * 2 >= len(row.Hours) and x['veh'].sum() > 0 else np.nan)
    return pd.Series(values, index=found.index)


def _delay_rise_day(approach_delay, arrival_on_green, day, faults, platoon_ratio, devices, coordination,
                    confirm_on=None, weeks=mi.HOLIDAY_WEEKS) -> pd.DataFrame:
    """delay_rise_alerts for one judged day. confirm_on: a later day the rise must still hold on (the alert is then
    dated that day and says so)."""
    if mi.in_holiday_weeks(day, weeks) or day.date() in mi.holidays(day, day):
        return _empty()
    start, end = day - pd.Timedelta(days=STEP_LOOKBACK_DAYS), day + pd.Timedelta(days=1)
    kind = mi.day_kind(day)
    off = set(mi.days_left_out(start, end, weeks))
    candidates = [d for d in pd.date_range(start, day - pd.Timedelta(days=1)) if mi.day_kind(d) == kind and d.date() not in off]
    baseline = candidates[-STEP_MAX_BASELINE_DAYS:]
    if len(baseline) < STEP_MIN_BASELINE_DAYS:
        return _empty()
    days = pd.DataFrame({'day': [d.date() for d in baseline + [day]], 'test': [False] * len(baseline) + [True]})
    judged = baseline + [day]
    hours = mi.hourly_delay(approach_delay, arrival_on_green, judged[0], end, devices, judged)
    if hours.empty:
        return _empty()
    platoon = mi.hourly_platoon(platoon_ratio, judged[0], end, devices, judged)
    green = platoon          # each hour's green seconds, from every hour
    # Platoon ratio and arrivals on green are told only from coordinated hours, and only when every day compared is from
    # PLATOON_FROM on (atspm changed how they are worked out that day).
    if judged[0] < PLATOON_FROM:
        platoon = platoon.iloc[0:0]
    elif not platoon.empty:
        coordinated = _coordinated_hours(coordination, judged[0], end, devices)
        platoon = platoon.merge(coordinated.assign(hr=coordinated['hr'].astype(platoon['hr'].dtype)), on=['DeviceId', 'hr'])
    plans = _hourly_plans(coordination, judged[0], end, devices, judged)
    faults = faults if faults is not None else mi.fault_spans()
    con = mi.connect()
    try:
        con.register('h_in', hours)
        con.register('p_in', platoon)
        con.register('g_in', green)
        con.register('plan_in', plans)
        con.register('days_in', days)
        con.register('faults', faults)
        found = con.execute(f"""
            WITH h AS (
                SELECT h.*, CAST(h.hr AS DATE) AS day, hour(h.hr) AS hh, h.dsum / h.veh AS dpv, 100.0 * h.gre / h.veh AS aog
                FROM h_in h
                WHERE h.bins = 4 AND h.veh >= {STEP_MIN_ARRIVALS_PER_HOUR} AND NOT {mi.masked_sql('h', mi.ADVANCE)}
            ), p AS (
                SELECT p.DeviceId, p.Phase, p.hr, p.gre / p.arr / (p.gs / (p.bins * {mi.BIN_SECONDS}.0)) AS pr,
                       p.arr AS p_arr, p.gre AS p_gre, p.gs AS p_gs, p.bins AS p_bins
                FROM p_in p WHERE p.bins = 4 AND p.arr >= {STEP_MIN_ARRIVALS_PER_HOUR} AND p.gs > 0
                  AND NOT {mi.masked_sql('p', mi.ADVANCE)}
            ), x AS (
                SELECT h.*, p.pr, p.p_arr, p.p_gre, p.p_gs, p.p_bins, g.gs AS green, pl.pat, d.test
                FROM h JOIN days_in d USING (day) LEFT JOIN p USING (DeviceId, Phase, hr)
                LEFT JOIN g_in g USING (DeviceId, Phase, hr) LEFT JOIN plan_in pl USING (DeviceId, hr)
            ), b AS (
                SELECT t.DeviceId, t.Phase, t.hh, any_value(t.dpv) AS dpv, any_value(t.aog) AS aog, any_value(t.pr) AS pr,
                       avg(o.dpv) AS dm, stddev_samp(o.dpv) AS ds, count(o.dpv) AS nb, avg(o.aog) AS am,
                       avg(o.pr) AS pm, stddev_samp(o.pr) AS ps, count(o.pr) AS np, avg(o.green) AS gm,
                       -- the sums behind them, to tell the flagged hours together: summed, then divided once
                       any_value(t.dsum) AS t_d, any_value(t.veh) AS t_v, any_value(t.gre) AS t_g,
                       sum(o.dsum) AS o_d, sum(o.veh) AS o_v, sum(o.gre) AS o_g,
                       any_value(t.p_arr) AS t_pa, any_value(t.p_gre) AS t_pg, any_value(t.p_gs) AS t_ps, any_value(t.p_bins) AS t_pb,
                       sum(o.p_arr) AS o_pa, sum(o.p_gre) AS o_pg, sum(o.p_gs) AS o_ps, sum(o.p_bins) AS o_pb
                FROM x t JOIN x o ON o.DeviceId = t.DeviceId AND o.Phase = t.Phase AND o.hh = t.hh AND NOT o.test
                     -- an earlier day's hour counts only when it ran the judged day's plan (either unknown: it counts)
                     AND (t.pat IS NULL OR o.pat IS NULL OR o.pat = t.pat)
                WHERE t.test GROUP BY t.DeviceId, t.Phase, t.hh
            ), f AS (
                SELECT *, nb >= {STEP_MIN_BASELINE_DAYS} AND dpv - dm >= {STEP_MIN_RISE_SECONDS}
                          AND dpv - dm >= {STEP_MIN_RISE_SHARE} * dm
                          AND (dpv - dm) / greatest(coalesce(ds, 0), {STEP_SD_FLOOR_SECONDS}) >= {STEP_MIN_SD}
                          AND coalesce(gm, {STEP_MIN_GREEN_SECONDS}) >= {STEP_MIN_GREEN_SECONDS} AS flag,
                          coalesce(np >= {STEP_MIN_BASELINE_DAYS} AND pm - pr >= {STEP_PLATOON_DROP}
                          AND (pm - pr) / greatest(coalesce(ps, 0), {STEP_PLATOON_SD_FLOOR}) >= {STEP_MIN_SD}, false) AS pflag
                FROM b
            )
            SELECT DeviceId, Phase, list(hh ORDER BY hh) AS Hours, sum(t_d) / sum(t_v) AS Value, sum(o_d) / sum(o_v) AS Usual,
                   100.0 * sum(t_g) / sum(t_v) AS Aog, 100.0 * sum(o_g) / sum(o_v) AS AogUsual,
                   sum(t_pg) / sum(t_pa) / (sum(t_ps) / (sum(t_pb) * {mi.BIN_SECONDS}.0)) AS Pr,
                   sum(o_pg) / sum(o_pa) / (sum(o_ps) / (sum(o_pb) * {mi.BIN_SECONDS}.0)) AS PrUsual,
                   count(*) FILTER (WHERE pflag) AS platoon_hours, max(nb) AS days
            FROM f WHERE flag GROUP BY DeviceId, Phase HAVING count(*) >= {STEP_MIN_FLAGGED_HOURS}
            ORDER BY DeviceId, Phase
        """).df()
    finally:
        con.close()
    if found.empty:
        return _empty()
    still = None
    if confirm_on is not None:
        still = _still_risen(found, approach_delay, arrival_on_green, confirm_on, faults)
        rise = still - found['Usual']
        found = found[(rise >= STEP_MIN_RISE_SECONDS) & (rise >= STEP_MIN_RISE_SHARE * found['Usual'])]
        if found.empty:
            return _empty()
    texts = []
    for row in found.itertuples():
        held = '' if still is None else (f" on {_day_label(day)}, and was still {still[row.Index]:.0f} s in those hours "
                                         f"on {_day_label(confirm_on)}")
        text = (f"Delay per vehicle on phase {int(row.Phase)} rose to {row.Value:.0f} s from {row.Usual:.0f} s in the same "
                f"hours of {_kind_days(day, baseline[-int(row.days):])} ({len(row.Hours)} hours: {_hour_spans(row.Hours)})"
                f"{held}.")
        if row.platoon_hours * 2 >= len(row.Hours) and pd.notna(row.Pr) and pd.notna(row.PrUsual):
            text += f" Platoon ratio fell too, from {row.PrUsual:.2f} to {row.Pr:.2f}."
        others = _other_phase_faults(faults, row.DeviceId, row.Phase, day, row.Hours)
        if others:
            text += (f" A detector of phase{'s' if len(others) > 1 else ''} {' and '.join(map(str, others))} had a known "
                     f"fault in some of these hours, which can change how this phase is served.")
        texts.append(text)
    return pd.DataFrame({'DeviceId': found['DeviceId'].astype(str), 'Date': day if confirm_on is None else confirm_on,
                         'Phase': found['Phase'].astype(int),
                         'Text': texts, 'Hours': [list(map(int, h)) for h in found['Hours']],
                         'Value': found['Value'], 'Usual': found['Usual']})[ALERT_COLUMNS]


def delay_rise_alerts(approach_delay, arrival_on_green, report_day, faults: Optional[pd.DataFrame] = None,
                      platoon_ratio=None, devices: Optional[list] = None, coordination=None,
                      check_days: int = 1, confirm: bool = STEP_CONFIRM_NEXT_DAY, weeks=mi.HOLIDAY_WEEKS) -> pd.DataFrame:
    """One row per phase whose delay per vehicle rose suddenly on one of the check_days days ending on report_day, on
    its latest such day (ALERT_COLUMNS; Hours the flagged hours, Value and Usual the delay per vehicle in them on the day
    and on the earlier days). confirm: a rise alerts only once the next day of the same kind still has it (the alert is
    dated that day; Hours, Value and Usual stay the rise's). coordination: coordination_agg with Pattern, for the
    same-plan rule (without it every earlier hour counts). weeks: the holiday weeks, whose weekdays are left out and
    which tell nothing, here and in the trend and change checks (measure_inputs.days_left_out). Empty without the two
    tables, on holidays, or without enough earlier days of the kind."""
    if report_day is None or not (mi.present(approach_delay) and mi.present(arrival_on_green)):
        return _empty()
    judge = _confirmed_rise_day if confirm else _delay_rise_day
    return _latest_per_phase([judge(approach_delay, arrival_on_green, day, faults, platoon_ratio, devices, coordination, weeks=weeks)
                              for day in judged_days(report_day, check_days)], report_day)


# ======================================================================================================================
# Trends
# ======================================================================================================================

def _daily_split_failures(split_failures, start, end, faults, devices) -> pd.DataFrame:
    hours = mi.hourly_split_failures(split_failures, start, end, devices)
    if hours.empty:
        return pd.DataFrame()
    con = mi.connect()
    try:
        con.register('h', hours)
        con.register('faults', faults if faults is not None else mi.fault_spans())
        return con.execute(f"""
            WITH x AS (SELECT h.*, CAST(h.hr AS DATE) AS Date, {mi.masked_sql('h', mi.STOP_BAR)} AS bad FROM h),
            night AS (SELECT DeviceId, Phase, Date FROM x WHERE hour(hr) < 5 GROUP BY ALL
                      HAVING sum(cycles) >= {TREND_NIGHT_MIN_CYCLES} AND sum(sf) >= {TREND_NIGHT_SPLIT_FAIL_SHARE} * sum(cycles))
            SELECT DeviceId, Phase, Date, sum(sf) / sum(cycles) AS "{SPLIT_FAIL_COLUMN}", sum(cycles) AS Volume
            FROM x ANTI JOIN night USING (DeviceId, Phase, Date)
            GROUP BY ALL HAVING NOT bool_or(bad) AND sum(cycles) > 0
        """).df()
    finally:
        con.close()


def _coordinated_hours(coordination, start, end, devices) -> pd.DataFrame:
    """The hours each signal ran coordinated (DeviceId, hr): its usual cycle length in the hour over 0 and its plan not
    FREE_PATTERNS. Empty without coordination_agg's Pattern and CycleLength."""
    empty = pd.DataFrame({'DeviceId': pd.Series(dtype=str), 'hr': pd.Series(dtype='datetime64[us]')})
    if not mi.present(coordination) or not {'Pattern', 'CycleLength'} <= set(table_columns(coordination)):
        return empty
    hours = mi._rollup(coordination, f"CAST(DeviceId AS VARCHAR) AS DeviceId, {mi.HOUR} AS hr, mode(Pattern ORDER BY Pattern) AS pat, "
                       "mode(CycleLength ORDER BY CycleLength) AS cyc", '1, 2', start, end, devices)
    if hours.empty:
        return empty
    hours = hours[(pd.to_numeric(hours['cyc']).fillna(0) > 0) & ~pd.to_numeric(hours['pat']).isin(FREE_PATTERNS)]
    return hours[['DeviceId', 'hr']].assign(hr=pd.to_datetime(hours['hr']).astype('datetime64[us]'))


def _on_coordinated_phases(rows: pd.DataFrame, coordination, start, end, devices) -> pd.DataFrame:
    """The rows (DeviceId, Phase) of the phases each signal coordinates in any of its patterns, 2 and 6 where it logs none."""
    named = mi.coordinated_phases(coordination, start, end, devices)
    keys = set(zip(named['DeviceId'], named['Phase']))
    logged = set(named['DeviceId'])
    return rows[[(device, int(phase)) in keys if device in logged else int(phase) in mi.USUAL_COORDINATED
                 for device, phase in zip(rows['DeviceId'].astype(str), rows['Phase'])]]


def _daily_platoon(platoon_ratio, start, end, faults, devices, coordination=None) -> pd.DataFrame:
    """Each coordinated phase's daily platoon ratio from its coordinated hours only (none without coordination), from
    PLATOON_FROM."""
    start = max(pd.Timestamp(start), PLATOON_FROM)
    if start >= pd.Timestamp(end):
        return pd.DataFrame()
    hours = _on_coordinated_phases(mi.hourly_platoon(platoon_ratio, start, end, devices), coordination, start, end, devices)
    coordinated = _coordinated_hours(coordination, start, end, devices)
    if hours.empty or coordinated.empty:
        return pd.DataFrame()
    con = mi.connect()
    try:
        con.register('h_all', hours.assign(hr=pd.to_datetime(hours['hr']).astype('datetime64[us]')))
        con.register('k', coordinated)
        con.register('faults', faults if faults is not None else mi.fault_spans())
        return con.execute(f"""
            WITH h AS (SELECT h_all.* FROM h_all SEMI JOIN k USING (DeviceId, hr)),
            x AS (SELECT h.*, CAST(h.hr AS DATE) AS Date, {mi.masked_sql('h', mi.ADVANCE)} AS bad FROM h)
            SELECT DeviceId, Phase, Date,
                   -(sum(gre) / sum(arr) / (sum(gs) / (sum(bins) * {mi.BIN_SECONDS}.0))) AS "{PLATOON_FALL_COLUMN}",
                   sum(arr) AS Volume
            FROM x GROUP BY ALL HAVING NOT bool_or(bad) AND sum(arr) > 0 AND sum(gs) > 0
        """).df()
    finally:
        con.close()


def _trend_kind(day) -> str:
    return WEEKEND if pd.Timestamp(day).day_of_week >= 5 else WEEKDAY


def trend_alerts(kind: str, table, report_day, faults: Optional[pd.DataFrame] = None, thresholds: Optional[dict] = None,
                 history_days: int = TREND_HISTORY_DAYS, recency_days: int = 0, devices: Optional[list] = None,
                 check_days: int = 1, coordination=None, weeks=mi.HOLIDAY_WEEKS) -> pd.DataFrame:
    """Phases whose split failures rose (kind SPLIT_FAIL_TREND, table split_failures) or whose platoon ratio fell (kind
    PLATOON_TREND, table platoon_ratio) on one of the judged days (check_days, or recency_days + 1, ending on report_day),
    on their latest such day: ALERT_COLUMNS, Value the day's value (one day) or the recent days' average (several days),
    Usual the earlier days' average. Quietly empty without the table or until a phase has enough earlier days of the kind.
    coordination: coordination_agg (Pattern, CycleLength); the platoon ratio is judged in coordinated hours only, from
    PLATOON_FROM, and not at all without it."""
    if report_day is None or not mi.present(table):
        return _empty()
    report = pd.Timestamp(report_day).normalize()
    judged = [d for d in judged_days(report, max(int(check_days), int(recency_days) + 1))
              if not mi.in_holiday_weeks(d, weeks) and d.date() not in mi.holidays(d, d)]
    if not judged:
        return _empty()
    start, end = judged[0] - pd.Timedelta(days=history_days - 1), report + pd.Timedelta(days=1)
    split = kind == SPLIT_FAIL_TREND
    limits = {**(SPLIT_FAIL_TREND_DEFAULTS if split else PLATOON_TREND_DEFAULTS), **(thresholds or {})}
    daily = (_daily_split_failures(table, start, end, faults, devices) if split
             else _daily_platoon(table, start, end, faults, devices, coordination))
    if daily.empty:
        return _empty()
    column = SPLIT_FAIL_COLUMN if split else PLATOON_FALL_COLUMN
    off = set(mi.days_left_out(start, end, weeks))
    daily = daily.assign(Date=pd.to_datetime(daily['Date']).astype('datetime64[us]'), Phase=daily['Phase'].astype(int),
                         DeviceId=daily['DeviceId'].astype(str))
    daily = daily[(daily['Volume'] >= limits['min_volume']) & ~daily['Date'].dt.date.isin(off)]
    if daily.empty:
        return _empty()
    # Larger is worse: the split failure share, or the platoon ratio negated.
    daily = daily.assign(v=daily[column].astype(float), kind=daily['Date'].map(_trend_kind))
    targets = pd.DataFrame({'Date': pd.to_datetime(judged).astype('datetime64[us]'), 'kind': [_trend_kind(d) for d in judged],
                            'recent': [TREND_RECENT_DAYS[_trend_kind(d)] for d in judged],
                            'min_base': [TREND_MIN_BASELINE_DAYS[_trend_kind(d)] for d in judged]})
    con = mi.connect()
    try:
        con.register('d', daily[['DeviceId', 'Phase', 'Date', 'v', 'kind']])
        con.register('j', targets)
        scored = con.execute(f"""
            WITH t AS (SELECT d.DeviceId, d.Phase, d.Date, d.v AS dv, d.kind, j.recent, j.min_base FROM d JOIN j USING (Date, kind)),
            o AS (
                SELECT t.*, o.v, row_number() OVER (w ORDER BY o.Date DESC) AS rn, lag(o.v) OVER (w ORDER BY o.Date) AS pv
                FROM t JOIN d o ON o.DeviceId = t.DeviceId AND o.Phase = t.Phase AND o.kind = t.kind
                 AND o.Date <= t.Date AND o.Date > t.Date - INTERVAL {int(history_days)} DAY
                WINDOW w AS (PARTITION BY t.DeviceId, t.Phase, t.Date)
            ), s AS (
                SELECT DeviceId, Phase, Date, any_value(dv) AS dv, any_value(recent) AS recent, any_value(min_base) AS min_base,
                       avg(v) FILTER (WHERE rn <= recent) AS rm, count(*) FILTER (WHERE rn <= recent) AS nr,
                       min(v) FILTER (WHERE rn <= recent) AS rmin,
                       avg(v) FILTER (WHERE rn > recent) AS bm, count(*) FILTER (WHERE rn > recent) AS nb,
                       -- the day-to-day spread from one earlier day to the next (a steady climb does not widen it)
                       sqrt(sum((v - pv) * (v - pv)) FILTER (WHERE rn > recent AND pv IS NOT NULL)
                            / (2 * greatest(count(*) FILTER (WHERE rn > recent AND pv IS NOT NULL), 1))) AS bs
                FROM o GROUP BY DeviceId, Phase, Date
            )
            SELECT * FROM s WHERE nb >= min_base AND nr = recent
        """).df()
    finally:
        con.close()
    if scored.empty:
        return _empty()
    z, rise, jump = limits['zscore'], limits['rise'], limits['jump']
    sd = np.maximum(scored['bs'].fillna(0).to_numpy(float), rise / z)
    up_day, up_recent = scored['dv'] - scored['bm'], scored['rm'] - scored['bm']
    # jump None: no one-day rule, only a rise that lasted the recent days
    one_day = (up_day >= jump) & (up_day / sd >= z) if jump is not None else pd.Series(False, index=scored.index)
    # the judged day carries the rise and every recent day half of it: a lasting change (a steady climb too), not one
    # big day lifting the average
    several = ((up_recent >= rise) & (up_recent / (sd * np.sqrt(1.0 / scored['nr'] + 1.0 / scored['nb'])) >= z)
               & (up_day >= rise) & (scored['rmin'] - scored['bm'] >= rise / 2))
    hits = scored.assign(one_day=one_day)[one_day | several]
    if not split:   # a ratio still at random arrivals or better is no problem to tell
        hits = hits[-np.where(hits['one_day'], hits['dv'], hits['rm']) < PLATOON_RANDOM]
    if hits.empty:
        return _empty()
    sign = 1.0 if split else -1.0
    texts, values = [], []
    for row in hits.itertuples():
        days_kind, usual = _trend_kind(row.Date), sign * row.bm
        before = (f"against {100 * usual:.0f} % on the {int(row.nb)} {days_kind} before" if split
                  else f"against {usual:.2f} on the {int(row.nb)} {days_kind} before")
        note = '' if split else ' (1.0 is traffic arriving at random; lower, more of it arrives on red)'
        if row.one_day:
            value = sign * row.dv
            texts.append(f"Phase {int(row.Phase)} left a queue on {100 * value:.0f} % of cycles, {before}." if split else
                         f"Phase {int(row.Phase)} platoon ratio fell to {value:.2f}, {before}{note}.")
        else:
            value = sign * row.rm
            texts.append(f"Phase {int(row.Phase)} left a queue on {100 * value:.0f} % of cycles over its last {int(row.nr)} "
                         f"{days_kind} ({100 * sign * row.dv:.0f} % on the last), {before}." if split else
                         f"Phase {int(row.Phase)} platoon ratio averaged {value:.2f} over its last {int(row.nr)} {days_kind} "
                         f"({sign * row.dv:.2f} on the last), {before}{note}.")
        values.append(value)
    out = pd.DataFrame({'DeviceId': hits['DeviceId'].astype(str).values, 'Date': pd.to_datetime(hits['Date']).values,
                        'Phase': hits['Phase'].astype(int).values, 'Text': texts, 'Hours': [[] for _ in texts],
                        'Value': values, 'Usual': (sign * hits['bm']).values})
    return _latest_per_phase([out[ALERT_COLUMNS]], report)


# ======================================================================================================================
# Lasting rise in split failures (changepoint)
# ======================================================================================================================

def _change_lag_days() -> int:
    """Days from a change to the run that tells it: the week after it must be in (half the window) and the change must
    sit CHANGE_MIN_SEPARATION_DAYS - 1 days inside the last day that can be scored, so a later day cannot still take
    its place (at the edge a step on 11-18 first shows on 11-16, then 11-17)."""
    return CHANGE_WINDOW_DAYS // 2 + CHANGE_MIN_SEPARATION_DAYS - 1


def _change_days(report_day, check_days, weeks=mi.HOLIDAY_WEEKS) -> tuple:
    """({change day: the judged day that tells it}, start, end of the days to read): a week more than the week before, so
    a holiday or a missing day at the start does not leave the change unscored. Nothing is told in the holiday weeks."""
    lag, half = _change_lag_days(), CHANGE_WINDOW_DAYS // 2
    judged = judged_days(report_day, check_days)
    changes = {d - pd.Timedelta(days=lag): d for d in judged if not mi.in_holiday_weeks(d, weeks)}
    return changes, judged[0] - pd.Timedelta(days=lag) - pd.Timedelta(days=half + 7), pd.Timestamp(report_day).normalize() + pd.Timedelta(days=1)


# A lasting change is still on (hide_resolved_issues) when the latest day of data is at least this share of the way from the
# week before to the week after.
STILL_SHARE = 0.5


def _still_changed(found: pd.DataFrame, daily: pd.DataFrame, groups: list) -> pd.DataFrame:
    """found without the changes that are over: those whose latest day of data (daily: groups, Date, v) is back nearer the
    week before than the week after. A group with no later day than the week after keeps its change."""
    if found.empty:
        return found
    latest = daily.sort_values('Date').groupby(groups, as_index=False).last()[groups + ['v']].rename(columns={'v': '_last'})
    rows = found.merge(latest, on=groups, how='left')
    step = rows['avg_after'] - rows['avg_before']
    keep = rows['_last'].isna() | (step == 0) | ((rows['_last'] - rows['avg_before']) / step >= STILL_SHARE)
    return rows[keep.to_numpy()].drop(columns=['_last']).reset_index(drop=True)


def _lasting_changes(daily: pd.DataFrame, groups: list, changes: dict, threshold: float, worse) -> pd.DataFrame:
    """traffic_anomaly.changepoint on daily (groups, Date, v; holidays already out): the changes on the days of `changes`
    whose week after both on average and on its middle day is worse than the week before (worse(before, after) on the
    averages and on the middle days: one big day in a noisy phase lifts the week's average and its spread, not its
    middle; 04007 phase 5, 54 % on 11-21 alone). Columns groups, Date, avg_before, avg_after."""
    from traffic_anomaly import changepoint
    if daily.empty:
        return pd.DataFrame()
    found = changepoint(daily[groups + ['Date', 'v']], 'Date', 'v', groups, rolling_window_days=CHANGE_WINDOW_DAYS,
                        robust=False, score_threshold=threshold, min_separation_days=CHANGE_MIN_SEPARATION_DAYS,
                        min_samples=CHANGE_MIN_DAYS, recent_days_for_validation=CHANGE_HOLD_DAYS)
    found = found.assign(Date=pd.to_datetime(found['Date']).dt.normalize())
    found = found[found['Date'].isin(list(changes))]
    found = found[[bool(worse(b, a)) for b, a in zip(found['avg_before'], found['avg_after'])]]
    if found.empty:
        return found
    week = pd.Timedelta(days=CHANGE_WINDOW_DAYS // 2)
    days = daily.merge(found[groups].drop_duplicates(), on=groups)

    def middle_worse(r) -> bool:
        x = days
        for g in groups:
            x = x[x[g] == getattr(r, g)]
        before = x.loc[(x['Date'] >= r.Date - week) & (x['Date'] < r.Date), 'v'].median()
        after = x.loc[(x['Date'] >= r.Date) & (x['Date'] < r.Date + week), 'v'].median()
        return bool(worse(before, after))
    return found[[middle_worse(r) for r in found.itertuples()]].reset_index(drop=True)


def split_failure_change_alerts(split_failures, report_day, faults: Optional[pd.DataFrame] = None,
                                devices: Optional[list] = None, check_days: int = 1, still_on: bool = False,
                                weeks=mi.HOLIDAY_WEEKS) -> pd.DataFrame:
    """Phases whose share of failed cycles stepped up and stayed up (traffic_anomaly.changepoint on one value per phase
    and day): ALERT_COLUMNS, Date the judged day that tells it, Value the share in the week after the change and Usual
    the week before. A change on day D is told on D + _change_lag_days(). Each day's value leaves out the hours a stop-bar
    zone of the phase faulted (the day counts when half or more of its cycles are left), holidays, days under
    CHANGE_MIN_CYCLES cycles and days its zones fail overnight (TREND_NIGHT_SPLIT_FAIL_SHARE)."""
    if report_day is None or not mi.present(split_failures):
        return _empty()
    changes, start, end = _change_days(report_day, check_days, weeks)
    if not changes:
        return _empty()
    hours = mi.hourly_split_failures(split_failures, start, end, devices)
    if hours.empty:
        return _empty()
    con = mi.connect()
    try:
        con.register('h', hours)
        con.register('faults', faults if faults is not None else mi.fault_spans())
        daily = con.execute(f"""
            WITH x AS (SELECT h.*, CAST(h.hr AS DATE) AS Date, {mi.masked_sql('h', mi.STOP_BAR)} AS bad FROM h),
            night AS (SELECT DeviceId, Phase, Date FROM x WHERE hour(hr) < 5 GROUP BY ALL
                      HAVING sum(cycles) >= {TREND_NIGHT_MIN_CYCLES} AND sum(sf) >= {TREND_NIGHT_SPLIT_FAIL_SHARE} * sum(cycles))
            SELECT DeviceId, Phase, CAST(Date AS TIMESTAMP) AS Date,
                   sum(sf) FILTER (WHERE NOT bad) / sum(cycles) FILTER (WHERE NOT bad) AS v
            FROM x ANTI JOIN night USING (DeviceId, Phase, Date)
            GROUP BY ALL
            HAVING sum(cycles) FILTER (WHERE NOT bad) >= greatest({CHANGE_MIN_CYCLES}, 0.5 * sum(cycles))
        """).df()
    finally:
        con.close()
    off = set(mi.days_left_out(start, end, weeks))
    daily = daily.assign(DeviceId=daily['DeviceId'].astype(str), Phase=daily['Phase'].astype(int),
                         Date=pd.to_datetime(daily['Date']).astype('datetime64[us]'))
    daily = daily[~daily['Date'].dt.date.isin(off)]
    if daily.empty:
        return _empty()
    found = _lasting_changes(daily, ['DeviceId', 'Phase'], changes, CHANGE_SCORE_THRESHOLD,
                             lambda before, after: after - before >= CHANGE_MIN_RISE)
    if still_on:
        found = _still_changed(found, daily, ['DeviceId', 'Phase'])
    if found.empty:
        return _empty()
    out = pd.DataFrame({
        'DeviceId': found['DeviceId'].astype(str).values, 'Date': [changes[d] for d in found['Date']],
        'Phase': found['Phase'].astype(int).values,
        'Text': [f"Phase {int(r.Phase)} has left a queue on {100 * r.avg_after:.0f} % of cycles since {_day_label(r.Date)}, "
                 f"against {100 * r.avg_before:.0f} % in the week before, and it held for the week after." for r in found.itertuples()],
        'Hours': [[] for _ in range(len(found))], 'Value': found['avg_after'].values, 'Usual': found['avg_before'].values})
    return _latest_per_phase([out[ALERT_COLUMNS]], report_day)


def delay_change_alerts(approach_delay, arrival_on_green, report_day, faults: Optional[pd.DataFrame] = None,
                        devices: Optional[list] = None, check_days: int = 1, still_on: bool = False,
                        weeks=mi.HOLIDAY_WEEKS) -> pd.DataFrame:
    """Phases whose delay per vehicle stepped up in a period of the day (DELAY_CHANGE_PERIODS) and stayed up, as
    split_failure_change_alerts: one value per phase, period and day (hours an advance zone of the phase faulted left
    out, the rest kept; the period counts with DELAY_CHANGE_MIN_VEHICLES and half its vehicles left), holidays out,
    changepoint score over DELAY_CHANGE_SCORE_THRESHOLD, the week after DELAY_CHANGE_MIN_RISE_SECONDS and
    DELAY_CHANGE_MIN_RISE_SHARE over the week before (average and middle day). One row per phase, its biggest rise; Hours
    the hours of every period that rose. Told _change_lag_days() after the change. Study of 2026-11-30: found 08075,
    2C007 and 11020 (real), not 01050 (one afternoon); 10 signals in 7 days of changes, the 5 reviewed all real."""
    if report_day is None or not (mi.present(approach_delay) and mi.present(arrival_on_green)):
        return _empty()
    changes, start, end = _change_days(report_day, check_days, weeks)
    if not changes:
        return _empty()
    hours = mi.hourly_delay(approach_delay, arrival_on_green, start, end, devices)
    if hours.empty:
        return _empty()
    period = ' '.join(f"WHEN hour(h.hr) < {b} THEN {k}" for k, (_, b) in enumerate(DELAY_CHANGE_PERIODS))
    con = mi.connect()
    try:
        con.register('h', hours)
        con.register('faults', faults if faults is not None else mi.fault_spans())
        daily = con.execute(f"""
            WITH x AS (SELECT h.*, CAST(h.hr AS DATE) AS Date, CASE {period} END AS Period,
                              {mi.masked_sql('h', mi.ADVANCE)} AS bad FROM h)
            SELECT DeviceId, Phase, Period, CAST(Date AS TIMESTAMP) AS Date,
                   sum(dsum) FILTER (WHERE NOT bad) / sum(veh) FILTER (WHERE NOT bad) AS v
            FROM x GROUP BY ALL
            HAVING sum(veh) FILTER (WHERE NOT bad) >= greatest({DELAY_CHANGE_MIN_VEHICLES}, 0.5 * sum(veh))
        """).df()
    finally:
        con.close()
    off = set(mi.days_left_out(start, end, weeks))
    daily = daily.assign(DeviceId=daily['DeviceId'].astype(str), Phase=daily['Phase'].astype(int),
                         Period=daily['Period'].astype(int), Date=pd.to_datetime(daily['Date']).astype('datetime64[us]'))
    daily = daily[~daily['Date'].dt.date.isin(off)]
    found = _lasting_changes(daily, ['DeviceId', 'Phase', 'Period'], changes, DELAY_CHANGE_SCORE_THRESHOLD,
                             lambda b, a: a - b >= DELAY_CHANGE_MIN_RISE_SECONDS and a - b >= DELAY_CHANGE_MIN_RISE_SHARE * b)
    if still_on:
        found = _still_changed(found, daily, ['DeviceId', 'Phase', 'Period'])
    if found.empty:
        return _empty()
    found = found.assign(rise=found['avg_after'] - found['avg_before'])
    rows = []
    for (device, phase), g in found.groupby(['DeviceId', 'Phase']):
        top = g.sort_values('rise').iloc[-1]
        first, last = DELAY_CHANGE_PERIODS[int(top.Period)]
        hours_of = sorted(h for p in g['Period'] for h in range(*DELAY_CHANGE_PERIODS[int(p)]))
        others = [_hour_spans(range(*DELAY_CHANGE_PERIODS[int(p)])) for p in sorted(g['Period']) if p != top.Period]
        text = (f"Delay per vehicle on phase {int(phase)} has been {top.avg_after:.0f} s from {first}:00 to {last}:00 since "
                f"{_day_label(top.Date)}, against {top.avg_before:.0f} s in the week before, and it held for the week after.")
        if others:
            text += f" It rose in {' and '.join(others)} too."
        rows.append({'DeviceId': str(device), 'Date': changes[top.Date], 'Phase': int(phase), 'Text': text,
                     'Hours': hours_of, 'Value': top.avg_after, 'Usual': top.avg_before})
    return _latest_per_phase([pd.DataFrame(rows)[ALERT_COLUMNS]], report_day)


def platoon_change_alerts(platoon_ratio, report_day, faults: Optional[pd.DataFrame] = None, coordination=None,
                          devices: Optional[list] = None, check_days: int = 1, still_on: bool = False,
                          weeks=mi.HOLIDAY_WEEKS) -> pd.DataFrame:
    """Phases whose platoon ratio fell and stayed down, as split_failure_change_alerts: one value per phase and day from
    its coordinated hours only (coordination_agg; none without it) from PLATOON_FROM, hours an advance zone faulted left
    out, the day counting with PLATOON_CHANGE_MIN_HOURS such hours and PLATOON_CHANGE_MIN_ARRIVALS arrivals (a signal
    coordinated an hour or two a day, or only on weekdays, gives no weekend values and little noise); holidays out; the
    week after PLATOON_CHANGE_MIN_FALL under the week before (average and middle day). Only a fall: more traffic
    arriving on green is not a problem to tell. Quiet until a week before and a week after PLATOON_FROM exist."""
    if report_day is None or not mi.present(platoon_ratio):
        return _empty()
    changes, start, end = _change_days(report_day, check_days, weeks)
    if not changes:
        return _empty()
    start = max(start, PLATOON_FROM)
    if start >= end:
        return _empty()
    hours = _on_coordinated_phases(mi.hourly_platoon(platoon_ratio, start, end, devices), coordination, start, end, devices)
    coordinated = _coordinated_hours(coordination, start, end, devices)
    if hours.empty or coordinated.empty:
        return _empty()
    con = mi.connect()
    try:
        con.register('h_all', hours.assign(hr=pd.to_datetime(hours['hr']).astype('datetime64[us]')))
        con.register('k', coordinated)
        con.register('faults', faults if faults is not None else mi.fault_spans())
        daily = con.execute(f"""
            WITH h AS (SELECT h_all.* FROM h_all SEMI JOIN k USING (DeviceId, hr) WHERE h_all.gs > 0),
            x AS (SELECT h.*, CAST(h.hr AS DATE) AS Date FROM h WHERE NOT {mi.masked_sql('h', mi.ADVANCE)})
            SELECT DeviceId, Phase, CAST(Date AS TIMESTAMP) AS Date,
                   sum(gre) / sum(arr) / (sum(gs) / (sum(bins) * {mi.BIN_SECONDS}.0)) AS v
            FROM x GROUP BY ALL
            HAVING count(*) >= {PLATOON_CHANGE_MIN_HOURS} AND sum(arr) >= {PLATOON_CHANGE_MIN_ARRIVALS}
        """).df()
    finally:
        con.close()
    off = set(mi.days_left_out(start, end, weeks))
    daily = daily.assign(DeviceId=daily['DeviceId'].astype(str), Phase=daily['Phase'].astype(int),
                         Date=pd.to_datetime(daily['Date']).astype('datetime64[us]'))
    daily = daily[~daily['Date'].dt.date.isin(off) & daily['v'].notna()]
    found = _lasting_changes(daily, ['DeviceId', 'Phase'], changes, PLATOON_CHANGE_SCORE_THRESHOLD,
                             lambda b, a: (b - a >= PLATOON_CHANGE_MIN_FALL) & (a < PLATOON_RANDOM))
    if still_on:
        found = _still_changed(found, daily, ['DeviceId', 'Phase'])
    if found.empty:
        return _empty()
    out = pd.DataFrame({
        'DeviceId': found['DeviceId'].astype(str).values, 'Date': [changes[d] for d in found['Date']],
        'Phase': found['Phase'].astype(int).values,
        'Text': [f"Phase {int(r.Phase)} platoon ratio has been {r.avg_after:.2f} in coordinated hours since "
                 f"{_day_label(r.Date)}, against {r.avg_before:.2f} in the week before, and it held for the week after "
                 f"(1.0 is traffic arriving at random; lower, more of it arrives on red)." for r in found.itertuples()],
        'Hours': [[] for _ in range(len(found))], 'Value': found['avg_after'].values, 'Usual': found['avg_before'].values})
    return _latest_per_phase([out[ALERT_COLUMNS]], report_day)


def long_wait_alerts(phase_wait, report_day, devices: Optional[list] = None, check_days: int = 1,
                     min_per_day: int = LONG_WAIT_MIN_PER_DAY) -> pd.DataFrame:
    """Signals with min_per_day long waits or more on a judged day (judged_days), all phases together: one row per phase
    that had one, on the signal's latest such day; Value is the phase's long waits that day. Quiet without TotalLongWaits
    (atspm before long waits)."""
    if report_day is None or not mi.present(phase_wait) or 'TotalLongWaits' not in table_columns(phase_wait):
        return _empty()
    days = judged_days(report_day, check_days)
    con = mi.connect()
    try:
        con.register('w', phase_wait)
        found = con.execute("""
            WITH d AS (
                SELECT CAST(DeviceId AS VARCHAR) AS DeviceId, CAST(Phase AS INTEGER) AS Phase,
                       CAST(CAST(TimeStamp AS TIMESTAMP) AS DATE) AS Date, SUM(COALESCE(TotalLongWaits, 0)) AS n
                FROM w WHERE CAST(TimeStamp AS TIMESTAMP) >= ? AND CAST(TimeStamp AS TIMESTAMP) < ?
                GROUP BY ALL HAVING SUM(COALESCE(TotalLongWaits, 0)) > 0
            )
            SELECT *, SUM(n) OVER (PARTITION BY DeviceId, Date) AS total FROM d
        """, [days[0].to_pydatetime(), (days[-1] + pd.Timedelta(days=1)).to_pydatetime()]).df()
    finally:
        con.close()
    if devices is not None:
        found = found[found['DeviceId'].isin([str(d) for d in devices])]
    found = found[found['total'] >= min_per_day]
    if found.empty:
        return _empty()
    found = found.assign(Date=pd.to_datetime(found['Date']).astype('datetime64[us]'))
    found = found[found['Date'] == found.groupby('DeviceId')['Date'].transform('max')]
    out = pd.DataFrame({
        'DeviceId': found['DeviceId'].values, 'Date': found['Date'].values, 'Phase': found['Phase'].astype(int).values,
        'Text': [f"Phase {int(r.Phase)} waited over 1.5 times the cycle length {int(r.n)} {'time' if r.n == 1 else 'times'} "
                 f"({int(r.total)} at the signal that day)." for r in found.itertuples()],
        'Hours': [[] for _ in range(len(found))], 'Value': found['n'].astype(float).values, 'Usual': None})
    return _latest_per_phase([out[ALERT_COLUMNS]], report_day)


# ======================================================================================================================
# Tables
# ======================================================================================================================

def prepare_measure_table(alerts: Optional[pd.DataFrame], signals_df: Optional[pd.DataFrame], region=None,
                          max_rows: int = 10) -> tuple:
    """(table rows, total) of one report's alerts of one of these checks: Signal, Phase and What Happened, by signal name,
    with the Ongoing date for held-back repeats."""
    from .table_generation import _add_ongoing_column
    if alerts is None or alerts.empty or signals_df is None:
        return pd.DataFrame(), 0
    info = signals_df.assign(DeviceId=signals_df['DeviceId'].astype(str))[['DeviceId', 'Name', 'Region']].drop_duplicates('DeviceId')
    rows = alerts.assign(DeviceId=alerts['DeviceId'].astype(str)).merge(info, on='DeviceId', how='inner')
    if region and region != 'All Regions':
        rows = rows[rows['Region'] == region]
    if rows.empty:
        return pd.DataFrame(), 0
    total = len(rows)
    rows = rows.sort_values(['Name', 'Phase']).head(max_rows if max_rows > 0 else len(rows))
    rows = rows.assign(Signal=rows['Name'], Phase=rows['Phase'].astype(int), **{'What Happened': rows['Text']})
    rows, columns = _add_ongoing_column(rows, ['Signal', 'Phase', 'What Happened'])
    return rows[columns].reset_index(drop=True), total
