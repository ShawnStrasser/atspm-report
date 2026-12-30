"""Vehicle detectors that died and left their phase on max recall or unserved, carried past the health check's window.

atspm-detector judges only detectors with events in its window (its dets step: 81 / 82 events), so a detector that logs
nothing for the whole 3 days has no finding and its alert stops. That is right for one taken out on purpose. A dead
detector whose phase then ran to its limit every time (max recall: the controller's fail-safe, or a call held ON) or was
no longer served is a fault still going on (user, 2026-12-10), so it gets a finding of its own here:

- atspm-detector did not judge it this run, and it has counted nothing since before the window;
- it alerted as a fault on or after the day of its last count, before the report day: the alert for this death. With
  carry_unalerted_dead_detectors (need_alert=False) one that never did is carried too, if it counted MIN_DAILY_COUNTS or
  more on an average day it counted: one that dies between two reports' windows is never judged (2B552, 2026-11-13);
- it has not been told as a lane closure around or since its last count: a detector quiet since its lane closed is not a dead
  one (01001, 2026-12-22 to 12/24). A closure it counted after, more than a health window later, is over;
- on the report day its phase either ran to max out or force off on MAX_RECALL_SHARE or more of its greens, against at most
  NORMAL_SHARE_LIMIT on its normal days, or got LOST_RATIO or less of its normal greens.

Normal days: the NORMAL_DAYS days before the day of the detector's last count (what the phase did just before, not
during an older fault: 2B356 Ph6 ran to its limit until 11/9, its detectors died 11/28), the same day type as the report
day when MIN_NORMAL_DAYS of them have the report day's clock bins (MIN_NORMAL_COVER), else any day type. The greens
of a holiday or the day before are compared with weekend days and holidays only, or not at all (see detector_triage). Without
MIN_NORMAL_DAYS normal days a detector is not carried: nothing shows that its death changed the phase.

The finding is 'silent' (Confidence 1.0) from the last count to the signal's data end: its minutes go to the running
totals like any finding's, so it alerts and the fault days stay in the minutes history. Its Tier comes from the rule, not
the detector triage, whose normal days fall inside so long a fault (carry_tiers): service lost for a phase no longer served,
harm to other phases for one running to its limit (the time it holds is the others' wait).
"""

import json

import duckdb
import pandas as pd

from .atspm_detector_health import FAULT_ISSUE, FINDING_COLUMNS, VEHICLE
from .detector_triage import KIND_ORDER, OTHER_PHASES, RANK_COLUMNS, SERVICE_LOST, TIER_ORDER
from .duckdb_utils import TableLike, to_pandas
from .measure_inputs import holidays

MAX_RECALL_SHARE = 0.9
NORMAL_SHARE_LIMIT = 0.5
LOST_RATIO = 0.3
MIN_GREENS = 8
MIN_NORMAL_DAYS = 3
NORMAL_DAYS = 14
MIN_NORMAL_COVER = 0.8
MIN_DAY_BINS = 48
MIN_DAILY_COUNTS = 20
CARRY_COLUMNS = FINDING_COLUMNS + ['Phase', 'Tier', 'ImpactText']
LANE_CLOSURE = 'lane_closure'
LIMIT_MEASURES = ('MaxOut', 'ForceOff')
GREEN_MEASURES = ('GapOut', 'MaxOut', 'ForceOff')


def _day_words(ts) -> str:
    return f"{ts:%a} {ts.month}/{ts.day}"


def _sql_in(values) -> str:
    return '(' + ', '.join(f"'{value}'" for value in values) + ')'


def carried_dead_detectors(past_alerts: pd.DataFrame, judged: pd.DataFrame, info: pd.DataFrame, terminations: TableLike,
                           has_data: TableLike, last_counts: pd.DataFrame, report_day, window_days: int = 3,
                           need_alert: bool = True, holidays_as_weekends: bool = True,
                           skip_lane_closures: bool = True) -> pd.DataFrame:
    """Findings for the dead detectors to carry (CARRY_COLUMNS: FINDING_COLUMNS, then Phase, Tier, ImpactText). `past_alerts`: the health check's alert history
    (DeviceId, DetectorType, Detector, Issue, Date); `judged`: atspm-detector's status table of this run; `info`:
    detector_info(); `last_counts`: DeviceId, Detector, LastCount (end of the last 15-minute bin with a count) and
    DailyCount (average count of the days it counted; read only with need_alert=False, which also carries detectors
    that never alerted). `skip_lane_closures`: leave out a detector told as a lane closure with no count since."""
    empty = pd.DataFrame(columns=CARRY_COLUMNS)
    no_past = past_alerts is None or past_alerts.empty
    if (no_past and need_alert) or info is None or info.empty:
        return empty
    day = pd.Timestamp(report_day).normalize()
    window_start = day - pd.Timedelta(days=window_days - 1)
    keys = ['DeviceId', 'Detector']

    past = pd.DataFrame(columns=keys + ['Issue', 'Date']) if no_past else past_alerts.copy()
    past['Date'] = pd.to_datetime(past['Date']).dt.normalize()
    kind = past['DetectorType'] if 'DetectorType' in past else VEHICLE
    past = past[(kind == VEHICLE) & (past['Date'] < day)]
    # The latest closure, whatever was told after it: with no count since, a later fault row is what the closure left behind.
    closed = past[past['Issue'] == LANE_CLOSURE]
    closed = (closed[keys].astype({'DeviceId': str}).astype({'Detector': int}).assign(Closed=closed['Date'].values)
              .groupby(keys, as_index=False)['Closed'].max())
    past = past[past['Issue'] == FAULT_ISSUE]
    alerted = (past[keys].astype({'DeviceId': str}).astype({'Detector': int}).assign(Alerted=past['Date'].values)
               .groupby(keys, as_index=False)['Alerted'].max())
    last = last_counts[keys + ['LastCount'] + ([] if need_alert else ['DailyCount'])].astype({'DeviceId': str}).astype({'Detector': int})
    candidates = last.merge(alerted, on=keys, how='inner' if need_alert else 'left').sort_values(keys, ignore_index=True)
    seen = judged[judged['DetectorType'] == VEHICLE][keys].astype({'DeviceId': str}).astype({'Detector': int})
    candidates = candidates.merge(seen.drop_duplicates().assign(_j=True), on=keys, how='left')
    candidates = candidates[candidates['_j'].isna()].drop(columns='_j')
    candidates = candidates.merge(
        info[['DeviceId', 'Detector', 'Phase', 'Function']].astype({'DeviceId': str}), on=keys)
    candidates['LastDay'] = pd.to_datetime(candidates['LastCount']).dt.normalize()
    if skip_lane_closures and not closed.empty:
        candidates = candidates.merge(closed, on=keys, how='left')
        in_closure = candidates['Closed'] >= candidates['LastDay'] - pd.Timedelta(days=window_days)
        candidates = candidates[~in_closure].drop(columns='Closed')
    told = candidates['Alerted'] >= candidates['LastDay']
    if not need_alert:
        told |= candidates['DailyCount'] >= MIN_DAILY_COUNTS
    candidates = candidates[(pd.to_datetime(candidates['LastCount']) <= window_start) & candidates['Phase'].notna() & told]
    candidates = candidates.drop(columns=['Alerted', 'DailyCount'], errors='ignore')
    if candidates.empty:
        return empty
    candidates['Phase'] = candidates['Phase'].astype(int)

    con = duckdb.connect()
    try:
        con.register('cand', candidates)
        con.register('term_in', to_pandas(terminations))
        con.register('has_in', to_pandas(has_data))
        days_off = set(holidays(candidates['LastDay'].min() - pd.Timedelta(days=NORMAL_DAYS), day + pd.Timedelta(days=1))
                       if holidays_as_weekends else ())
        holiday = bool({day.date(), (day + pd.Timedelta(days=1)).date()} & days_off) and day.isoweekday() < 6
        weekend = day.isoweekday() >= 6
        # alike: the days a holiday's greens are compared with.
        like = f"(isodow(hd.d) >= 6 OR CAST(hd.d AS VARCHAR) IN {_sql_in(sorted(days_off))})" if holiday else 'FALSE'
        rows = con.execute(f"""
          WITH devs AS (SELECT DISTINCT DeviceId FROM cand),
          bins AS (SELECT DISTINCT CAST(DeviceId AS VARCHAR) AS DeviceId, CAST(TimeStamp AS TIME) AS clock
                   FROM has_in WHERE TimeStamp >= TIMESTAMP '{day}' AND TimeStamp < TIMESTAMP '{day + pd.Timedelta(days=1)}'
                     AND CAST(DeviceId AS VARCHAR) IN (SELECT DeviceId FROM devs)),
          nb AS (SELECT DeviceId, count(*) AS n FROM bins GROUP BY ALL),
          t AS (SELECT CAST(DeviceId AS VARCHAR) AS DeviceId, Phase::INT AS Phase, TimeStamp,
                       sum(Total) FILTER (PerformanceMeasure IN {GREEN_MEASURES}) AS greens,
                       sum(Total) FILTER (PerformanceMeasure IN {LIMIT_MEASURES}) AS limits
                FROM term_in WHERE CAST(DeviceId AS VARCHAR) IN (SELECT DeviceId FROM devs) GROUP BY ALL),
          tb AS (SELECT t.*, CAST(t.TimeStamp AS DATE) AS d FROM t JOIN bins b
                   ON b.DeviceId = t.DeviceId AND b.clock = CAST(t.TimeStamp AS TIME)),
          cp AS (SELECT DISTINCT DeviceId, Phase, LastDay FROM cand),
          today AS (SELECT cp.DeviceId, cp.Phase, cp.LastDay, coalesce(sum(tb.greens), 0) AS greens, coalesce(sum(tb.limits), 0) AS limits
                    FROM cp LEFT JOIN tb ON tb.DeviceId = cp.DeviceId AND tb.Phase = cp.Phase AND tb.d = DATE '{day.date()}'
                    GROUP BY ALL),
          hd AS (SELECT b.DeviceId, CAST(h.TimeStamp AS DATE) AS d, count(*) AS cover FROM has_in h
                 JOIN bins b ON b.DeviceId = CAST(h.DeviceId AS VARCHAR) AND b.clock = CAST(h.TimeStamp AS TIME)
                 GROUP BY ALL),
          nd AS (SELECT cp.DeviceId, cp.Phase, hd.d, (isodow(hd.d) >= 6) = {weekend} AS same, {like} AS alike,
                        coalesce(sum(tb.greens), 0) AS greens, coalesce(sum(tb.limits), 0) AS limits
                 FROM cp JOIN hd ON hd.DeviceId = cp.DeviceId AND hd.d < cp.LastDay
                   AND hd.d >= cp.LastDay - INTERVAL {NORMAL_DAYS} DAY
                 JOIN nb ON nb.DeviceId = cp.DeviceId AND hd.cover >= {MIN_NORMAL_COVER} * nb.n
                 LEFT JOIN tb ON tb.DeviceId = cp.DeviceId AND tb.Phase = cp.Phase AND tb.d = hd.d
                 GROUP BY ALL),
          pick AS (SELECT DeviceId, Phase, CASE WHEN count(*) FILTER (same) >= {MIN_NORMAL_DAYS} THEN TRUE ELSE NULL END AS only_same
                   FROM nd GROUP BY ALL HAVING count(*) >= {MIN_NORMAL_DAYS}),
          normal AS (SELECT nd.DeviceId, nd.Phase, median(nd.greens) AS n_greens,
                            median(nd.limits / nullif(nd.greens, 0)) AS n_share
                     FROM nd JOIN pick USING (DeviceId, Phase) WHERE pick.only_same IS NULL OR nd.same GROUP BY ALL),
          quiet AS (SELECT DeviceId, Phase, median(greens) AS h_greens FROM nd WHERE alike GROUP BY ALL HAVING count(*) >= {MIN_NORMAL_DAYS})
          SELECT today.DeviceId, today.Phase, nb.n AS bins, today.greens, today.limits, normal.n_greens, normal.n_share, quiet.h_greens
          FROM today JOIN nb USING (DeviceId) LEFT JOIN normal USING (DeviceId, Phase) LEFT JOIN quiet USING (DeviceId, Phase)""").df()
        rows['s_greens'] = rows['h_greens'] if holiday else rows['n_greens']
        ends = con.execute(f"""SELECT CAST(DeviceId AS VARCHAR) AS DeviceId, max(TimeStamp) + INTERVAL 15 MINUTE AS data_end
                               FROM has_in WHERE TimeStamp < TIMESTAMP '{day + pd.Timedelta(days=1)}'
                                 AND CAST(DeviceId AS VARCHAR) IN (SELECT DISTINCT DeviceId FROM cand) GROUP BY ALL""").df()
    finally:
        con.close()

    rows = rows[(rows['bins'] >= MIN_DAY_BINS) & rows['n_greens'].notna()]
    found = {}
    for row in rows.itertuples():
        share = row.limits / row.greens if row.greens else 0.0
        if (row.greens >= MIN_GREENS and share >= MAX_RECALL_SHARE and pd.notna(row.n_share)
                and row.n_share <= NORMAL_SHARE_LIMIT):
            found[(row.DeviceId, row.Phase)] = (OTHER_PHASES, f"Ph{row.Phase} ran to its max or force off on {row.limits:,.0f} "
                                                f"of {row.greens:,.0f} greens {_day_words(day)} (usually {row.n_share:.0%})")
        elif row.s_greens >= MIN_GREENS and row.greens <= LOST_RATIO * row.s_greens:
            found[(row.DeviceId, row.Phase)] = (SERVICE_LOST, f"Ph{row.Phase} got {row.greens:,.0f} greens {_day_words(day)} "
                                                f"(usually {row.s_greens:,.0f})")
    if not found:
        return empty
    data_end = dict(zip(ends['DeviceId'], pd.to_datetime(ends['data_end'])))
    out = []
    for row in candidates.itertuples():
        if (row.DeviceId, row.Phase) not in found:
            continue
        tier, phase_text = found[(row.DeviceId, row.Phase)]
        out.append({'DeviceId': row.DeviceId, 'DetectorType': VEHICLE, 'Detector': int(row.Detector),
                    'Start': pd.Timestamp(row.LastCount), 'End': min(data_end.get(row.DeviceId, day + pd.Timedelta(days=1)),
                                                                     day + pd.Timedelta(days=1)),
                    'Label': 'silent', 'Confidence': 1.0, 'Detail': 'no actuations',
                    'Phase': row.Phase, 'Tier': tier, 'ImpactText': phase_text})
    return pd.DataFrame(out, columns=CARRY_COLUMNS)


def carry_tiers(ranked: pd.DataFrame, carried: pd.DataFrame) -> pd.DataFrame:
    """rank_detectors() rows with each carried detector's Tier and ImpactText from the carry rule (its own phase measured;
    HurtPhases names that phase only when it lost service), re-sorted by tier, most urgent first. A carried detector the
    triage did not rank gets a row. Its Group stays, so detectors that died together are still told as one."""
    if carried is None or carried.empty:
        return ranked
    keys = ['DeviceId', 'DetectorType', 'Detector']
    ranked = (ranked if ranked is not None else pd.DataFrame(columns=RANK_COLUMNS)).copy()
    ranked = ranked.astype({column: object for column in ('Tier', 'ImpactText', 'HurtPhases', 'ImpactLines')})
    index = {key: position for position, key in enumerate(zip(ranked['DeviceId'].astype(str), ranked['DetectorType'],
                                                                ranked['Detector'].astype(int)))}
    added = []
    for row in carried.itertuples():
        # The phase's greens or max outs, so Signal Focus draws them (user, 2026-12-23: 01001's 0 greens had no chart).
        fact = {'text': row.ImpactText, 'chart': 'green' if row.Tier == SERVICE_LOST else 'max out', 'phases': [int(row.Phase)]}
        values = {'Tier': row.Tier, 'ImpactText': row.ImpactText, 'ImpactLines': json.dumps([fact]),
                  'HurtPhases': str(int(row.Phase)) if row.Tier == SERVICE_LOST else None,
                  'Lost': float('nan'), 'ExtraVehHoursPerDay': float('nan'), 'HarmProbability': float('nan')}
        position = index.get((str(row.DeviceId), row.DetectorType, int(row.Detector)))
        if position is None:
            added.append({**dict(zip(keys, (row.DeviceId, row.DetectorType, int(row.Detector)))), 'Phase': row.Phase,
                          'Kind': 'Silent', 'KindOrder': KIND_ORDER.get('Silent'), 'SignalWide': False, 'Coordinated': False,
                          'FaultHours': (row.End - row.Start).total_seconds() / 3600, **values})
        else:
            for column, value in values.items():
                ranked.at[ranked.index[position], column] = value
    if added:
        ranked = pd.concat([ranked.astype(object), pd.DataFrame(added, columns=RANK_COLUMNS).astype(object)], ignore_index=True)
    order = ranked['Tier'].map(TIER_ORDER).fillna(len(TIER_ORDER) + 1)
    return ranked.assign(_tier=order).sort_values('_tier', kind='stable').drop(columns='_tier')[RANK_COLUMNS].reset_index(drop=True)
