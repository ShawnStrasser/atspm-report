"""Checks on controller events (Indiana hi-res enumerations) from the raw events (controller_events), every signal in one
query. Each has its own switch, off by default; each tells the report day only, one row per signal (and preempt or TSP
number), with no history. The events of the LEAD_DAYS before the report day are read too, so what was on at midnight is
known.

* Manual control (manual_control_check_enabled; 178 on 1 / off 0, 179): each time manual control was on, how long, and the
  interval advances (179, leading edge 1) during it. A repeated state (a midnight re-log) is no change.
* Interval advance (interval_advance_check_enabled; 179, 178): interval advances while manual control was off (more than
  ADVANCE_SLACK_SECONDS outside any manual control).
* Stop time (stop_time_check_enabled; 180 on 1 / off 0): stop time on outside a preempt and outside flash or a power failure,
  where it is expected: a preempt call (102 to its 104, same number) with PREEMPT_CUSHION_SECONDS after it, a flash (173 not 2,
  Not Flash, to the next 173; or the 174 MMU or local flash bit set) or a power failure (182 to its 184), each with
  FLASH_CUSHION_SECONDS either side.
* Power failures (power_failure_check_enabled; 182 failure, 184 restored): told when there were POWER_MIN_FAILURES or more
  in the day, one lasting POWER_LONG_MINUTES or more, or the last one with nothing logged after it (no restore). A single
  short failure is the restart the 'Flash - Startup' alarm already tells. A 184 with no 182 before it, or a 182 followed by
  another 182, is a failure of unknown length.
* Preempt max presence (preempt_max_presence_check_enabled; 110, 102, 104): a preempt call the controller dropped at its max
  presence time, per preempt number, with the longest such call (its 102 to its 104).
* TSP not granted (tsp_not_granted_check_enabled; 112-115, 118): a TSP number with TSP_MIN_CHECK_INS or more check-ins (112)
  of which none got priority (113 early green, 114 extend green or 118 service, same number, from the check-in to its
  check-out 115 or TSP_OPEN_MINUTES), judged only where another TSP number of the signal got priority that day: a
  controller that logs no 113 / 114 / 118, or a day TSP is off by plan, is never told.
* TSP check-in without check-out (tsp_check_out_check_enabled; 112, 115): a TSP number with TSP_MIN_OPEN or more check-ins
  with no check-out within TSP_OPEN_MINUTES, making up at least TSP_MIN_OPEN_SHARE of its check-ins, judged only where the
  signal logged a check-out that day (a system that never checks out is never told). A check-in TSP_REPEAT_SECONDS or less
  after a check-out of the same number is the leaving bus repeating, not a request; check-ins in the last TSP_OPEN_MINUTES of
  the data are left out.

The controller's own detector fault events (83-88, 91) are not read here.
"""

import pandas as pd

from .alarm_processing import sql_time
from .duckdb_utils import query_table

CATEGORY = 'Controller events'
REVIEW = 'review'

MANUAL_CONTROL, INTERVAL_ADVANCE, STOP_TIME = 'manual control', 'interval advance', 'stop time'
POWER_FAILURE, PREEMPT_MAX_PRESENCE = 'power failure', 'preempt max presence'
TSP_NOT_GRANTED, TSP_NO_CHECK_OUT = 'TSP not granted', 'TSP check-in without check-out'

# Each check's switch and the events it reads.
CHECKS = {
    'manual_control_check_enabled': (MANUAL_CONTROL, (178, 179)),
    'interval_advance_check_enabled': (INTERVAL_ADVANCE, (178, 179)),
    'stop_time_check_enabled': (STOP_TIME, (102, 104, 173, 174, 180, 182, 184)),
    'power_failure_check_enabled': (POWER_FAILURE, (182, 184)),
    'preempt_max_presence_check_enabled': (PREEMPT_MAX_PRESENCE, (102, 104, 110)),
    'tsp_not_granted_check_enabled': (TSP_NOT_GRANTED, (112, 113, 114, 115, 118)),
    'tsp_check_out_check_enabled': (TSP_NO_CHECK_OUT, (112, 115)),
}
LEAD_DAYS = 1

ADVANCE_SLACK_SECONDS = 5
PREEMPT_CUSHION_SECONDS = 120
FLASH_CUSHION_SECONDS = 600
POWER_MIN_FAILURES = 2
POWER_LONG_MINUTES = 30
TSP_MIN_CHECK_INS = 10
TSP_OPEN_MINUTES = 10
TSP_MIN_OPEN = 5
TSP_MIN_OPEN_SHARE = 0.5
TSP_REPEAT_SECONDS = 30

COLUMNS = ['DeviceId', 'Check', 'Grade', 'Number', 'Start', 'End', 'Count', 'Total', 'Seconds', 'LongestSeconds',
           'Advances', 'StillOn', 'FromBefore', 'Text']


def switched_on(config) -> list:
    """The switches of CHECKS that are on in config."""
    return [switch for switch in CHECKS if (config or {}).get(switch)]


def event_ids(config) -> tuple:
    """The events the switched-on checks read."""
    return tuple(sorted({i for switch in switched_on(config) for i in CHECKS[switch][1]}))


# Toggle periods (178, 180): state changes only (a repeated state is a re-log); on to the next change, or still on (NULL).
# A first change that is off was on from before the data (start NULL).
_TOGGLES = """
tch AS (SELECT * FROM (SELECT d, code, ts, (p <> 0) AS st,
                              LAG(p <> 0) OVER (PARTITION BY d, code ORDER BY ts, p) AS prev
                       FROM ev WHERE code IN (178, 180))
        WHERE prev IS NULL OR st <> prev),
tper AS (SELECT * FROM (SELECT d, code, CASE WHEN st THEN ts END AS t0,
                               CASE WHEN st THEN LEAD(ts) OVER w ELSE ts END AS t1, st,
                               LAG(ts) OVER w IS NULL AS first_change
                        FROM tch WINDOW w AS (PARTITION BY d, code ORDER BY ts))
         WHERE (st OR first_change) AND COALESCE(t1, {end}) > {start} AND COALESCE(t0, {lead}) < {end}),"""

_MANUAL = """
manual AS (
  SELECT t.d, '{check}' AS chk, NULL::BIGINT AS num, COUNT(*) AS n, NULL::BIGINT AS total, MIN(t.t0) AS t_first,
         MAX(COALESCE(t.t1, {end})) AS t_last,
         SUM(epoch(COALESCE(t.t1, {end})) - epoch(COALESCE(t.t0, {start}))) AS secs,
         MAX(epoch(COALESCE(t.t1, {end})) - epoch(COALESCE(t.t0, {start}))) AS longest,
         SUM((SELECT COUNT(*) FROM ev a WHERE a.d = t.d AND a.code = 179 AND a.p <> 0
              AND a.ts >= COALESCE(t.t0, {lead}) AND a.ts <= COALESCE(t.t1, {end})))::BIGINT AS advances,
         bool_or(t.t1 IS NULL) AS still_on, bool_or(t.t0 IS NULL) AS from_before
  FROM tper t WHERE t.code = 178 GROUP BY t.d),"""

_ADVANCE = """
advance AS (
  SELECT a.d, '{check}' AS chk, NULL::BIGINT AS num, COUNT(*) AS n, NULL::BIGINT AS total, MIN(a.ts) AS t_first,
         MAX(a.ts) AS t_last
  FROM ev a WHERE a.code = 179 AND a.p <> 0 AND a.ts >= {start} AND a.ts < {end}
    AND NOT EXISTS (SELECT 1 FROM tper t WHERE t.d = a.d AND t.code = 178
                    AND a.ts >= COALESCE(t.t0, {lead}) - INTERVAL {slack} SECOND
                    AND a.ts <= COALESCE(t.t1, {end}) + INTERVAL {slack} SECOND)
  GROUP BY a.d),"""

_STOP = """
pre AS (SELECT c.d, c.ts AS a, COALESCE(o.ts, {end}) + INTERVAL {pre_cushion} SECOND AS b
        FROM (SELECT * FROM ev WHERE code = 102) c ASOF LEFT JOIN (SELECT * FROM ev WHERE code = 104) o
          ON o.d = c.d AND o.p = c.p AND o.ts >= c.ts),
f173 AS (SELECT d, ts, p, LEAD(ts) OVER (PARTITION BY d ORDER BY ts) AS nxt FROM ev WHERE code = 173),
f174 AS (SELECT d, ts, p, LEAD(ts) OVER (PARTITION BY d ORDER BY ts) AS nxt FROM ev WHERE code = 174),
pwr AS (SELECT f.d, f.ts AS a, COALESCE(r.ts, {end}) AS b
        FROM (SELECT * FROM ev WHERE code = 182) f ASOF LEFT JOIN (SELECT * FROM ev WHERE code = 184) r
          ON r.d = f.d AND r.ts >= f.ts
        UNION ALL SELECT d, ts, ts FROM ev WHERE code = 184),
expected AS (
  SELECT d, a, b FROM pre
  UNION ALL SELECT d, ts - INTERVAL {flash_cushion} SECOND, COALESCE(nxt, {end}) + INTERVAL {flash_cushion} SECOND
            FROM f173 WHERE p <> 2
  UNION ALL SELECT d, ts - INTERVAL {flash_cushion} SECOND, COALESCE(nxt, {end}) + INTERVAL {flash_cushion} SECOND
            FROM f174 WHERE (p & 48) <> 0
  UNION ALL SELECT d, a - INTERVAL {flash_cushion} SECOND, b + INTERVAL {flash_cushion} SECOND FROM pwr),
stop AS (
  SELECT t.d, '{check}' AS chk, NULL::BIGINT AS num, COUNT(*) AS n, NULL::BIGINT AS total, MIN(t.t0) AS t_first,
         MAX(COALESCE(t.t1, {end})) AS t_last,
         SUM(epoch(COALESCE(t.t1, {end})) - epoch(COALESCE(t.t0, {start}))) AS secs,
         MAX(epoch(COALESCE(t.t1, {end})) - epoch(COALESCE(t.t0, {start}))) AS longest,
         bool_or(t.t1 IS NULL) AS still_on, bool_or(t.t0 IS NULL) AS from_before
  FROM tper t
  WHERE t.code = 180 AND NOT EXISTS (SELECT 1 FROM expected x WHERE x.d = t.d AND x.a <= COALESCE(t.t1, {end})
                                                              AND x.b >= COALESCE(t.t0, {lead}))
  GROUP BY t.d),"""

_POWER = """
pchg AS (SELECT d, ts, code, LAG(code) OVER (PARTITION BY d ORDER BY ts, code) AS prev,
                LEAD(code) OVER (PARTITION BY d ORDER BY ts, code) AS nxt,
                LEAD(ts) OVER (PARTITION BY d ORDER BY ts, code) AS nxt_ts
         FROM ev WHERE code IN (182, 184)),
fails AS (  -- each failure: a 182 (restored by the next event when it is a 184), or a 184 with no 182 before it
  SELECT d, ts AS t0, CASE WHEN nxt = 184 THEN nxt_ts END AS t1, nxt IS NULL AS unrestored,
         CASE WHEN nxt = 184 THEN epoch(nxt_ts) - epoch(ts) END AS secs
  FROM pchg WHERE code = 182 AND ts >= {start} AND ts < {end}
  UNION ALL
  SELECT d, NULL, ts, false, NULL FROM pchg WHERE code = 184 AND prev IS DISTINCT FROM 182 AND ts >= {start} AND ts < {end}),
power AS (
  SELECT d, '{check}' AS chk, NULL::BIGINT AS num, COUNT(*) AS n, NULL::BIGINT AS total,
         MIN(COALESCE(t0, t1)) AS t_first, MAX(COALESCE(t1, t0)) AS t_last, SUM(secs) AS secs, MAX(secs) AS longest,
         bool_or(unrestored) AS still_on, false AS from_before
  FROM fails GROUP BY d
  HAVING COUNT(*) >= {min_failures} OR MAX(secs) >= {long_seconds} OR bool_or(unrestored)),"""

_MAX_PRESENCE = """
mx AS (
  SELECT m.d, m.p, m.ts, c.ts AS t_on, o.ts AS t_off
  FROM (SELECT * FROM ev WHERE code = 110 AND ts >= {start} AND ts < {end}) m
  ASOF LEFT JOIN (SELECT * FROM ev WHERE code = 102) c ON c.d = m.d AND c.p = m.p AND c.ts <= m.ts
  ASOF LEFT JOIN (SELECT * FROM ev WHERE code = 104) o ON o.d = m.d AND o.p = m.p AND o.ts >= m.ts),
maxp AS (
  SELECT d, '{check}' AS chk, p AS num, COUNT(*) AS n, NULL::BIGINT AS total, MIN(ts) AS t_first, MAX(ts) AS t_last,
         NULL::DOUBLE AS secs, MAX(epoch(COALESCE(t_off, {end})) - epoch(t_on)) AS longest,
         bool_or(t_off IS NULL) AS still_on, false AS from_before
  FROM mx GROUP BY d, p),"""

# TSP check-ins of the report day with their check-out (the next 115 of the number) and whether priority was given.
_TSP = """
tin AS (SELECT d, ts, p FROM ev WHERE code = 112),
tout AS (SELECT d, ts, p FROM ev WHERE code = 115),
tsrv AS (SELECT d, ts, p FROM ev WHERE code IN (113, 114, 118)),
tsp AS (
  SELECT i.d, i.p, i.ts, o.ts AS t_out,
         EXISTS (SELECT 1 FROM tsrv s WHERE s.d = i.d AND s.p = i.p AND s.ts >= i.ts
                 AND s.ts <= COALESCE(o.ts, i.ts + INTERVAL {open_minutes} MINUTE)) AS served
  FROM (SELECT * FROM tin WHERE ts >= {start} AND ts < {end}) i
  ASOF LEFT JOIN tout o ON o.d = i.d AND o.p = i.p AND o.ts >= i.ts
  WHERE NOT EXISTS (SELECT 1 FROM tout b WHERE b.d = i.d AND b.p = i.p AND b.ts <= i.ts
                    AND b.ts >= i.ts - INTERVAL {repeat} SECOND)),"""

_TSP_NOT_GRANTED = """
tsp_ng AS (
  SELECT t.d, '{check}' AS chk, t.p AS num, COUNT(*) AS n, COUNT(*) AS total, MIN(t.ts) AS t_first, MAX(t.ts) AS t_last
  FROM tsp t GROUP BY t.d, t.p
  HAVING COUNT(*) >= {min_check_ins} AND COUNT(*) FILTER (WHERE t.served) = 0
     AND EXISTS (SELECT 1 FROM tsp o WHERE o.d = t.d AND o.p <> t.p AND o.served)),"""

_TSP_OPEN = """
tsp_open AS (
  SELECT d, '{check}' AS chk, p AS num, COUNT(*) FILTER (WHERE open) AS n, COUNT(*) AS total,
         MIN(ts) FILTER (WHERE open) AS t_first, MAX(ts) FILTER (WHERE open) AS t_last
  FROM (SELECT *, t_out IS NULL OR epoch(t_out) - epoch(ts) > {open_seconds} AS open FROM tsp
        WHERE ts < (SELECT MAX(ts) FROM ev) - INTERVAL {open_minutes} MINUTE) x
  WHERE EXISTS (SELECT 1 FROM tout o WHERE o.d = x.d AND o.ts >= {start} AND o.ts < {end})
  GROUP BY d, p
  HAVING COUNT(*) FILTER (WHERE open) >= {min_open} AND COUNT(*) FILTER (WHERE open) >= {min_share} * COUNT(*)),"""


def findings_sql(checks, start, end, lead) -> str:
    """The query over the table raw for the report day [start, end), with the events from lead: one row per signal (and
    number) of each check in checks (switch names of CHECKS)."""
    checks = [switch for switch in CHECKS if switch in set(checks)]
    ids = sorted({i for switch in checks for i in CHECKS[switch][1]})
    names = {switch: CHECKS[switch][0] for switch in checks}
    fmt = dict(start=sql_time(start), end=sql_time(end), lead=sql_time(lead))
    parts, selects = [], []
    if {'manual_control_check_enabled', 'interval_advance_check_enabled', 'stop_time_check_enabled'} & set(checks):
        parts.append(_TOGGLES.format(**fmt))
    if 'manual_control_check_enabled' in names:
        parts.append(_MANUAL.format(check=MANUAL_CONTROL, **fmt))
        selects.append('manual')
    if 'interval_advance_check_enabled' in names:
        parts.append(_ADVANCE.format(check=INTERVAL_ADVANCE, slack=ADVANCE_SLACK_SECONDS, **fmt))
        selects.append('advance')
    if 'stop_time_check_enabled' in names:
        parts.append(_STOP.format(check=STOP_TIME, pre_cushion=PREEMPT_CUSHION_SECONDS, flash_cushion=FLASH_CUSHION_SECONDS, **fmt))
        selects.append('stop')
    if 'power_failure_check_enabled' in names:
        parts.append(_POWER.format(check=POWER_FAILURE, min_failures=POWER_MIN_FAILURES, long_seconds=POWER_LONG_MINUTES * 60, **fmt))
        selects.append('power')
    if 'preempt_max_presence_check_enabled' in names:
        parts.append(_MAX_PRESENCE.format(check=PREEMPT_MAX_PRESENCE, **fmt))
        selects.append('maxp')
    if {'tsp_not_granted_check_enabled', 'tsp_check_out_check_enabled'} & set(checks):
        parts.append(_TSP.format(open_minutes=TSP_OPEN_MINUTES, repeat=TSP_REPEAT_SECONDS, **fmt))
    if 'tsp_not_granted_check_enabled' in names:
        parts.append(_TSP_NOT_GRANTED.format(check=TSP_NOT_GRANTED, min_check_ins=TSP_MIN_CHECK_INS, **fmt))
        selects.append('tsp_ng')
    if 'tsp_check_out_check_enabled' in names:
        parts.append(_TSP_OPEN.format(check=TSP_NO_CHECK_OUT, open_minutes=TSP_OPEN_MINUTES, open_seconds=TSP_OPEN_MINUTES * 60,
                                      min_open=TSP_MIN_OPEN, min_share=TSP_MIN_OPEN_SHARE, **fmt))
        selects.append('tsp_open')
    head = f"""WITH ev AS MATERIALIZED (
  SELECT CAST(DeviceId AS VARCHAR) AS d, ts, EventId AS code, Parameter AS p
  FROM (SELECT DeviceId, CAST(TimeStamp AS TIMESTAMP) AS ts, EventId, Parameter FROM raw WHERE EventId IN ({', '.join(map(str, ids))}))
  WHERE ts >= {fmt['lead']} AND ts < {fmt['end']}),"""
    union = ' UNION ALL BY NAME '.join(f'SELECT * FROM {name}' for name in selects)
    return f"{head}{''.join(parts)}\nallr AS ({union})\nSELECT * FROM allr ORDER BY d, chk, num"


def _at(value) -> str:
    stamp = pd.Timestamp(value)
    return f"{stamp.month}/{stamp.day} {stamp:%H:%M}"


def _times(n) -> str:
    n = int(n)
    return 'once' if n == 1 else 'twice' if n == 2 else f'{n:,} times'


def _length(seconds) -> str:
    seconds = float(seconds)
    if seconds < 90:
        return f"{seconds:.0f} seconds"
    if seconds < 120 * 60:
        return f"{seconds / 60:.0f} minutes"
    return f"{seconds / 3600:.1f} hours"


def _known(value) -> bool:
    return value is not None and not pd.isna(value)


def _periods_text(what, row, tail='') -> str:
    """Manual control or stop time periods: when, how long, still on."""
    still = ', still on at the end of the data' if row['StillOn'] else ''
    if int(row['Count']) == 1:
        when = 'from the start of the data' if row['FromBefore'] else f"at {_at(row['Start'])}"
        return f"{what} on {when} for {_length(row['Seconds'])}{still}{tail}."
    since = 'the start of the data' if row['FromBefore'] else _at(row['Start'])
    return (f"{what} on {_times(row['Count'])} from {since}, {_length(row['Seconds'])} in all (longest "
            f"{_length(row['LongestSeconds'])}){still}{tail}.")


def finding_text(row) -> str:
    """What one finding tells, facts only."""
    check, n = row['Check'], int(row['Count'])
    if check == MANUAL_CONTROL:
        advances = int(row['Advances']) if _known(row['Advances']) else 0
        return _periods_text('Manual control', row, f", interval advance {_times(advances)}" if advances else '')
    if check == STOP_TIME:
        return _periods_text('Stop time', row, ', not during a preempt or flash')
    if check == INTERVAL_ADVANCE:
        if n == 1:
            return f"Interval advance once at {_at(row['Start'])} with manual control off."
        return f"Interval advance {_times(n)} from {_at(row['Start'])} to {_at(row['End'])} with manual control off."
    if check == POWER_FAILURE:
        longest = f", longest {_length(row['LongestSeconds'])}" if _known(row['LongestSeconds']) else ''
        unrestored = '; no power restored logged after the last one' if row['StillOn'] else ''
        if n == 1:
            length = f" for {_length(row['LongestSeconds'])}" if _known(row['LongestSeconds']) else ''
            return f"Power failed at {_at(row['Start'])}{length}{unrestored}."
        return f"Power failed {_times(n)} from {_at(row['Start'])}{longest}{unrestored}."
    if check == PREEMPT_MAX_PRESENCE:
        call = f" (longest call {_length(row['LongestSeconds'])})" if _known(row['LongestSeconds']) else ''
        when = f"at {_at(row['Start'])}" if n == 1 else f"{_times(n)} from {_at(row['Start'])}"
        return f"Preempt {int(row['Number'])} call timed out at its max presence time {when}{call}."
    if check == TSP_NOT_GRANTED:
        return (f"TSP {int(row['Number'])}: none of {n:,} check-ins got priority from {_at(row['Start'])} to "
                f"{_at(row['End'])}, while other TSP numbers here did.")
    if check == TSP_NO_CHECK_OUT:
        return (f"TSP {int(row['Number'])}: {n:,} of {int(row['Total']):,} check-ins had no check-out within "
                f"{TSP_OPEN_MINUTES} minutes, first at {_at(row['Start'])}.")
    return str(check)


def event_findings(controller_events, report_day, config, lead_days: int = LEAD_DAYS) -> pd.DataFrame:
    """The switched-on checks' findings of the report day (COLUMNS), every signal in one query. controller_events: a
    DataFrame or DuckDB relation (DeviceId, TimeStamp, EventId, Parameter) with event_ids(config) over the report day, and
    the lead_days before it where there are any."""
    checks = switched_on(config)
    if controller_events is None or not checks or report_day is None:
        return pd.DataFrame(columns=COLUMNS)
    start = pd.Timestamp(report_day).normalize()
    rows = query_table(controller_events, findings_sql(checks, start, start + pd.Timedelta(days=1),
                                                       start - pd.Timedelta(days=lead_days)))
    if rows.empty:
        return pd.DataFrame(columns=COLUMNS)
    rows = rows.reindex(columns=['d', 'chk', 'num', 'n', 'total', 't_first', 't_last', 'secs', 'longest', 'advances',
                                 'still_on', 'from_before'])
    out = pd.DataFrame({
        'DeviceId': rows['d'].astype(str), 'Check': rows['chk'], 'Grade': REVIEW, 'Number': rows['num'],
        'Start': rows['t_first'], 'End': rows['t_last'], 'Count': rows['n'].astype(int), 'Total': rows['total'],
        'Seconds': rows['secs'], 'LongestSeconds': rows['longest'], 'Advances': rows['advances'],
        'StillOn': rows['still_on'].map(lambda v: bool(v) if _known(v) else False),
        'FromBefore': rows['from_before'].map(lambda v: bool(v) if _known(v) else False),
    })
    out['Text'] = [finding_text(row) for _, row in out.iterrows()]
    return out[COLUMNS].reset_index(drop=True)
