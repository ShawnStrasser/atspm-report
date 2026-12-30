"""Controller alarm processing.

Alarms come from raw EventId 174, which the ATSPM timeline query decodes into
one interval per set bit, and from EventId 173, whose enum names which kind of
flash a controller is in. A single 174 event can produce several alarm
intervals at the same instant.

The report shows a (signal, alarm type) pair only when that pair alarmed again
on the most recent day of data, but the count it displays covers the trailing
six weeks. That makes the section self-clearing: once a problem is fixed the
row stops appearing, and while it remains unfixed the row returns every day
carrying its accumulated history.

Timeline only ever covers a single day, so the six-week totals are accumulated
across runs in a small history file rather than recomputed from raw events.

What counts as one alarm: a manual flash under manual_flash_min_seconds is left out,
cycle fault records within cycle_fault_gap_seconds of each other are one fault, and
signals of a region that start up together (power_outage_signals within
power_outage_seconds) are one row, "Power outage in the area", instead of a startup
flash at each. Flashes are ranked by the time in flash that day.
"""

import pandas as pd

from .duckdb_utils import query_table
from .utils import log_message


# EventClass values the timeline query decodes from the EventId 174 bitmap.
BITMAP_ALARM_EVENT_CLASSES = [
    'Cycle Fault',
    'Coord Fault',
    'Coord Fail',
    'Cycle Fail',
    'MMU Flash',
    'Local Flash',
]

# Every class that means the controller is in flash. 'MMU Flash' and 'Local
# Flash' are bits in the EventId 174 bitmap; the 'Flash - *' classes come from
# the EventId 173 enum, which names the cause rather than just the fact.
#
# 'Flash - Not Flash' is deliberately excluded. It is the enum's healthy value,
# reported by nearly every signal every day (979 of them on 2026-08-30), so it
# is a normal running state, not an alarm, and not something to filter around.
NOT_FLASH_EVENT_CLASS = 'Flash - Not Flash'
FLASH_EVENT_CLASSES = [
    'MMU Flash',
    'Local Flash',
    'Flash - Other',
    'Flash - Automatic',
    'Flash - Local Manual',
    'Flash - Fault Monitor',
    'Flash - MMU',
    'Flash - Startup',
    'Flash - Preempt',
]

# Flash classes that still drive the clearance filter but are not worth
# reporting as alarms:
#
#   Flash - Automatic  Scheduled overnight flash, done deliberately, so it is
#                      normal operation rather than a fault.
#   Local Flash        The EventId 174 bit is redundant with the EventId 173
#                      enum, which names the cause. Verified on 2026-08-30: all
#                      28 Local Flash events coincided with a specific flash
#                      type (28 Flash - Local Manual), none stood alone.
#
# Flash - Startup is kept: a power-up is normal, but knowing a signal restarted
# is useful.
UNREPORTED_FLASH_EVENT_CLASSES = [
    'Flash - Automatic',
    'Local Flash',
]

# Alarms shown in the report: the 174 bitmap classes plus every flash type,
# minus the ones above.
ALARM_EVENT_CLASSES = [
    event_class
    for event_class in BITMAP_ALARM_EVENT_CLASSES + FLASH_EVENT_CLASSES
    if event_class not in UNREPORTED_FLASH_EVENT_CLASSES
]
ALARM_EVENT_CLASSES = list(dict.fromkeys(ALARM_EVENT_CLASSES))

ALARM_HISTORY_COLUMNS = ['DeviceId', 'AlarmType', 'Date', 'Count', 'LatestAlarm']
ALARM_ALERT_COLUMNS = ['DeviceId', 'AlarmType', 'Date', 'DayCount', 'TotalCount', 'LatestAlarm']

# Six weeks, inclusive of the report day.
ALARM_HISTORY_DAYS = 42

# Configuration keys of the rules below, with their defaults (0 switches a rule off).
MANUAL_FLASH, STARTUP_FLASH, CYCLE_FAULT = 'Flash - Local Manual', 'Flash - Startup', 'Cycle Fault'
ALARM_DEFAULTS = {
    # A manual flash shorter than this is someone at the cabinet: 85 of the 130 from 12/8 to 12/23/2026.
    'manual_flash_min_seconds': 10,
    # A cycle fault is often logged as two records 0.1 to 0.2 s apart (174 = 1, then 65).
    'cycle_fault_gap_seconds': 5,
    # Signals of a region starting up this close together lost power together.
    'power_outage_signals': 3,
    'power_outage_seconds': 5,
}
# A flash carried over from the day before, or ranked by its length, needs this much of the day.
FLASH_DAY_MIN_SECONDS = 10
# A startup flash this long is told at its signal, power outage or not.
STARTUP_FLASH_MAX_SECONDS = 60
POWER_RESTORED_EVENT = 184
POWER_OUTAGE_ALARM = 'Power outage in the area'
POWER_OUTAGE_COLUMNS = ['Region', 'Start', 'End', 'DeviceIds', 'Signals']


def _empty_history() -> pd.DataFrame:
    return pd.DataFrame(columns=ALARM_HISTORY_COLUMNS)


def alarm_rows(timeline: pd.DataFrame) -> pd.DataFrame:
    """The timeline's reported alarm rows: DeviceId, AlarmType, StartTime and EndTime (NaT: still on when the data
    ended), one per alarm record. An alarm still on at the end of a run has a 60-second row with EventValue 0, and a
    second row with its true end once it is over: the second is kept."""
    columns = ['DeviceId', 'AlarmType', 'StartTime', 'EndTime']
    if timeline is None or timeline.empty or 'EventClass' not in timeline.columns:
        return pd.DataFrame(columns=columns).astype({'StartTime': 'datetime64[us]', 'EndTime': 'datetime64[us]'})
    found = timeline[timeline['EventClass'].isin(ALARM_EVENT_CLASSES)]
    rows = pd.DataFrame({
        'DeviceId': found['DeviceId'].astype(str),
        'AlarmType': found['EventClass'].astype(str),
        'StartTime': pd.to_datetime(found['StartTime'], errors='coerce'),
        'EndTime': pd.to_datetime(found['EndTime'], errors='coerce') if 'EndTime' in found.columns else pd.NaT,
    }).dropna(subset=['StartTime'])
    if 'EventValue' in found.columns:
        still_on = pd.to_numeric(found['EventValue'], errors='coerce').loc[rows.index] == 0
        still_on &= rows['EndTime'] - rows['StartTime'] == pd.Timedelta(seconds=60)
        rows['EndTime'] = rows['EndTime'].mask(still_on.to_numpy(bool))
    rows = rows.sort_values(['DeviceId', 'AlarmType', 'StartTime', 'EndTime'], na_position='last', kind='stable')
    rows = rows.drop_duplicates(['DeviceId', 'AlarmType', 'StartTime']).reset_index(drop=True)[columns]
    # One with no end that was logged again: on until then at the latest.
    rows['EndTime'] = rows['EndTime'].fillna(rows.groupby(['DeviceId', 'AlarmType'])['StartTime'].shift(-1))
    return rows


def merge_alarm_records(rows: pd.DataFrame, cycle_fault_gap_seconds: float = 0) -> pd.DataFrame:
    """alarm_rows() with the records of one alarm as one row: a flash logged again while still on (controllers log their
    flash state again at midnight) and, with cycle_fault_gap_seconds, cycle fault records that close to each other or
    one running into the next."""
    if rows.empty:
        return rows
    key = [rows['DeviceId'], rows['AlarmType']]
    since_start = rows['StartTime'] - rows.groupby(key)['StartTime'].shift()
    touches = rows['StartTime'] <= rows.groupby(key)['EndTime'].shift()
    fault = rows['AlarmType'] == CYCLE_FAULT
    same = touches & rows['AlarmType'].isin(FLASH_EVENT_CLASSES)
    if cycle_fault_gap_seconds:
        same |= fault & (touches | (since_start <= pd.Timedelta(seconds=cycle_fault_gap_seconds)))
    return rows.assign(_n=(~same).cumsum()).groupby('_n').agg(
        DeviceId=('DeviceId', 'first'), AlarmType=('AlarmType', 'first'), StartTime=('StartTime', 'first'),
        EndTime=('EndTime', lambda ends: ends.iloc[-1])).reset_index(drop=True)


def summarize_daily_alarms(timeline: pd.DataFrame, manual_flash_min_seconds: float = 0, cycle_fault_gap_seconds: float = 0,
                           until=None, reported: pd.DataFrame = None) -> pd.DataFrame:
    """Collapse timeline alarm intervals into one row per device, type and day.

    Returns columns DeviceId, AlarmType, Date, Count, LatestAlarm, FlashSeconds and StillInFlash. Count is the
    number of alarms of that day (a flash on over midnight counts on each day it was on); LatestAlarm the start of
    the last one. An alarm reported at once and again when it ended has two rows with the same start: it counts
    once. FlashSeconds is the time in flash that day (None for an alarm that is no flash, or without EndTime) and
    StillInFlash whether the flash had not ended when the day, or the data, did.

    manual_flash_min_seconds: a manual flash shorter than this is left out. cycle_fault_gap_seconds: cycle fault
    records that close to each other are one. until: the end of the data (default: the end of the last day in the
    timeline). reported: the days each signal sent data (DeviceId, Date): a flash that never ended is carried on
    only over those days.
    """
    columns = ALARM_HISTORY_COLUMNS + ['FlashSeconds', 'StillInFlash']
    rows = merge_alarm_records(alarm_rows(timeline), cycle_fault_gap_seconds)
    if rows.empty:
        return pd.DataFrame(columns=columns)
    until = pd.Timestamp(until) if until is not None else (
        pd.to_datetime(timeline['StartTime'], errors='coerce').max().normalize() + pd.Timedelta(days=1))
    timed = 'EndTime' in timeline.columns
    if timed and manual_flash_min_seconds:
        seconds = (rows['EndTime'] - rows['StartTime']).dt.total_seconds()
        rows = rows[~((rows['AlarmType'] == MANUAL_FLASH) & (seconds < manual_flash_min_seconds))]
    rows = rows[rows['StartTime'] < until]
    sent = None
    if reported is not None and not reported.empty:
        sent = set(zip(reported['DeviceId'].astype(str), pd.to_datetime(reported['Date']).dt.normalize()))
    day, daily = pd.Timedelta(days=1), []
    for row in rows.itertuples(index=False):
        first = row.StartTime.normalize()
        flash = timed and row.AlarmType in FLASH_EVENT_CLASSES
        end = until if pd.isna(row.EndTime) else min(row.EndTime, until)
        date = first
        while date == first or (flash and date < end):
            day_end = min(date + day, until)
            seconds = (min(end, day_end) - max(row.StartTime, date)).total_seconds() if flash else None
            if date == first or (seconds >= FLASH_DAY_MIN_SECONDS and (
                    pd.notna(row.EndTime) or sent is None or (row.DeviceId, date) in sent)):
                daily.append((row.DeviceId, row.AlarmType, date, row.StartTime, seconds, flash and end >= day_end))
            date += day
    if not daily:
        return pd.DataFrame(columns=columns)
    daily = pd.DataFrame(daily, columns=['DeviceId', 'AlarmType', 'Date', 'StartTime', 'FlashSeconds', 'StillInFlash'])
    daily['FlashSeconds'] = pd.to_numeric(daily['FlashSeconds'])
    return daily.groupby(['DeviceId', 'AlarmType', 'Date'], as_index=False).agg(
        Count=('StartTime', 'size'), LatestAlarm=('StartTime', 'max'),
        FlashSeconds=('FlashSeconds', lambda s: s.sum(min_count=1)), StillInFlash=('StillInFlash', 'any'))[columns]


def with_flash_time(alarms: pd.DataFrame, daily_alarms: pd.DataFrame) -> pd.DataFrame:
    """The alarm rows of the report day with FlashSeconds and StillInFlash (summarize_daily_alarms). A flash input that
    flipped while the signal kept cycling (KeptCycling, verify_flash_alarms) was no time in flash."""
    if alarms is None or alarms.empty or daily_alarms is None or 'FlashSeconds' not in daily_alarms.columns:
        return alarms
    keys = ['DeviceId', 'AlarmType', 'Date']
    out = alarms.merge(daily_alarms[keys + ['FlashSeconds', 'StillInFlash']], on=keys, how='left')
    out['StillInFlash'] = out['StillInFlash'].map(lambda v: v is True or v == True)   # noqa: E712 (NaN where there is none)
    if 'KeptCycling' in out.columns:
        kept = out['KeptCycling'].map(lambda v: v is True)
        out['FlashSeconds'] = out['FlashSeconds'].mask(kept)
        out.loc[kept, 'StillInFlash'] = False
    return out


def power_outages(timeline: pd.DataFrame, controller_events, signals: pd.DataFrame, report_day, min_signals: int = 3,
                  within_seconds: float = 5) -> tuple:
    """(outages, start_ups) of the report day. outages (POWER_OUTAGE_COLUMNS): each time min_signals or more signals of a
    region started up within within_seconds of each other, with their names. start_ups: every start-up (DeviceId,
    StartTime, Outage: whether it was one of those). A start-up is a startup flash of the timeline or, with
    controller_events, the controller's power restored event (184), which some log without a startup flash."""
    none = pd.DataFrame(columns=POWER_OUTAGE_COLUMNS), pd.DataFrame(columns=['DeviceId', 'StartTime', 'Outage'])
    if not min_signals or report_day is None or signals is None or 'Region' not in signals.columns:
        return none
    start = pd.Timestamp(report_day).normalize()
    end = start + pd.Timedelta(days=1)
    rows = alarm_rows(timeline)
    parts = [rows.loc[(rows['AlarmType'] == STARTUP_FLASH) & (rows['StartTime'] >= start) & (rows['StartTime'] < end),
                      ['DeviceId', 'StartTime']]]
    if controller_events is not None:
        parts.append(query_table(controller_events, f"""
            SELECT DISTINCT CAST(DeviceId AS VARCHAR) AS DeviceId, CAST(TimeStamp AS TIMESTAMP) AS StartTime FROM raw
            WHERE EventId = {POWER_RESTORED_EVENT} AND TimeStamp >= {sql_time(start)} AND TimeStamp < {sql_time(end)}"""))
    parts = [part for part in parts if not part.empty]
    if not parts:
        return none
    info = signals.assign(DeviceId=signals['DeviceId'].astype(str)).drop_duplicates('DeviceId')[['DeviceId', 'Name', 'Region']]
    found = pd.concat(parts, ignore_index=True).drop_duplicates().merge(info, on='DeviceId')
    found = found.assign(StartTime=pd.to_datetime(found['StartTime'])).sort_values('StartTime', kind='stable')
    found['Outage'] = False
    outages, within = [], pd.Timedelta(seconds=within_seconds)
    for region, rows in found.groupby('Region'):
        rows = rows.reset_index()
        i = 0
        while i < len(rows):
            group = rows[(rows.index >= i) & (rows['StartTime'] <= rows['StartTime'].iloc[i] + within)]
            if group['DeviceId'].nunique() < min_signals:
                i += 1
                continue
            found.loc[group['index'], 'Outage'] = True
            members = group.drop_duplicates('DeviceId').sort_values('Name')
            outages.append((region, group['StartTime'].iloc[0], group['StartTime'].iloc[-1], members['DeviceId'].tolist(),
                            members['Name'].astype(str).tolist()))
            i = int(group.index[-1]) + 1
    outages = pd.DataFrame(outages, columns=POWER_OUTAGE_COLUMNS).sort_values('Start', kind='stable').reset_index(drop=True)
    return outages, found[['DeviceId', 'StartTime', 'Outage']].reset_index(drop=True)


def without_outage_start_ups(alarms: pd.DataFrame, start_ups: pd.DataFrame) -> pd.DataFrame:
    """The alarm rows without the startup flash of a signal whose every start-up of the day was in a power outage of the area.
    One whose startup flash went on (over STARTUP_FLASH_MAX_SECONDS, or not over yet) stays."""
    if alarms is None or alarms.empty or start_ups is None or start_ups.empty:
        return alarms
    shared = start_ups.groupby('DeviceId')['Outage'].all()
    told = (alarms['AlarmType'] == STARTUP_FLASH) & alarms['DeviceId'].astype(str).isin(shared[shared].index)
    if 'FlashSeconds' in alarms.columns:
        told &= ~((alarms['FlashSeconds'] > STARTUP_FLASH_MAX_SECONDS) | alarms['StillInFlash'])
    return alarms[~told].reset_index(drop=True)


def update_alarm_history(
    daily_alarms: pd.DataFrame,
    past_history: pd.DataFrame,
    retention_days: int = ALARM_HISTORY_DAYS,
    verbosity: int = 1,
    recomputed=None,
) -> pd.DataFrame:
    """Merge today's counts into the stored history and drop anything expired.

    Rows for a date already present are replaced rather than added, so re-running
    the report for the same day does not inflate the totals. recomputed: every date
    this run counted, so that one whose alarms are all left out now loses its old rows.
    """
    history = past_history.copy() if past_history is not None and not past_history.empty else _empty_history()
    if not history.empty:
        history = history.reindex(columns=ALARM_HISTORY_COLUMNS)
        history['DeviceId'] = history['DeviceId'].astype(str)
        history['Date'] = pd.to_datetime(history['Date'], errors='coerce')
        history['LatestAlarm'] = pd.to_datetime(history['LatestAlarm'], errors='coerce')
        history = history.dropna(subset=['Date'])

    new_rows = daily_alarms.reindex(columns=ALARM_HISTORY_COLUMNS) if daily_alarms is not None else _empty_history()
    # Replace, don't append, for dates this run recomputed.
    refreshed_dates = set(pd.to_datetime(new_rows['Date'])) | {pd.Timestamp(d) for d in (recomputed if recomputed is not None else ())}
    if refreshed_dates and not history.empty:
        history = history[~history['Date'].isin(refreshed_dates)]

    combined = pd.concat(
        [df for df in (history, new_rows) if not df.empty],
        ignore_index=True,
    ) if not (history.empty and new_rows.empty) else _empty_history()

    if combined.empty:
        return _empty_history()

    if retention_days > 0:
        cutoff = combined['Date'].max() - pd.Timedelta(days=retention_days - 1)
        before = len(combined)
        combined = combined[combined['Date'] >= cutoff]
        dropped = before - len(combined)
        if dropped > 0:
            log_message(
                f"Dropped {dropped} alarm history rows older than {retention_days} days.",
                2,
                verbosity,
            )

    return combined.reindex(columns=ALARM_HISTORY_COLUMNS).reset_index(drop=True)


def build_alarm_alerts(
    history: pd.DataFrame,
    report_date=None,
    window_days: int = ALARM_HISTORY_DAYS,
) -> pd.DataFrame:
    """Select the pairs that alarmed again on the report day, with six-week totals.

    A row appears only when the pair has at least one occurrence on report_date.
    TotalCount and LatestAlarm summarize the trailing `window_days` window.
    """
    if history is None or history.empty:
        return pd.DataFrame(columns=ALARM_ALERT_COLUMNS)

    hist = history.reindex(columns=ALARM_HISTORY_COLUMNS).copy()
    hist['DeviceId'] = hist['DeviceId'].astype(str)
    hist['Date'] = pd.to_datetime(hist['Date'], errors='coerce')
    hist['LatestAlarm'] = pd.to_datetime(hist['LatestAlarm'], errors='coerce')
    hist = hist.dropna(subset=['Date'])
    if hist.empty:
        return pd.DataFrame(columns=ALARM_ALERT_COLUMNS)

    report_date = hist['Date'].max() if report_date is None else pd.to_datetime(report_date).normalize()

    window_start = report_date - pd.Timedelta(days=window_days - 1)
    window = hist[(hist['Date'] >= window_start) & (hist['Date'] <= report_date)]
    if window.empty:
        return pd.DataFrame(columns=ALARM_ALERT_COLUMNS)

    totals = (
        window.groupby(['DeviceId', 'AlarmType'], as_index=False)
        .agg(TotalCount=('Count', 'sum'), LatestAlarm=('LatestAlarm', 'max'))
    )

    today = window[window['Date'] == report_date]
    if today.empty:
        return pd.DataFrame(columns=ALARM_ALERT_COLUMNS)

    today = (
        today.groupby(['DeviceId', 'AlarmType'], as_index=False)
        .agg(DayCount=('Count', 'sum'))
    )

    result = today.merge(totals, on=['DeviceId', 'AlarmType'], how='left')
    result['Date'] = report_date
    result['TotalCount'] = result['TotalCount'].fillna(result['DayCount']).astype(int)
    result['DayCount'] = result['DayCount'].astype(int)

    # One count per calendar day for the trend sparkline. A day without alarms
    # is a zero, not a gap. The series starts on the first day the history
    # covers, so days before any data was collected are not shown as zeros.
    days = pd.date_range(max(window_start, window['Date'].min()), report_date, freq='D')
    daily = window.groupby(['DeviceId', 'AlarmType', 'Date'])['Count'].sum()
    result['DailyCounts'] = [
        daily.loc[(device, alarm)].reindex(days, fill_value=0).astype(int).tolist()
        for device, alarm in zip(result['DeviceId'], result['AlarmType'])
    ]

    return result[ALARM_ALERT_COLUMNS + ['DailyCounts']].reset_index(drop=True)


# ---------------------------------------------------------------------------
# Flash verification (flash_verification_enabled): what the raw 173 / 174 events say about each flash alarm
# ---------------------------------------------------------------------------
#
# Read from the raw events (controller_events: DeviceId, TimeStamp, EventId, Parameter; 173, 174 and the green starts 1),
# every signal in one query:
#  * Controllers re-log their flash state at midnight (23:59:59.x / 00:00:00.x): a 173 re-log that repeats the previous
#    state is not a change and is dropped. 174 is a bitmap: only a bit that turns on is an onset (MMU flash bit 4, local
#    flash bit 5), and onsets less than FLASH_BURST_SECONDS apart are one burst.
#  * Kept cycling: a flash the signal did not stop for, a green beginning within FLASH_GREEN_SECONDS after at least
#    half of its onsets (173: each onset; 174: each burst, from its start to FLASH_GREEN_SECONDS after its end). Only
#    MMU, fault monitor and local manual flash (173 = 6, 5, 4; 174 bits 4, 5): the controller's flash input flipping,
#    not a signal in flash. A review item.
#  * Ongoing: the flash is still on at the end of the data (the last 173 is that flash state; the 174 bit is still set
#    in the last 174). Only an MMU, fault monitor or startup flash still on is urgent; one that is over is a review item.
#  * 'MMU Flash' (174) and 'Flash - MMU' (173) are the same flash: the 174 row is left out where the 173 one is there.
# Automatic flash (a time-of-day schedule) is never an alarm here (UNREPORTED_FLASH_EVENT_CLASSES).

# 184, power restored, tells the start-ups of a power outage (power_outages).
FLASH_EVENT_IDS = (1, 173, 174, POWER_RESTORED_EVENT)
FLASH_GREEN_SECONDS = 180
FLASH_BURST_SECONDS = 60
# Flash alarms that are urgent while still on (and the signal not cycling through them).
URGENT_FLASH_CLASSES = ('MMU Flash', 'Flash - MMU', 'Flash - Fault Monitor', 'Flash - Startup')
# The same flash told by both events: the 174 class is left out where the 173 one is there.
SAME_FLASH = {'MMU Flash': 'Flash - MMU', 'Local Flash': 'Flash - Local Manual'}
# The flash a kept-cycling row is about, in words.
FLASH_INPUT_WORDS = {'MMU Flash': 'MMU', 'Flash - MMU': 'MMU', 'Flash - Fault Monitor': 'fault monitor',
                     'Local Flash': 'local', 'Flash - Local Manual': 'local'}
FLASH_VERDICT_COLUMNS = ['DeviceId', 'AlarmType', 'Onsets', 'KeptCycling', 'Ongoing', 'OngoingNow']

FLASH_VERDICT_SQL = """
WITH ev AS MATERIALIZED (
  SELECT CAST(DeviceId AS VARCHAR) AS d, ts, EventId AS code, Parameter AS p
  FROM (SELECT DeviceId, CAST(TimeStamp AS TIMESTAMP) AS ts, EventId, Parameter FROM raw WHERE EventId IN (1, 173, 174))
  WHERE ts >= {start} AND ts < {now_end}),
day AS (SELECT * FROM ev WHERE ts < {end}),
greens AS (SELECT d, ts FROM ev WHERE code = 1),
last AS (  -- the flash state at the end of the report day, and at the end of the data (as_of)
  SELECT d, arg_max(p, ts) FILTER (WHERE code = 173 AND ts < {end}) AS s173_day, arg_max(p, ts) FILTER (WHERE code = 173) AS s173_now,
         arg_max(p, ts) FILTER (WHERE code = 174 AND ts < {end}) AS v174_day, arg_max(p, ts) FILTER (WHERE code = 174) AS v174_now
  FROM ev WHERE code IN (173, 174) GROUP BY d),
f173 AS (  -- flash state changes; a midnight re-log of the same state is dropped
  SELECT d, ts, p FROM (SELECT d, ts, p, LAG(p) OVER (PARTITION BY d ORDER BY ts) AS prev FROM day WHERE code = 173)
  WHERE prev IS NULL OR p <> prev OR NOT (strftime(ts, '%H:%M:%S') IN ('23:59:59', '00:00:00'))),
fla AS (  -- flash onsets (a state other than 2, Not Flash) and whether a green began within {green} s
  SELECT f.d, f.p, g.ts IS NOT NULL AND epoch(g.ts) - epoch(f.ts) <= {green} AS cycled
  FROM (SELECT * FROM f173 WHERE p <> 2) f ASOF LEFT JOIN greens g ON g.d = f.d AND g.ts >= f.ts),
flash AS (
  SELECT f.d, 'Flash - ' || CASE f.p WHEN 1 THEN 'Other' WHEN 3 THEN 'Automatic' WHEN 4 THEN 'Local Manual'
                                     WHEN 5 THEN 'Fault Monitor' WHEN 6 THEN 'MMU' WHEN 7 THEN 'Startup' WHEN 8 THEN 'Preempt'
                                     ELSE 'state ' || f.p END AS event,
         COUNT(*) AS n, f.p IN (4, 5, 6) AND AVG(f.cycled::INT) >= 0.5 AS kept_cycling,
         COALESCE(f.p = ANY_VALUE(l.s173_day), false) AS ongoing, COALESCE(f.p = ANY_VALUE(l.s173_now), false) AS ongoing_now
  FROM fla f LEFT JOIN last l USING (d) GROUP BY f.d, f.p),
a174 AS (SELECT d, ts, p AS v, LAG(p) OVER (PARTITION BY d ORDER BY ts) AS prev FROM day WHERE code = 174),
on174 AS (  -- the MMU / local flash bit turning on; onsets less than {burst} s apart are one burst
  SELECT d, bit, ts, SUM(CASE WHEN gap IS NULL OR gap > {burst} THEN 1 ELSE 0 END) OVER (PARTITION BY d, bit ORDER BY ts) AS burst
  FROM (SELECT *, epoch(ts) - epoch(LAG(ts) OVER (PARTITION BY d, bit ORDER BY ts)) AS gap
        FROM (SELECT a.d, a.ts, b.bit FROM a174 a, (VALUES (4), (5)) b(bit)
              WHERE (a.v >> b.bit) & 1 = 1 AND (COALESCE(a.prev, 0) >> b.bit) & 1 = 0))),
bursts AS (  -- a green began during the burst or within {green} s after it: the signal kept cycling
  SELECT b.*, (g.ts IS NOT NULL AND g.ts <= b.t1 + INTERVAL {green} SECOND)::INT AS cycled
  FROM (SELECT d, bit, burst, COUNT(*) AS n, MIN(ts) AS t0, MAX(ts) AS t1 FROM on174 GROUP BY ALL) b
  ASOF LEFT JOIN greens g ON g.d = b.d AND g.ts >= b.t0),
alarm AS (
  SELECT b.d, CASE b.bit WHEN 4 THEN 'MMU Flash' ELSE 'Local Flash' END AS event, SUM(b.n)::BIGINT AS n,
         AVG(b.cycled) >= 0.5 AS kept_cycling,
         COALESCE((ANY_VALUE(l.v174_day) >> b.bit) & 1 = 1, false) AS ongoing,
         COALESCE((ANY_VALUE(l.v174_now) >> b.bit) & 1 = 1, false) AS ongoing_now
  FROM bursts b LEFT JOIN last l USING (d) GROUP BY b.d, b.bit)
SELECT d AS DeviceId, event AS AlarmType, n AS Onsets, kept_cycling AS KeptCycling, ongoing AS Ongoing, ongoing_now AS OngoingNow
FROM (SELECT * FROM flash UNION ALL BY NAME SELECT * FROM alarm)
ORDER BY 1, 2
"""


def sql_time(value) -> str:
    """A timestamp as a SQL literal."""
    return f"TIMESTAMP '{pd.Timestamp(value).isoformat(sep=' ')}'"


def flash_verdicts(controller_events, report_day, as_of=None) -> pd.DataFrame:
    """Each signal's flashes of the report day as the raw events tell them (FLASH_VERDICT_COLUMNS), every signal in one
    query: Onsets (173 onsets, or 174 bit onsets), KeptCycling, Ongoing (still on at the end of the report day) and
    OngoingNow (still on at as_of, from the rows after the report day up to it; at the end of the report day without
    it). controller_events: a DataFrame or DuckDB relation (DeviceId, TimeStamp, EventId, Parameter) with at least 1, 173
    and 174 over the report day (and up to as_of)."""
    if controller_events is None:
        return pd.DataFrame(columns=FLASH_VERDICT_COLUMNS)
    start = pd.Timestamp(report_day).normalize()
    end = start + pd.Timedelta(days=1)
    now_end = max(end, pd.Timestamp(as_of)) if as_of is not None else end
    sql = FLASH_VERDICT_SQL.format(start=sql_time(start), end=sql_time(end), now_end=sql_time(now_end),
                                   green=FLASH_GREEN_SECONDS, burst=FLASH_BURST_SECONDS)
    return query_table(controller_events, sql).reindex(columns=FLASH_VERDICT_COLUMNS)


def verify_flash_alarms(alarms: pd.DataFrame, verdicts: pd.DataFrame) -> pd.DataFrame:
    """The alarm rows with what the raw events tell of each flash: Onsets, KeptCycling, Ongoing and OngoingNow (None where
    the events tell nothing, as for an alarm that is no flash). A 174 flash is left out where the 173 row tells the same
    flash (SAME_FLASH)."""
    if alarms is None or alarms.empty:
        return alarms
    devices = alarms['DeviceId'].astype(str)
    told = set(zip(devices, alarms['AlarmType']))
    same = [alarm in SAME_FLASH and (device, SAME_FLASH[alarm]) in told for device, alarm in zip(devices, alarms['AlarmType'])]
    out = alarms[[not s for s in same]].copy()
    columns = ['Onsets', 'KeptCycling', 'Ongoing', 'OngoingNow']
    if verdicts is None or verdicts.empty:
        verdicts = pd.DataFrame(columns=FLASH_VERDICT_COLUMNS)
    found = {(str(row.DeviceId), row.AlarmType): row for row in verdicts.itertuples(index=False)}
    keys = list(zip(out['DeviceId'].astype(str), out['AlarmType']))
    for column in columns:
        values = [getattr(found[key], column) if key in found else None for key in keys]
        out[column] = pd.Series([None if v is None or pd.isna(v) else (int(v) if column == 'Onsets' else bool(v)) for v in values],
                                index=out.index, dtype=object)
    return out.reset_index(drop=True)
