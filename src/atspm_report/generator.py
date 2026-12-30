"""Main ReportGenerator class for ATSPM anomaly detection."""

from typing import Optional, Dict
import numpy as np
import pandas as pd
from reportlab.lib.units import inch

from datetime import datetime, timedelta

from .data_processing import (
    process_maxout_data,
    process_missing_data,
    missing_data_by_hour,
    region_missing_by_hour,
    own_missing_hours,
    without_outage_only,
    detect_feed_stop,
    mark_open_periods,
    trim_findings_to_stop,
)
from .statistical_analysis import (
    cusum, alert, add_sustained_alerts, drain_maxout_alerts, SUSTAINED_GAP_DAYS, MAXOUT_ALERT_DEFAULTS, MAXOUT_DRAIN_DEFAULTS, DEFAULT_ALERT_RECENCY_DAYS,
)
from .visualization import create_atspm_detector_health_plots, create_device_plots, create_phase_skip_plots, create_preempt_plots
from .focus_overview import (
    BASELINE_DAYS as OVERVIEW_BASELINE_DAYS,
    DELAY as OVERVIEW_DELAY,
    GREEN as OVERVIEW_GREEN,
    MAX_OUT as OVERVIEW_MAX_OUT,
    NO_WAIT as OVERVIEW_NO_WAIT,
    PANEL_TITLES as OVERVIEW_TITLES,
    WAIT as OVERVIEW_WAIT,
    count_by_hour,
    create_focus_overview,
    fault_rows,
    hourly_cycles,
    hourly_terminations,
    measure as overview_measure,
    no_data_hours,
    normal_range,
    phase_words as overview_phase_words,
    signal_phases,
    usual_by_hour,
)
from .report_generation import generate_pdf_report
from .table_generation import (
    ONGOING_SINCE_COLUMN, prepare_clearance_interval_alerts_table, prepare_missing_data_alerts_table, prepare_phase_termination_alerts_table,
    prepare_preempt_alerts_table,
)
from .phase_skip_processing import process_phase_wait_data
from .clearance_processing import process_clearance_intervals
from .alarm_processing import (
    FLASH_EVENT_CLASSES,
    summarize_daily_alarms,
    update_alarm_history,
    build_alarm_alerts,
    alarm_rows,
    power_outages,
    with_flash_time,
    without_outage_start_ups,
    ALARM_DEFAULTS,
    flash_verdicts,
    verify_flash_alarms,
)
from . import controller_event_checks, coordination_holding
from .preempt_cascade import (
    DIRECTION_LONG_HOLD,
    DIRECTION_STUCK,
    CLASS_BUS_PREEMPT,
    CLASS_TSP,
    BUS_DIRECTIONS,
    PREEMPT_SECTIONS,
    SECTION_EV,
    SECTION_TSP,
    TSP_CLASSES,
    USUAL_LENGTH_QUANTILES,
    build_bus_preempt_alerts,
    build_timed_out_alerts,
    add_track_greens,
    call_section,
    classify_preempt_calls,
    preempt_calls_from_timeline,
    preempt_episode_days,
    update_preempt_calls,
    evaluate_preempt_cascades,
)
from .preempt_processing import (
    PRESENCE_PREEMPT,
    summarize_daily_preempts,
    update_preempt_history,
    build_section_preempt_alerts,
    preempt_neighbours,
    rebuild_history_classes,
)
from .overlap_dual_indication_processing import dual_indications_frame, note_logging_errors, overlap_dual_indication_sql
from .atspm_detector_health import (
    ALERT_TYPE as ATSPM_DETECTOR_HEALTH,
    AREA_EVENT as ATSPM_AREA_EVENT,
    FINDING_COLUMNS as ATSPM_FINDING_COLUMNS,
    FAULT_STATUSES as ATSPM_FAULT_STATUSES,
    PED as ATSPM_PED,
    VEHICLE as ATSPM_VEHICLE,
    WHOLE_WINDOW_LABELS as ATSPM_WHOLE_WINDOW_LABELS,
    build_atspm_detector_health_alerts,
    detector_info as atspm_detector_info,
    findings_frame as atspm_findings_frame,
    limit_to_window as atspm_limit_to_window,
    still_going_on as atspm_still_going_on,
    resolved as atspm_resolved,
    listed_alerts as atspm_listed_alerts,
    affects_operations as atspm_affects_operations,
    report_window as atspm_report_window,
)
from .phase_conflict_processing import (
    conflicts_frame,
    general_phase_conflict_sql,
    open_intervals,
    overlap_conflict_sql,
    run_conflict_queries,
    same_movement_color_conflict_sql,
    validate_timeline,
)
from .detector_triage import (
    WEEKEND_HISTORY_DAYS, attach_triage, false_call_days, rank_detectors, silent_ped_phases, usual_detector_counts,
)
from .area_events import fold_area_events, fold_region_drops, mark_signal_events
from .dead_detectors import carried_dead_detectors, carry_tiers
from .signal_focus import (
    ALARMS as FOCUS_ALARMS,
    COORDINATION as FOCUS_COORDINATION,
    CONTROLLER_EVENTS as FOCUS_CONTROLLER_EVENTS,
    active_detectors,
    detectors_down_together,
    known_detectors,
    CHART_DELAY as FOCUS_CHART_DELAY,
    CHART_DETECTOR as FOCUS_CHART_DETECTOR,
    OTHER_DETECTORS_ROW as FOCUS_OTHER_DETECTORS_ROW,
    CHART_GREEN as FOCUS_CHART_GREEN,
    CHART_MAX_OUT as FOCUS_CHART_MAX_OUT,
    CHART_MISSING as FOCUS_CHART_MISSING,
    CHART_PED as FOCUS_CHART_PED,
    CHART_PREEMPT as FOCUS_CHART_PREEMPT,
    CHART_SKIPS as FOCUS_CHART_SKIPS,
    CHART_WAIT as FOCUS_CHART_WAIT,
    HARM_TIERS as FOCUS_HARM_TIERS,
    PREEMPT as FOCUS_PREEMPT,
    SKIPS as FOCUS_SKIPS,
    build_signal_focus,
    collect_problems,
    hidden_signals,
)
from .coordination_check import (
    ALERT_TYPE as COORDINATION,
    CONFIDENCE_HIGH,
    COORDINATION_HISTORY_DAYS,
    build_coordination_alerts,
    listed_alerts,
    create_coordination_plots,
    reset_base_map,
)
from . import measure_checks, measure_inputs
from .measure_checks import (
    DELAY_CHANGE, DELAY_RISE, LONG_WAIT, PLATOON_CHANGE, PLATOON_TREND, SPLIT_FAIL_CHANGE, SPLIT_FAIL_TREND, delay_change_alerts,
    delay_rise_alerts, long_wait_alerts, platoon_change_alerts, split_failure_change_alerts, trend_alerts,
    STEP_LOOKBACK_DAYS as DELAY_RISE_LOOKBACK_DAYS,
)
from . import timing_insights
from . import cycle_demand
from . import table_limits
from . import today as today_check
from .utils import log_message
from . import duckdb_utils
from .duckdb_utils import TableLike, query_table, run_sql


def _is_empty(data: Optional[TableLike]) -> bool:
    """Check if data is None or empty, for a pandas DataFrame or DuckDB relation."""
    return duckdb_utils.is_empty(data)


def _to_pandas(data: Optional[TableLike]) -> pd.DataFrame:
    """Read a DuckDB relation into a pandas DataFrame; DataFrames pass through."""
    return duckdb_utils.to_pandas(data)


def _get_shape_str(data: Optional[TableLike]) -> str:
    """Get a shape string for logging, for a pandas DataFrame or DuckDB relation."""
    if isinstance(data, pd.DataFrame):
        return str(data.shape)
    if duckdb_utils.is_relation(data):
        return f"({duckdb_utils.row_count(data)}, {len(data.columns)})"
    return "unknown"


def _split_timeline_days(timeline: pd.DataFrame):
    """Return (all rows, rows on the latest day, latest day) for a pandas timeline.

    The latest day in the timeline is the report day. Clearance and conflict
    checks only ever look at that day; the alarm and preempt counters use every
    day present, so a caller with its own timeline store can pass several weeks
    and have the six-week counts rebuilt each run instead of accumulated.
    """
    starts = pd.to_datetime(timeline['StartTime'], errors='coerce')
    report_day = starts.max()
    if pd.isna(report_day):
        return timeline, timeline.head(0), None
    report_day = pd.Timestamp(report_day).normalize()
    return timeline, timeline[starts >= report_day], report_day


def _history_sections(history: pd.DataFrame, rail_preempts=None) -> np.ndarray:
    """The report section of each daily-count row (rows from before the classes count by their input)."""
    if history is None or history.empty:
        return np.array([], dtype=object)
    classes = history['Class'] if 'Class' in history.columns else [None] * len(history)
    return call_section(classes, history['Preempt'], rail_preempts)


def _attach_daily_counts(alerts: pd.DataFrame, history: pd.DataFrame, report_day, rail_preempts=None) -> pd.DataFrame:
    """Fill DailyCounts (the trend sparkline) for preempt alerts that lack it, from the calls of the alert's section (Class),
    and the calls a day before and in the last 7 days where the check gives none (Timed Out)."""
    alerts = alerts.copy()
    for column in ('BaselinePerDay', 'RecentPerDay'):
        if column not in alerts.columns:
            alerts[column] = np.nan
    if 'DailyCounts' not in alerts.columns:
        alerts['DailyCounts'] = None
    missing = alerts['DailyCounts'].isna()
    if not missing.any() or history is None or history.empty:
        return alerts
    hist = history.copy()
    hist['DeviceId'] = hist['DeviceId'].astype(str)
    hist['Date'] = pd.to_datetime(hist['Date'])
    hist['Section'] = _history_sections(hist, rail_preempts)
    hist = hist[hist['Date'] <= pd.Timestamp(report_day)]
    for idx in alerts.index[missing]:
        device, preempt = str(alerts.at[idx, 'DeviceId']), int(alerts.at[idx, 'Preempt'])
        section = alerts.at[idx, 'Class'] if 'Class' in alerts.columns else None
        days = hist.loc[hist['DeviceId'] == device, 'Date'].drop_duplicates().sort_values()
        mine = hist[(hist['DeviceId'] == device) & (hist['Preempt'] == preempt)]
        if isinstance(section, str):
            mine = mine[mine['Section'] == section]
        rows = mine.groupby('Date')['Count'].sum()
        alerts.at[idx, 'DailyCounts'] = [int(rows.get(d, 0)) for d in days]
        recent = days > pd.Timestamp(report_day).normalize() - pd.Timedelta(days=7)
        for column, part in (('BaselinePerDay', days[~recent]), ('RecentPerDay', days[recent])):
            if pd.isna(alerts.at[idx, column]) and len(part):
                alerts.at[idx, column] = sum(int(rows.get(d, 0)) for d in part) / len(part)
    return alerts


def _preempt_alert_classes(alerts: pd.DataFrame, rail_preempts=None) -> pd.DataFrame:
    """Preempt alerts with Class (the report section) filled in where it is missing, as in history from before the split.

    Old rows were all emergency vehicle or rail alerts: rail by their input, else emergency vehicle. So an old 'Chatter' on an
    input whose bus calls now raise a TSP alert does not hold that new alert back.
    """
    if alerts is None or alerts.empty or not {'Preempt', 'Direction'} <= set(alerts.columns):
        return alerts
    alerts = alerts.copy()
    guess = pd.Series(call_section([None] * len(alerts), alerts['Preempt'], rail_preempts), index=alerts.index)
    guess[alerts['Direction'].isin(BUS_DIRECTIONS)] = SECTION_TSP
    alerts['Class'] = alerts['Class'].where(alerts['Class'].notna(), guess) if 'Class' in alerts.columns else guess
    return alerts


# The dtype astype(str) gives: object on pandas 2, the str dtype on pandas 3.
_TEXT_DTYPE = pd.Series(['']).astype(str).dtype


def _normalize_deviceid(data: Optional[TableLike]) -> Optional[TableLike]:
    """Convert DeviceId column to string type if present, for a DataFrame or DuckDB relation."""
    if data is None:
        return None
    
    if isinstance(data, pd.DataFrame):
        # Ids already held as astype(str) would leave them are not converted:
        # copying a timeline of tens of millions of rows costs seconds and gigabytes.
        if 'DeviceId' in data.columns and not (
            data['DeviceId'].dtype == _TEXT_DTYPE
            and pd.api.types.infer_dtype(data['DeviceId'], skipna=False) == 'string'
        ):
            data = data.copy()
            data['DeviceId'] = data['DeviceId'].astype(str)
        return data
    
    if duckdb_utils.is_relation(data):
        if 'DeviceId' in data.columns:
            data = data.project('* REPLACE (CAST(DeviceId AS VARCHAR) AS DeviceId)')
        return data
    
    return data


# A today-so-far run (generate with report_date the day of as_of, analytics only) finds what started today: every check
# that judges the hours of a day runs on today's hours up to as_of, max outs and missing data against the same hours of
# the earlier days. Left out, as part of a day cannot tell them: the checks over several days or whole days (these
# switches), preempt frequency and the preempt kinds counted a day (only a call stuck on or held long is told), and the
# detector health (its days are atspm-detector's whole-day checks).
TODAY_SO_FAR_OFF = {
    'coordination_plan_check_enabled': False,
    'coordination_clock_check_enabled': False,
    'split_failure_trend_enabled': False,
    'platoon_ratio_trend_enabled': False,
    'split_failure_change_enabled': False,
    'delay_change_enabled': False,
    'platoon_ratio_change_enabled': False,
    timing_insights.CONFIG_SWITCH: False,
    **{switch: False for switch in timing_insights.CHECK_SWITCHES.values()},
    'preempt_false_calls_enabled': False,
    'maxout_sustained_enabled': False,
    'missing_data_sustained_enabled': False,
}
TODAY_SO_FAR_PREEMPTS = (DIRECTION_STUCK, DIRECTION_LONG_HOLD)


def is_today_so_far(report_date, as_of) -> bool:
    """Whether a run with these is on today so far: report_date is the day of as_of."""
    return (report_date is not None and as_of is not None
            and pd.Timestamp(as_of).normalize() == pd.Timestamp(report_date).normalize())


def _before(data: Optional[TableLike], column: str, end) -> Optional[TableLike]:
    """The rows of a DataFrame or DuckDB relation whose column is before end (None stays None)."""
    if data is None:
        return None
    end = pd.Timestamp(end)
    if isinstance(data, pd.DataFrame):
        if column not in data.columns or data.empty:
            return data
        values = pd.to_datetime(data[column], errors='coerce')
        if getattr(values.dt, 'tz', None) is not None:
            values = values.dt.tz_localize(None)
        return data[~(values >= end)]
    if duckdb_utils.is_relation(data):
        if column not in data.columns:
            return data
        return data.filter(f'"{column}" IS NULL OR "{column}" < TIMESTAMP \'{end.isoformat(sep=" ")}\'')
    return data


def _report_today(report_day, has_data: Optional[TableLike]) -> pd.Timestamp:
    """Midnight after the report day: the 'today' the windows that count back from the report count from (alert flagging,
    suppression, phase skip retention), so a re-run of an old day is judged as it was on its day. In a daily run, whose
    report day is yesterday, this is today. Without a timeline, the day after the latest has_data day; without either,
    today."""
    if report_day is not None:
        return pd.Timestamp(report_day).normalize() + pd.Timedelta(days=1)
    if not _is_empty(has_data):
        latest = run_sql("SELECT MAX(TimeStamp) AS Latest FROM t", t=has_data)['Latest'].iloc[0]
        if pd.notna(latest):
            return pd.Timestamp(latest).normalize() + pd.Timedelta(days=1)
    return pd.Timestamp(datetime.now().date())


def _reported_days(has_data: Optional[TableLike]) -> Optional[pd.DataFrame]:
    """The days each signal reported data (DeviceId, Date), or None without has_data."""
    if _is_empty(has_data):
        return None
    return run_sql("SELECT DISTINCT DeviceId, CAST(TimeStamp AS DATE) AS Date FROM t", t=has_data)


def _no_calls_note(number, times, history, start) -> str:
    """What a preempt's row of the overview says when it has no calls in its days: the day of its last call before them, from the
    stored calls (times) or the daily counts (history: Preempt, Date, Count), when known."""
    before = [stamp for stamp in pd.to_datetime(pd.Series(times, dtype=object)) if pd.notna(stamp) and stamp < start]
    if history is not None and not history.empty and {'Preempt', 'Date', 'Count'} <= set(history.columns):
        days = history[(pd.to_numeric(history['Preempt'], errors='coerce') == number) & (pd.to_numeric(history['Count'], errors='coerce') > 0)]
        before += [day for day in pd.to_datetime(days['Date']) if pd.notna(day) and day < start]
    if not before:
        return 'no calls in these days'
    last = max(before)
    return f"no calls in these days (last call {last:%a} {last.month}/{last.day})"


def _window_counts(counts: TableLike, devices: list, start, end) -> pd.DataFrame:
    """The detector counts of these devices in [start, end) (DeviceId already text)."""
    if duckdb_utils.is_relation(counts):
        ids = ', '.join("'" + d.replace("'", "''") + "'" for d in devices)
        return counts.filter(
            f"DeviceId IN ({ids}) AND TimeStamp >= TIMESTAMP '{pd.Timestamp(start)}' "
            f"AND TimeStamp < TIMESTAMP '{pd.Timestamp(end)}'"
        ).project('TimeStamp, DeviceId, Detector, Total').df()
    stamps = pd.to_datetime(counts['TimeStamp'])
    in_window = counts[(stamps >= start) & (stamps < end)]
    return in_window[in_window['DeviceId'].isin(devices)]


def _window_services(pedestrian: TableLike, devices: list, start, end) -> pd.DataFrame:
    """The walks of these devices in [start, end) (TimeStamp, DeviceId, Phase, PedServices)."""
    frame = _to_pandas(pedestrian)
    stamps = pd.to_datetime(frame['TimeStamp'])
    return frame.loc[(stamps >= start) & (stamps < end) & frame['DeviceId'].isin(devices), ['TimeStamp', 'DeviceId', 'Phase', 'PedServices']]


def _hourly_actuations(counts: Optional[pd.DataFrame], start, end, fill=None) -> dict:
    """{(DeviceId, Detector): actuations per hour from start to end}; an hour without data stays empty (NaN), or takes fill:
    a button has no row for an hour nobody pressed it."""
    if counts is None or counts.empty:
        return {}
    hours = pd.date_range(start, end, freq='h', inclusive='left')
    by_hour = counts.assign(Hour=pd.to_datetime(counts['TimeStamp']).dt.floor('h')).pivot_table(
        index=['DeviceId', 'Detector'], columns='Hour', values='Total', aggfunc='sum').reindex(columns=hours)
    if fill is not None:
        by_hour = by_hour.fillna(fill)
    return {(str(device), int(detector)): values.tolist() for (device, detector), values in by_hour.iterrows()}


def _silent_by_hour(pairs: list, start, end, missing_hourly: Optional[pd.DataFrame] = None, stop=None) -> dict:
    """{(DeviceId, Detector): 0 for each hour from start to end} for detectors without a row of counts: atspm stops writing a
    silent detector's zero rows after some days. Hours the signal sent no data, and those from stop, stay empty."""
    silent = {}
    for device, detector in pairs:
        line = count_by_hour(pd.Series(dtype=float, index=pd.DatetimeIndex([])), start, end, missing_hourly, device)
        if stop is not None:
            line[line.index >= stop] = np.nan
        silent[(device, detector)] = line.tolist()
    return silent


def _usual_by_hour(usual: Optional[pd.DataFrame], devices: list, start, end, stop=None) -> dict:
    """{(DeviceId, Detector): what the detector usually counts in each hour from start to end}, from detector_usual_counts, for the
    health sparklines. Left out for a detector with under USUAL_MIN_SAMPLES samples of a typical quarter hour; empty past the data's end."""
    if usual is None or usual.empty or not devices:
        return {}
    rows = usual[usual['DeviceId'].astype(str).isin(devices)].copy()
    if rows.empty:
        return {}
    rows['DeviceId'] = rows['DeviceId'].astype(str)
    rows['Hour'] = [getattr(clock, 'hour', 0) for clock in rows['clock']]
    if 'Samples' in rows:
        enough = rows.groupby(['DeviceId', 'Detector'])['Samples'].transform('median') >= USUAL_MIN_SAMPLES
        rows = rows[enough]
    by_hour = rows.groupby(['DeviceId', 'Detector', 'weekend', 'Hour'])['Total'].sum()
    hours = pd.date_range(start, end, freq='h', inclusive='left')
    expected = {}
    for (device, detector), one in by_hour.groupby(level=['DeviceId', 'Detector']):
        table = one.droplevel(['DeviceId', 'Detector']).to_dict()
        expected[(device, int(detector))] = [
            float('nan') if stop is not None and hour >= stop else table.get((hour.day_of_week >= 5, hour.hour), float('nan'))
            for hour in hours]
    return expected


def _usual_presses(pedestrian: Optional[TableLike], devices: list, start, end, reported: Optional[pd.DataFrame] = None, stop=None) -> dict:
    """{(DeviceId, input): what the button is usually pressed in each hour from start to end}, weekdays and weekends apart, for
    the ped sparklines: its average presses in that hour on the days before start its signal reported data (reported,
    _reported_days; without it, the days with a pedestrian row). pedestrian holds a row only for a press or a walk, so a day
    without one counts as 0. Its Phase is the ped input. Left out for a button without a press on those days or whose signal has
    under USUAL_MIN_SAMPLES of them; empty past the data's end."""
    if _is_empty(pedestrian) or not devices:
        return {}
    ids = ', '.join("'" + device.replace("'", "''") + "'" for device in devices)
    presses = query_table(pedestrian, f"""
        SELECT CAST(DeviceId AS VARCHAR) AS DeviceId, CAST(Phase AS INTEGER) AS Detector, CAST(TimeStamp AS DATE) AS Date,
               hour(TimeStamp) AS Hour, sum(PedActuation) AS Total
        FROM raw WHERE TimeStamp < TIMESTAMP '{pd.Timestamp(start)}' AND CAST(DeviceId AS VARCHAR) IN ({ids}) GROUP BY ALL""")
    if presses.empty:
        return {}
    presses['Date'] = pd.to_datetime(presses['Date'])
    days = (presses if reported is None else reported)[['DeviceId', 'Date']].drop_duplicates()
    days = days.assign(DeviceId=days['DeviceId'].astype(str), Date=pd.to_datetime(days['Date']))
    days = days[(days['Date'] < pd.Timestamp(start)) & (days['Date'] >= presses['Date'].min())]
    days_of = {device: set(one) for device, one in days.groupby('DeviceId')['Date']}
    hours = pd.date_range(start, end, freq='h', inclusive='left')
    expected = {}
    for (device, number), mine in presses.groupby(['DeviceId', 'Detector']):
        known = days_of.get(device, set())
        mine = mine[mine['Date'].isin(known)]
        if len(known) < USUAL_MIN_SAMPLES or not mine['Total'].sum() > 0:
            continue
        kinds = {weekend: sum((day.dayofweek >= 5) == weekend for day in known) for weekend in (False, True)}
        totals = mine.groupby([mine['Date'].dt.dayofweek >= 5, 'Hour'])['Total'].sum().to_dict()
        expected[(device, int(number))] = [
            float('nan') if (stop is not None and hour >= stop) or not kinds[hour.dayofweek >= 5]
            else float(totals.get((hour.dayofweek >= 5, hour.hour), 0)) / kinds[hour.dayofweek >= 5] for hour in hours]
    return expected


# Findings atspm-detector judges against the detector's phase mates: the grey line of their sparkline is what the mates' traffic
# gives, not the detector's own history (a fault that has lasted is its own history). The others keep their own history.
PHASE_MATE_LABELS = ('counts dropped', 'counts too high', 'busy at night', 'silent at night', 'misses vehicles at night',
                     'no daily pattern')
# The hours that set a detector's share of its phase mates' traffic: daytime, so a fault at night does not set it.
PHASE_MATE_HOURS = (7, 19)


def _phase_mate_expected(hourly: dict, alerts: list, info: Optional[pd.DataFrame], start, end, stop=None) -> dict:
    """{(DeviceId, Detector): counts per hour from start to end} for each vehicle detector whose listed finding (its alert's
    Label) is in PHASE_MATE_LABELS: its phase mates' counts summed (the other vehicle detectors of its signal and phase in
    info, leaving out any with a listed fault), times the detector's own share of them over the PHASE_MATE_HOURS hours outside
    its own timed fault periods. hourly: _hourly_actuations' counts; alerts: the alert tables (Status, DetectorType, Label,
    Periods). A detector without mates, counts or such hours is left out (it keeps its usual line). An hour the mates sent
    nothing stays empty, as do the hours from stop."""
    if not hourly or info is None or info.empty or start is None:
        return {}
    frames = [frame for frame in alerts if frame is not None and not frame.empty
              and {'Status', 'DetectorType', 'Detector', 'Label'} <= set(frame.columns)]
    if not frames:
        return {}
    faults = pd.concat(frames, ignore_index=True)
    faults = faults[faults['Status'].isin(ATSPM_FAULT_STATUSES) & (faults['DetectorType'] == ATSPM_VEHICLE)]
    faults = faults.assign(DeviceId=faults['DeviceId'].astype(str), Detector=faults['Detector'].astype(int))
    targets = faults[faults['Label'].isin(PHASE_MATE_LABELS)].drop_duplicates(['DeviceId', 'Detector'])
    if targets.empty:
        return {}
    hours = pd.date_range(start, end, freq='h', inclusive='left')
    counts = pd.DataFrame(list(hourly.values()), index=pd.MultiIndex.from_tuples(list(hourly), names=['DeviceId', 'Detector']),
                          columns=hours, dtype=float)
    vehicle = info[~info['Function'].astype(str).str.contains('ped', case=False, na=False)]
    phase_of = vehicle.assign(DeviceId=vehicle['DeviceId'].astype(str), Detector=vehicle['Detector'].astype(int)).dropna(
        subset=['Phase']).drop_duplicates(['DeviceId', 'Detector']).set_index(['DeviceId', 'Detector'])['Phase']
    phases = phase_of.reindex(counts.index)
    faulted = pd.MultiIndex.from_frame(faults[['DeviceId', 'Detector']])
    healthy = phases.notna().to_numpy() & ~counts.index.isin(faulted)
    mates = counts[healthy].groupby([counts.index.get_level_values('DeviceId')[healthy], phases[healthy].to_numpy()]).sum(
        min_count=1)
    daytime = (hours.hour >= PHASE_MATE_HOURS[0]) & (hours.hour < PHASE_MATE_HOURS[1])
    expected = {}
    periods_of = targets['Periods'] if 'Periods' in targets.columns else [None] * len(targets)
    for device, detector, periods in zip(targets['DeviceId'], targets['Detector'], periods_of):
        phase = phase_of.get((device, detector))
        if pd.isna(phase) or (device, detector) not in counts.index or (device, phase) not in mates.index:
            continue
        own, theirs = counts.loc[(device, detector)].to_numpy(), mates.loc[(device, phase)].to_numpy()
        judged = daytime & ~np.isnan(own) & ~np.isnan(theirs)
        # Its own timed faults stay out of its share; a finding over the whole window has no time of its own.
        for period in periods if isinstance(periods, (list, tuple, np.ndarray)) else []:
            if period.get('what') in ATSPM_WHOLE_WINDOW_LABELS:
                continue
            a, z = pd.to_datetime(period.get('start'), errors='coerce'), pd.to_datetime(period.get('end'), errors='coerce')
            if pd.notna(a) and pd.notna(z):
                judged &= ~((hours < z) & (hours + pd.Timedelta(hours=1) > a))
        total = theirs[judged].sum()
        if total <= 0:
            continue
        line = theirs * (own[judged].sum() / total)
        if stop is not None:
            line[hours >= stop] = np.nan
        expected[(device, int(detector))] = line.tolist()
    return expected


def _usual_range(usual: Optional[pd.DataFrame], devices: list, start, end) -> dict:
    """{(DeviceId, Detector): DataFrame (lo, hi) of each quarter hour from start to end}: the detector's usual range (detector_usual_counts'
    Lo and Hi, its 2nd and 98th percentile on earlier days of the same kind), for the fault charts. Empty without Lo / Hi."""
    if usual is None or usual.empty or not devices or not {'Lo', 'Hi'} <= set(usual.columns):
        return {}
    rows = usual[usual['DeviceId'].astype(str).isin(devices) & usual['Lo'].notna()].copy()
    if rows.empty:
        return {}
    rows['DeviceId'] = rows['DeviceId'].astype(str)
    rows['minute'] = [getattr(clock, 'hour', 0) * 60 + getattr(clock, 'minute', 0) for clock in rows['clock']]
    bins = pd.date_range(start, end, freq='15min', inclusive='left')
    keys = pd.MultiIndex.from_arrays([bins.day_of_week >= 5, bins.hour * 60 + bins.minute])
    ranges = {}
    for (device, detector), one in rows.groupby(['DeviceId', 'Detector']):
        table = one.set_index(['weekend', 'minute'])[['Lo', 'Hi']]
        table = table[~table.index.duplicated()]
        ranges[(device, int(detector))] = table.reindex(keys).set_axis(bins).rename(columns={'Lo': 'lo', 'Hi': 'hi'})
    return ranges


def _signal_match_key(value) -> str:
    if pd.isna(value):
        return ''
    return str(value).strip().upper()


def _resolve_signal_exclusion_device_ids(
    signals: pd.DataFrame,
    excluded_signals,
) -> list[str]:
    '''Resolve configured signal codes/names to DeviceIds using the signals table.'''
    if signals is None or signals.empty or not excluded_signals:
        return []
    if 'DeviceId' not in signals.columns or 'Name' not in signals.columns:
        return []

    excluded_keys = {
        _signal_match_key(signal)
        for signal in excluded_signals
        if _signal_match_key(signal)
    }
    if not excluded_keys:
        return []

    resolved = []
    for _, row in signals.iterrows():
        name = str(row.get('Name', '')).strip()
        name_key = _signal_match_key(name)
        code_key = _signal_match_key(name.split('-', 1)[0])
        if name_key in excluded_keys or code_key in excluded_keys:
            resolved.append(str(row['DeviceId']))
    return sorted(set(resolved))


def _config_with_signal_exclusions(
    config: dict,
    signals: pd.DataFrame,
    signal_key: str,
    device_key: str,
) -> dict:
    '''Return a config copy with signal-code exclusions resolved to DeviceIds.'''
    resolved_device_ids = _resolve_signal_exclusion_device_ids(
        signals,
        config.get(signal_key, []),
    )
    explicit_device_ids = [
        str(device_id)
        for device_id in config.get(device_key, [])
        if pd.notna(device_id) and str(device_id).strip()
    ]
    updated = dict(config)
    updated[device_key] = sorted(set(explicit_device_ids + resolved_device_ids))
    return updated


# Alert configuration
ALERT_CONFIG = {
    'maxout': {'id_cols': ['DeviceId', 'Phase'], 'file_suffix': 'maxout_alerts'},
    'missing_data': {'id_cols': ['DeviceId'], 'file_suffix': 'missing_data_alerts'},
    'phase_skips': {'id_cols': ['DeviceId', 'Phase'], 'file_suffix': 'phase_skips_alerts'},
    'clearance_intervals': {'id_cols': ['DeviceId', 'EventClass', 'EventValue'], 'file_suffix': 'clearance_interval_alerts'},
    'overlap_dual_indications': {'id_cols': ['DeviceId', 'Phase'], 'file_suffix': 'overlap_dual_indication_alerts'},
    'general_phase_conflicts': {
        'id_cols': ['DeviceId', 'Movement1Number', 'Movement2Number'],
        'file_suffix': 'general_phase_conflict_alerts',
    },
    'overlap_conflicts': {
        'id_cols': [
            'DeviceId', 'Movement1Type', 'Movement1Number',
            'Movement2Type', 'Movement2Number',
        ],
        'file_suffix': 'overlap_conflict_alerts',
    },
    'same_movement_color_conflicts': {
        'id_cols': [
            'DeviceId', 'Movement1Type', 'Movement1Number',
            'Movement1Indication', 'Movement2Indication',
        ],
        'file_suffix': 'same_movement_color_conflict_alerts',
    },
    'system_outages': {'id_cols': ['Region'], 'file_suffix': 'system_outages_alerts'},
    # Direction is part of the key so a preempt that drops after an earlier
    # increase (or vice versa) is a new alert rather than a suppressed repeat.
    # Class is the report section (Emergency Vehicle, TSP, Rail); history from
    # before the split gets it filled in on load (_preempt_alert_classes).
    'preempts': {'id_cols': ['DeviceId', 'Preempt', 'Class', 'Direction'], 'file_suffix': 'preempt_alerts'},
    # Detector and ped button health from atspm-detector. Issue is 'fault' for
    # bad and suspect alike (a broken detector wobbles between the two), or the
    # information status itself. Vehicle and ped numbers overlap.
    ATSPM_DETECTOR_HEALTH: {
        'id_cols': ['DeviceId', 'DetectorType', 'Detector', 'Issue'],
        'file_suffix': 'atspm_detector_health_alerts',
    },
    # Coordination plans set wrong (Cause 'Schedule') and controller clocks off (Cause 'Clock'), see coordination_check.
    COORDINATION: {'id_cols': ['DeviceId', 'Cause'], 'file_suffix': 'coordination_alerts'},
    # Checks on atspm's per-phase measures (measure_checks), each behind its own switch, off by default.
    DELAY_RISE: {'id_cols': ['DeviceId', 'Phase'], 'file_suffix': 'delay_rise_alerts'},
    SPLIT_FAIL_TREND: {'id_cols': ['DeviceId', 'Phase'], 'file_suffix': 'split_failure_trend_alerts'},
    PLATOON_TREND: {'id_cols': ['DeviceId', 'Phase'], 'file_suffix': 'platoon_ratio_trend_alerts'},
    SPLIT_FAIL_CHANGE: {'id_cols': ['DeviceId', 'Phase'], 'file_suffix': 'split_failure_change_alerts'},
    DELAY_CHANGE: {'id_cols': ['DeviceId', 'Phase'], 'file_suffix': 'delay_change_alerts'},
    PLATOON_CHANGE: {'id_cols': ['DeviceId', 'Phase'], 'file_suffix': 'platoon_ratio_change_alerts'},
    LONG_WAIT: {'id_cols': ['DeviceId', 'Phase'], 'file_suffix': 'long_wait_alerts'},
    # Timing Insights (timing_insights): how each phase uses its green; Phase 0 for Max Capacity (the whole signal).
    timing_insights.ALERT_TYPE: {'id_cols': timing_insights.ID_COLUMNS, 'file_suffix': 'timing_insight_alerts'},
}

# A detector's usual count needs this many samples of a typical quarter hour before a sparkline shows it.
USUAL_MIN_SAMPLES = 5
# Days the max out tables' hourly sparklines cover: the most recent 3 (the max out charts under the tables keep their 7).
MAXOUT_SPARKLINE_DAYS = 3

# Safety-critical signal conflicts must be reported every time they are observed.
UNSUPPRESSED_ALERT_TYPES = {'overlap_dual_indications'}


def _split_system_outages(outages: pd.DataFrame, recent: pd.DataFrame, past: pd.DataFrame) -> tuple:
    """(new, ongoing) rows of the recent outage days, one row per region and day as the alert history keeps them.

    Days in a row in a region are one outage; a day that recovered ends it, so the next one is a new outage however
    soon it comes. An outage none of whose days was reported before is new. One that was reported is ongoing while it
    is still out on the latest day of data, with OngoingSince the day it began. Once over, it is not shown again.
    """
    columns = ['Region', 'Date']
    runs = outages[columns].assign(Date=pd.to_datetime(outages['Date']).dt.normalize()).drop_duplicates().sort_values(columns)
    runs['Run'] = (runs.groupby('Region')['Date'].diff() != pd.Timedelta(days=1)).cumsum()
    runs = runs.join(runs.groupby('Run')['Date'].agg(RunStart='min', RunEnd='max'), on='Run')

    reported = pd.DataFrame(columns=columns)
    if past is not None and not past.empty:
        reported = past[columns].assign(Date=pd.to_datetime(past['Date']).dt.tz_localize(None).dt.normalize())
    seen_runs = runs.merge(reported.drop_duplicates(), on=columns)['Run'].unique()

    days = recent.assign(_date=pd.to_datetime(recent['Date']).dt.normalize()).merge(
        runs.rename(columns={'Date': '_date'}), on=['Region', '_date'], how='left').drop(columns='_date')
    latest = pd.to_datetime(days['LatestDataDay']).max()
    seen = days['Run'].isin(seen_runs)
    new = days[~seen].drop(columns=['Run', 'RunStart', 'RunEnd'])
    ongoing = days[seen & (days['RunEnd'] >= latest)]
    ongoing = ongoing.assign(**{ONGOING_SINCE_COLUMN: ongoing['RunStart']}).drop(columns=['Run', 'RunStart', 'RunEnd'])
    return new.reset_index(drop=True), ongoing.reset_index(drop=True)


def _with_fault_phases(faults: pd.DataFrame, detectors: Optional[pd.DataFrame], ped_inputs: Optional[pd.DataFrame]) -> pd.DataFrame:
    """The faults with FaultPhases: the phase of each detector (detector table) or button (ped inputs), and the phases it was
    measured to hurt (HurtPhases), so the overview shades a measure only behind a fault connected to its phases."""
    def table(frame, key):
        if frame is None or len(frame) == 0 or not {'DeviceId', key, 'Phase'} <= set(frame.columns):
            return {}
        rows = frame.dropna(subset=['Phase'])
        return {(str(d), int(k)): int(p) for d, k, p in zip(rows['DeviceId'], pd.to_numeric(rows[key]), rows['Phase'])}
    own_det, own_ped = table(detectors, 'Detector'), table(ped_inputs, 'Input')
    phases = []
    for _, fault in faults.iterrows():
        key = (str(fault['DeviceId']), int(fault['Detector']))
        own = (own_ped if str(fault.get('DetectorType')) == ATSPM_PED else own_det).get(key)
        hurt = fault.get('HurtPhases')
        found = {own} if own is not None else set()
        if isinstance(hurt, str):
            found |= {int(p) for p in hurt.split(',') if p.strip()}
        phases.append(sorted(found))
    return faults.assign(FaultPhases=phases)


class ReportGenerator:
    """
    Generate ATSPM anomaly detection reports.
    
    Accepts DataFrames as input and returns reports as BytesIO objects along with
    alert DataFrames. All inputs are optional except 'signals' (required for regional grouping).
    """
    
    # Keys of the `alerts`, `ongoing_alerts`, and `updated_past_alerts` dicts;
    # also the keys `past_alerts` is expected to carry.
    ALERT_TYPES = list(ALERT_CONFIG)

    def __init__(self, config: dict):
        """
        Initialize with configuration dict.
        
        Config keys (all optional with defaults):
            - historical_window_days (int): Days of data to analyze. Default: 21
            - alert_flagging_days (int): Max age for new alerts, counted from the report day, not
              the clock (as are alert_suppression_days and phase_skip_retention_days). Default: 7
            - suppress_repeated_alerts (bool): Enable alert suppression. Default: True
            - alert_suppression_days (int): Days to suppress repeat alerts. Default: 21
            - include_ongoing_issues (bool): Add an 'Ongoing Issues' section at the end of the
              report listing the repeat alerts suppression removed, one subsection per check in
              the checks' order. Default: False
            - maxout_cusum_threshold / maxout_zscore_threshold / maxout_percent_threshold /
              maxout_min_services: phase termination alerting thresholds. A day is flagged
              only when all four are exceeded, so raising any one reduces sensitivity.
              Defaults: 0.25, 4.0, 0.2, 30
            - maxout_drain_enabled (bool): A flagged max-out day must also still be high at the day's end: an hourly
              running total of max outs above that hour's usual share, less maxout_drain_per_hour each hour, must end
              above maxout_drain_threshold, so a spike that went back to normal is not reported. Default: True
            - maxout_drain_per_hour / maxout_drain_threshold: Defaults: 0.1, 1.0
            - maxout_sustained_enabled (bool): Also alert a phase by the same max-out tests with the latest 7 days left
              out of its average and standard deviation, when it maxed out on 90 % or more that day and usually on 50 %
              or less, so a fault already some days old when first judged is told
              (statistical_analysis.SUSTAINED_LIMITS). Default: True (on since 2026-12-14)
            - missing_data_sustained_enabled (bool): The same for missing data: 50 % or more missing that day, usually
              25 % or less. Default: True (on since 2026-12-14)
            - alert_retention_weeks (int): Weeks to retain alert history. Default: 104
            - figures_per_device (int): Plots per device in report. Default: 3
            - ongoing_figures (int): Charts per Ongoing Issues table and report, for its first rows. Default: None
              (figures_per_device)
            - ongoing_preempt_figures / ongoing_coordination_figures (int): The Ongoing preempt charts per section and the
              Ongoing coordination groups per report (0: none). Default: None (ongoing_figures; coordination_figures)
            - verbosity (int): 0=silent, 1=info, 2=debug. Default: 1
            - phase_skip_alert_threshold (int): Min skips to trigger alert. Default: 1
            - phase_skip_retention_days (int): Days to retain phase skip data. Default: 14
            - max_table_rows (int): Maximum rows to show in each report table. Default: 10
            - clearance_yellow_min_seconds (float): Minimum yellow clearance time. Default: 3.5
            - clearance_red_min_seconds (float): Minimum red clearance time. Default: 0.5
            - clearance_tolerance_seconds (float): Clearance timing tolerance. Default: 0.1
            - clearance_invalid_event_cushion_seconds (float): Seconds around invalid timeline events to exclude. Default: 30
            - filter_stoptime (bool): Filter deviating clearance intervals overlapping stop-time events. Default: True
            - clearance_stop_event_classes (list[str]): Timeline event classes used by filter_stoptime. Default: Stop Time Input, Preempt
            - clearance_flash_event_classes (list[str]): Flash classes whose surroundings are excluded. Default: every flash class (see alarm_processing.FLASH_EVENT_CLASSES)
            - clearance_flash_cushion_seconds (float): Seconds either side of a flash alarm to exclude. Default: 600
            - clearance_max_enabled (bool): Also alert a phase yellow or red clearance whose usual duration (its median on
              the report day) is over the MUTCD maximum (MUTCD 11th Ed. 4F.17, guidance: yellow 3 to 6 s, red clearance not over
              6 s), judged on 10 or more of its intervals in the day. Single intervals are not judged against it: red
              may vary. Adds MaxSeconds to the clearance alerts. Default: True (on since 2026-12-10)
            - clearance_yellow_max_seconds / clearance_red_max_seconds (float): Those maximums. Defaults: 6.0, 6.0
            - overlap_missing_red_tolerance_seconds (float): How close an overlap yellow must land to
              the yellow median plus the red median before it is discarded as a missing Overlap Red
              begin event rather than reported as long. Default: 0.2
            - overlap_dual_indications_enabled (bool): Enable overlap dual indication detection. Default: False
            - overlap_dual_indication_phases (list[int]): Same-numbered phases/overlaps to analyze. Default: []
            - known_logging_errors (dict[str, list[int]]): Signal code or name to the phases whose overlap the event log is known to get wrong; their rows get a note. Default: {}
            - general_phase_conflicts_enabled (bool): Enable standard phase conflict checks. Default: False
            - general_phase_conflict_excluded_signals (list[str]): Signal names/codes to skip for non-standard phasing. Default: []
            - general_phase_conflict_excluded_device_ids (list[str]): DeviceIds to skip for non-standard phasing. Default: []
            - overlap_conflicts_enabled (bool): Enable phase/overlap conflict checks. Default: False
            - overlap_conflict_numbers (list[int]): Overlaps 1-8 to include. Default: []
            - overlap_conflict_excluded_signals (list[str]): Signal names/codes to skip for non-standard phasing. Default: []
            - overlap_conflict_excluded_device_ids (list[str]): DeviceIds to skip for non-standard phasing. Default: []
            - same_movement_color_conflicts_enabled (bool): Enable same phase/overlap multi-color checks. Default: False
            - signal_focus_signals (int): At most this many signals in each report's Signal Focus section, which then leave
              its other tables and charts; 0 leaves the section out. Default: 3
            - signal_focus_related_only (bool): A signal's problems must belong together (share a phase, such as a
              detector fault and max outs on its phase, or a flash alarm and a conflict) and reach the score by
              themselves, unless there are 3 or more different kinds of them. False: any problems in two areas. Default: True
            - signal_focus_charts_per_signal (int): At most this many charts each, in the order of the signal's table; a row whose chart falls past the limit says No chart. Default: 10
            - table_row_limits (dict): Table -> its own row limit instead of max_table_rows. Keys: 'detector_faults',
              'lane_closure', 'timing_plan', 'ped_faults', 'ped_setup', and 'ongoing' for every Ongoing table. Default: {}
            - data_only_table_signals (int): Signals listed in each report's Detector Health 'Data Only' table (new and
              ongoing); new alerts left out are not filed in the history, so they come up on a later run. 0: no limit. Default: 10
            - phase_skip_table_signals (int): Signals listed in each report's phase skip tables, new and ongoing; new alerts
              left out are not filed. 0: no limit. Default: 5
            - alarm_table_signals (int): Signals in each report's Controller Alarms table, the longest in flash that day
              first, then the most alarms over the six weeks. 0: no limit. Default: 10
            - alarm_flash_time_enabled (bool): Rank the alarms by the time in flash that day and print it. False: by the
              alarms over the six weeks alone. Default: True
            - manual_flash_min_seconds (float): A manual flash shorter than this is not an alarm. 0: all are. Default: 10
            - cycle_fault_gap_seconds (float): Cycle fault records this close to each other are one fault. 0: each counts. Default: 5
            - power_outage_signals (int) / power_outage_seconds (float): This many signals of a region that start up within
              this many seconds of each other are one row, 'Power outage in the area', and result 'power_outages'.
              0 signals: off. Defaults: 3, 5
            - ongoing_rotation_enabled (bool): Each region's Ongoing tables show the signals waiting longest since they were
              last shown, the worse ones sooner (table_limits.rotate_ongoing): as many as the table's limit ('ongoing' in
              table_row_limits, else max_table_rows; the signal limits above where lower). The rest are still filed as told.
              The state goes in and out as ongoing_last_shown / 'updated_ongoing_last_shown'. Default: True
            - detector_triage_enabled (bool): Rank detectors and ped buttons together by urgency (service lost, then harm to
              other phases) and add the Impact column; needs atspm_detector_config, terminations, phase_wait and has_data,
              and for all its measures pedestrian, atspm_ped_inputs, detector_usual_counts and coordination_agg. It never
              changes which detectors alert. Default: False
            - holidays_compared_with_weekends (bool): In the detector triage and carry_dead_detectors, compare the greens and
              walks of a holiday (measure_inputs.holidays) or the day before one with weekend days and holidays, never with
              ordinary weekdays, and leave such days out of the weekdays' normal. A phase that got any green on the holiday
              itself is not told as served less for it. Default: True
            - weekend_history_days (int): How far before the health window the last 4 weekend days a weekend fault is
              compared with may lie; past historical_window_days they come from weekend_history. 0: only the inputs' own
              days. Default: 42
            - usual_greens_without_false_calls (bool): Leave out the days on which a detector of the phase was stuck on or
              counted too high for an hour or more (atspm_detector_minutes, FalseCallMinutes) when a phase's usual greens
              are worked out; with fewer than 3 other days, only a phase with no green at all is told. Default: True
            - carry_skips_lane_closures (bool): carry_dead_detectors leaves out a detector told as a lane closure with no
              count since. Default: True
            - area_event_line_enabled (bool): 3 or more signals within 10 miles with 3 or more zones each stuck on in the
              same hours (fog on cameras) are one line of the Detector Health section, naming the signals, instead of a row
              per detector; needs Latitude and Longitude in signals (area_events). Default: True
            - signal_event_row_enabled (bool): 5 or more detectors on 3 or more phases of a signal stuck on in the same hours
              are one row (area_events). Default: True
            - region_rain_line_enabled (bool): The advance zones of a region that count under 60% of what their phases' other
              detectors give, many at the same time (radar in heavy rain), are one line (area_events). Default: False
            - coordination_clock_check_enabled (bool): Alert a signal whose clock is off against nearby signals' (its
              emergency vehicle calls line up with theirs a fixed time apart, as after a missed clock change); reads
              the stored preempt calls and needs Latitude/Longitude. Default: True
            - coordination_plan_check_enabled (bool): Alert a signal that, on one kind of day, runs another plan, runs
              free or changes plans at other hours than the coordinated signals around it; needs coordination_agg with
              Pattern and CycleLength over six weeks. Groups come from the signals table's optional 'corridor' column
              where a signal has one, else from what the signals run and Latitude/Longitude. Default: False
            - coordination_figures (int): Coordination groups shown per report in a run (new and ongoing each), each
              with its map and one chart per recent day that shows the difference; no table. Alerts of groups not
              shown are not held back as told and come up on later runs. Default: 5
            - delay_rise_check_enabled (bool): Alert a phase whose delay per vehicle rose suddenly against the same hours
              of earlier days of the same kind and still had it the next day of the kind (measure_checks); needs
              approach_delay and arrival_on_green over measure_checks.STEP_LOOKBACK_DAYS. Default: False
            - split_failure_trend_enabled / platoon_ratio_trend_enabled (bool): Each phase's daily split failures or
              platoon ratio against its earlier days of the same kind, a rise that lasted several days
              (measure_checks); needs split_failures or platoon_ratio over historical_window_days, and quietly does
              nothing before 11 weekdays (5 weekend days) of them. The platoon ratio is judged only in coordinated
              hours (coordination_agg: cycle length over 0, plan not 254 or 255) and only from 2026-11-16, when atspm's
              platoon ratio changed (measure_checks.PLATOON_FROM). Default: False
            - split_failure_change_enabled (bool): Alert a phase whose share of failed cycles stepped up by 10 points
              or more and held for the week after (a changepoint, traffic_anomaly.changepoint, a week before against a
              week after; measure_checks.split_failure_change_alerts); told 9 days after the change. Needs
              split_failures over the 23 days before the report day. Default: False
            - delay_change_enabled (bool): The same for delay per vehicle in a period of the day (0-6, 6-10, 10-15,
              15-19, 19-24 h): a rise of 5 s and half or more that held for the week after
              (measure_checks.delay_change_alerts). Needs approach_delay and arrival_on_green over the 23 days before
              the report day. Default: False
            - platoon_ratio_change_enabled (bool): The same for a fall of 0.2 or more in the platoon ratio of
              coordinated hours, from 2026-11-16 (measure_checks.platoon_change_alerts; quiet until a week before and
              after a change exist). Needs platoon_ratio and coordination_agg over the 23 days before the report day.
              Default: False
            - long_wait_check_enabled (bool): A signal with 3 or more long waits in a day over all its phases
              (measure_checks.long_wait_alerts: phase_wait's TotalLongWaits, atspm's called waits over twice the cycle
              length, not passed by and not running free), one row per phase that had one. Default: False
            - measure_check_days (int): Most days those three checks judge in one run: the report day and the earlier
              days the last report did not cover (by the detector health history, as its window), so a Monday run after
              a Friday run judges Friday to Sunday. Without that history, all of them. Default: 3
            - holiday_weeks (list): Weeks, as ('MM-DD', 'MM-DD') first and last days, whose weekdays the delay, split failure
              and platoon ratio checks leave out like holidays, and in which they tell nothing new. Default: [('12-21', '01-03')]
            - missing_data_leave_out_outage_hours (bool): Missing data leaves out the hours in which 30% or more of the
              signal's region had no records, and a signal with no other missing hours. Default: True
            - preempt_timed_out_enabled (bool): Preempt calls terminated due to max presence on 3 or more of the last 7
              days (event 110 in preempt_events). Default: True
            - preempt_track_green_enabled (bool): Those rows also tell how often the track phase (the one green during
              track clearance, from the events) turned green again on the report day with the call still on. Default: True
            - timing_insights_days_with_data (bool): Timing Insights judge each signal on its last six weekdays with
              data; False: on the last six weekdays. Default: True
            - timing_insights_enabled (bool): The Timing Insights section at the end of the report (timing_insights):
              Premature Gap-Out, Maxing Out despite Low Demand, Max Recall despite Detection, Needs More Green, Max Capacity
              and Downstream Bottleneck, judged over the last six weekdays; needs split_failures (with Green_Time) and
              terminations over those days, and uses pedestrian and coordination_agg, and actuations with the detector
              table's count zones for Downstream Bottleneck. Default: False
            - timing_insights_night_enabled (bool): Timing Insights' Maxing Out at Night: a phase running to its
              maximum between 1:00 and 5:00 with almost no vehicles counted (timing_insights.NIGHT_ constants; needs
              split_failures, terminations, the detector table and actuations). Runs without timing_insights_enabled.
              Off until reviewed. Default: False
            - timing_insights_capacity_cycle_enabled (bool): Max Capacity also tells a coordinated signal's cycle in its
              hours at capacity when it is under 140 s (timing_insights.CAPACITY_LONGER_BELOW). Default: True
            - cycle_demand_enabled (bool): Timing Insights' Cycle Longer than Demand: signals that run together on a
              cycle of 90 s or more that even the busiest of them does not need (cycle_demand). Judges whole corridors:
              the signals table's corridor column, else the signal pairs the coordination plan check learns, joined with
              signals within a mile running the same cycle; a corridor with a signal at Max Capacity is never told (the
              busiest signal sets the cycle). Needs split_failures, terminations, coordination_agg and actuations; the
              clearances, walks and coordinated phases (event 152) come from the day's timeline and controller_events.
              Runs without timing_insights_enabled. Default: True
            - poor_progression_check_enabled (bool): Timing Insights' Poor Progression: phase 2 or 6 with a platoon
              ratio of 0.85 or under in coordinated hours (200+ arrivals an hour, the other of the two not at 1.15 or
              over), 2 hours a day on 3 of the last six weekdays. Needs platoon_ratio and coordination_agg (with
              Pattern). Runs without timing_insights_enabled. Default: False
            - timing_insights_rows (int): Rows (each with its chart) per Timing Insights table in each report, new and
              ongoing; new alerts left out are not filed, so they come up on a later run. 0: no limit. Default: 3
            - flash_verification_enabled (bool): Check each flash alarm against the raw events (controller_events: 173,
              174 and green starts 1): a flash the signal kept cycling through (a green within 3 minutes after at least
              half of its onsets) is told as its flash input logging while the signal kept cycling, a review item; a
              flash is urgent only while still on at the end of the data (else a review item, told as over); the same
              flash by 173 and 174 ('Flash - MMU', 'MMU Flash') is told once. With as_of, the Alarms rows of
              signal_problems get Today: still in flash at as_of. Adds Onsets, KeptCycling, Ongoing and OngoingNow to
              'alarms' and a 'grade' ('urgent' / 'review') to each Alarms line. Default: False
            - coordination_holding_enabled (bool): Whether each signal holds its own programmed plan, per cycle, from the
              raw events (controller_events; see coordination_holding): patterns out of step on 20 %+ of their steady
              cycles, with the cause (a walk running past its split, a preempt or TSP), and slow transitions after a plan
              change. One day of data is enough. signal_problems category 'Coordination' (each line with its 'grade') and
              result 'coordination_holding'; no report section. Default: False
            - manual_control_check_enabled, interval_advance_check_enabled, stop_time_check_enabled,
              power_failure_check_enabled, tsp_not_granted_check_enabled,
              tsp_check_out_check_enabled (bool): Checks on controller events from the raw events (controller_events; see
              controller_event_checks), each told for the report day: manual control on (with its interval advances),
              interval advances with manual control off, stop time outside a preempt or flash, repeated or long power
              failures, TSP check-ins never granted where other TSP numbers were,
              and TSP check-ins mostly without a check-out. signal_problems category 'Controller events' (each line
              'review') and result 'controller_event_findings'; no report section. Default: False
            - joke_index (int): Specific joke index. Default: None (auto-cycle by date)
            - custom_logo_path (str): Path to custom logo. Default: None (use ODOT logo)
        """
        self.config = self._set_defaults(config)
    
    def _set_defaults(self, config: dict) -> dict:
        """Set default values for missing config keys."""
        defaults = {
            'historical_window_days': 21,
            'alert_flagging_days': 7,
            'suppress_repeated_alerts': True,
            'alert_suppression_days': 21,
            'include_ongoing_issues': False,
            # Leave out a detector fault that happened once and whose counts since it ended are back to usual
            # (atspm_detector_health.resolved): not shown and not filed, so one that comes back is new. Not in a today-so-far
            # run, which keeps what came and went (user, 2026-12-09: the report is for issues still going on).
            'hide_resolved_faults': False,
            # Keep alerting a vehicle detector that alerted after its last count and has logged nothing since before the
            # health window (so atspm-detector no longer judges it) while its phase runs to max out or force off, or is no
            # longer served (dead_detectors; user, 2026-12-10). One whose phase runs as usual may have been taken out on
            # purpose.
            # Needs atspm_detector_status and dead_detector_inputs.
            'carry_dead_detectors': False,
            # Carry one that never alerted too (it died between two reports' windows). On since 2026-12-14 (user).
            'carry_unalerted_dead_detectors': True,
            # Not one told as a lane closure with no count since. On since 2026-12-29 (user).
            'carry_skips_lane_closures': True,
            # A lasting change in delay per vehicle, split failures or platoon ratio is told only while the latest day of
            # data is still nearer the new level (measure_checks._still_changed; user, 2026-12-09). Not in a today-so-far run.
            'measure_changes_still_on': False,
            **MAXOUT_ALERT_DEFAULTS,
            **MAXOUT_DRAIN_DEFAULTS,
            # Max outs and missing data already some days old when first judged. On since 2026-12-14 (user).
            'maxout_sustained_enabled': True,
            'missing_data_sustained_enabled': True,
            # Missing data: leave out the hours in which 30 % or more of the region had no records. On since 2026-12-29 (user).
            'missing_data_leave_out_outage_hours': True,
            'alert_retention_weeks': 104,
            'figures_per_device': 3,
            # Charts per Ongoing Issues table and report; None: figures_per_device. Preempt charts and coordination groups of
            # the Ongoing Issues have their own (None: ongoing_figures, coordination_figures; 0: none).
            'ongoing_figures': None,
            'ongoing_preempt_figures': None,
            'ongoing_coordination_figures': None,
            'verbosity': 1,
            'phase_skip_alert_threshold': 1,
            'phase_skip_retention_days': 14,
            'alert_recency_days': DEFAULT_ALERT_RECENCY_DAYS,
            # Trailing days of phase wait drawn on each chart.
            'phase_skip_new_chart_days': 1,
            'phase_skip_ongoing_chart_days': 7,
            'max_table_rows': 10,
            'clearance_yellow_min_seconds': 3.5,
            'clearance_red_min_seconds': 0.5,
            'clearance_tolerance_seconds': 0.1,
            'clearance_invalid_event_cushion_seconds': 30,
            'filter_stoptime': True,
            'clearance_stop_event_classes': ['Stop Time Input', 'Preempt'],
            'clearance_flash_event_classes': list(FLASH_EVENT_CLASSES),
            'clearance_flash_cushion_seconds': 600,
            # A phase yellow or red whose usual duration is over the MUTCD maximum. On since 2026-12-10 (user).
            'clearance_max_enabled': True,
            'clearance_yellow_max_seconds': 6.0,
            'clearance_red_max_seconds': 6.0,
            'overlap_missing_red_tolerance_seconds': 0.2,
            'overlap_dual_indications_enabled': False,
            'overlap_dual_indication_phases': [],
            'known_logging_errors': {},
            'general_phase_conflicts_enabled': False,
            'general_phase_conflict_excluded_signals': [],
            'general_phase_conflict_excluded_device_ids': [],
            'overlap_conflicts_enabled': False,
            'overlap_conflict_numbers': [],
            'overlap_conflict_excluded_signals': [],
            'overlap_conflict_excluded_device_ids': [],
            'same_movement_color_conflicts_enabled': False,
            'overlap_fixed_median_max_seconds': 6.0,
            'overlap_fixed_within_seconds': 2.0,
            'overlap_fixed_within_ratio': 0.95,
            'signal_focus_signals': 3,
            'signal_focus_related_only': True,
            'signal_focus_charts_per_signal': 10,
            'table_row_limits': {},
            # Report length (signals per table, each report): see table_limits.
            'data_only_table_signals': 10,
            'phase_skip_table_signals': 5,
            'alarm_table_signals': 10,
            # What counts as one alarm, and power outages (alarm_processing). On since 2026-12-29 (user).
            **ALARM_DEFAULTS,
            'alarm_flash_time_enabled': True,
            'ongoing_rotation_enabled': True,
            # Ranks the health tables by urgency. Off until approved.
            'detector_triage_enabled': False,
            # What the triage compares with (detector_triage). On since 2026-12-29 (user).
            'holidays_compared_with_weekends': True,
            'weekend_history_days': WEEKEND_HISTORY_DAYS,
            'usual_greens_without_false_calls': True,
            # One line for a fault over an area, one row for one over a signal (area_events). On since 2026-12-29 (user).
            'area_event_line_enabled': True,
            'signal_event_row_enabled': True,
            # Radar losing vehicles in the rain: off, seen on too few wet days.
            'region_rain_line_enabled': False,
            'joke_index': None,
            'custom_logo_path': None,
            # Preempt numbers that are railroad preempts. Rail calls get the
            # longer stuck-on limit; None holds every preempt to the rail limit.
            'preempt_rail_numbers': None,
            # Cascade review of preempt alerts needs Latitude/Longitude on the
            # signals table; without them it is skipped.
            'preempt_cascade_enabled': True,
            'preempt_cascade_max_miles': 2.0,
            'preempt_cascade_min_mph': 20.0,
            'preempt_cascade_max_mph': 45.0,
            # False Calls: an input with most of its calls at the shortest call length, not seen at nearby
            # signals. Also drops an Increase whose calls nearby signals saw (real traffic) and marks the usual
            # call lengths on the charts. Needs the cascade review.
            'preempt_false_calls_enabled': True,
            # Timed Out: a preempt call terminated due to max presence while it was still on (event 110 in
            # preempt_events), on 3 or more of the last 7 days. On since 2026-12-10 (user).
            'preempt_timed_out_enabled': True,
            # Its row also counts how often the track phase turned green again that day with the preempt call still on.
            # On since 2026-12-29 (user).
            'preempt_track_green_enabled': True,
            # Preempt alert charts per region (alerts and information each).
            'preempt_figures': 6,
            # Controller clocks off against nearby signals, from the stored preempt calls: approved 2026-11-16.
            'coordination_clock_check_enabled': True,
            # Coordination plans set wrong against the signal's group: needs coordination_agg with Pattern and
            # CycleLength over COORDINATION_HISTORY_DAYS and signal coordinates. Off until approved.
            'coordination_plan_check_enabled': False,
            # Plan check: also judge signals that sit between two signals of a group while running none of its plans
            # (free all day in the middle of a corridor). Off until reviewed.
            'coordination_position_check_enabled': False,
            # Coordination groups shown per report in a run (new and ongoing each), each with its map and charts; the
            # rest wait for a later run and are not held back as told until they are shown.
            'coordination_figures': 5,
            # Checks on atspm's per-phase measures. Off until approved.
            'delay_rise_check_enabled': False,
            'split_failure_trend_enabled': False,
            'platoon_ratio_trend_enabled': False,
            'split_failure_change_enabled': False,
            'delay_change_enabled': False,
            'platoon_ratio_change_enabled': False,
            'long_wait_check_enabled': False,
            'measure_check_days': 3,
            # Weeks whose weekdays the measure trends leave out and in which they tell nothing, as (first, last) month-day.
            # They are no holidays: reports go out on them. On since 2026-12-29 (user); () for none.
            'holiday_weeks': measure_inputs.HOLIDAY_WEEKS,
            # Timing Insights: off until approved.
            timing_insights.CONFIG_SWITCH: False,
            timing_insights.ROWS_CONFIG: 3,
            # Timing Insights' Maxing Out at Night, Cycle Longer than Demand (on) and Poor Progression, each its own switch.
            **timing_insights.CHECK_DEFAULTS,
            timing_insights.CAPACITY_CYCLE_CONFIG: True,       # on since 2026-12-10 (user)
            # Judge each signal on its last six weekdays with data, not the last six weekdays. On since 2026-12-29 (user).
            timing_insights.DAYS_CONFIG: True,
            # Checks on the raw controller events (controller_events). Off until approved.
            'flash_verification_enabled': True,
            coordination_holding.CONFIG_SWITCH: True,
            # Coordination holding: name a walk that runs past its split nearly every cycle as the cause (see
            # coordination_holding.WALK_EVERY_CYCLE_SHARE). On since 2026-12-10 (user).
            'coordination_walk_every_cycle_enabled': True,
            # Checks on controller events (controller_event_checks): manual control, interval advance, stop time, power
            # failures, TSP. Off until approved.
            **{switch: False for switch in controller_event_checks.CHECKS},
            'report_title': 'Signal Health Report',
            'all_regions_label': 'All Regions',
        }
        return {**defaults, **config}
    
    def generate(self, *args, **kwargs) -> dict:
        """See _generate. A today-so-far run (is_today_so_far) runs with TODAY_SO_FAR_OFF switched off."""
        if not is_today_so_far(kwargs.get('report_date'), kwargs.get('as_of')):
            return self._generate(*args, **kwargs)
        config = self.config
        self.config = {**config, **TODAY_SO_FAR_OFF}
        try:
            return self._generate(*args, **kwargs)
        finally:
            self.config = config

    def _generate(
        self,
        signals: TableLike,  # REQUIRED
        terminations: Optional[TableLike] = None,
        detector_counts: Optional[TableLike] = None,
        has_data: Optional[TableLike] = None,
        pedestrian: Optional[TableLike] = None,
        phase_wait: Optional[TableLike] = None,
        coordination_agg: Optional[TableLike] = None,
        timeline: Optional[TableLike] = None,
        unmatched_events: Optional[TableLike] = None,
        past_alerts: Optional[Dict[str, pd.DataFrame]] = None,
        alarm_history: Optional[pd.DataFrame] = None,
        preempt_history: Optional[pd.DataFrame] = None,
        device_days: Optional[TableLike] = None,
        preempt_calls: Optional[pd.DataFrame] = None,
        preempt_events: Optional[TableLike] = None,
        atspm_detector_findings: Optional[TableLike] = None,
        atspm_detector_minutes: Optional[pd.DataFrame] = None,
        atspm_detector_status: Optional[pd.DataFrame] = None,
        atspm_detector_config: Optional[pd.DataFrame] = None,
        ped_press_counts: Optional[TableLike] = None,
        atspm_ped_inputs: Optional[pd.DataFrame] = None,
        detector_usual_counts: Optional[TableLike] = None,
        dead_detector_inputs: Optional[dict] = None,
        weekend_history: Optional[dict] = None,
        expected_data_end=None,
        split_failures: Optional[TableLike] = None,
        arrival_on_green: Optional[TableLike] = None,
        platoon_ratio: Optional[TableLike] = None,
        approach_delay: Optional[TableLike] = None,
        ongoing_last_shown: Optional[pd.DataFrame] = None,
        actuations: Optional[TableLike] = None,
        controller_events: Optional[TableLike] = None,
        report_date=None,
        as_of=None,
        analytics_only: bool = False,
    ) -> dict:
        """
        Generate reports from provided pandas DataFrames or DuckDB relations.
        
        Args:
            signals: REQUIRED. Signal metadata with columns: DeviceId, Name, Region.
                Can be a pandas DataFrame or DuckDB relation.
            terminations: Phase termination data with columns:
                TimeStamp, DeviceId, Phase, Total, PerformanceMeasure
            detector_counts: 15-minute detector actuation counts with columns
                TimeStamp, DeviceId, Detector, Total, covering at least the
                atspm-detector health window. Only used to draw the Detector
                Health charts.
            has_data: Data availability records with columns:
                TimeStamp, DeviceId (one row per 15-minute bin a signal reported in).
                Also keeps the preempt cascade and duration checks from reading an
                outage as missed or stuck calls, so it should span the preempt calls.
            pedestrian: Pedestrian phase data with columns:
                TimeStamp, DeviceId, Phase, PedServices, PedActuation. Read by the detector
                triage, the ped button charts (walks) and their sparklines' usual presses; it raises no alerts of its own.
            phase_wait: Phase wait data with columns:
                TimeStamp, DeviceId, Phase, AvgPhaseWait, MaxPhaseWait, TotalSkips
            coordination_agg: Coordination aggregation data with columns:
                TimeStamp, DeviceId, ActualCycleLength
                (15-minute bin aggregated data for cycle length plotting). The coordination plan check also needs
                Pattern and CycleLength over six weeks (COORDINATION_HISTORY_DAYS); the phase skip charts then
                draw only the span phase_wait covers.
            timeline: ATSPM timeline data with columns:
                DeviceId, StartTime, EndTime, Duration, IsValid, EventClass, EventValue
                Usually the report day alone. The latest day present is the report
                day and is the only day the clearance and conflict checks look at;
                the alarm and preempt counters use every day present, so passing
                up to six weeks (older days trimmed to alarm and Preempt rows is
                fine) rebuilds those counts each run with no history to persist.
            unmatched_events: atspm's unmatched_events (TimeStamp, DeviceId, EventId, Parameter) as the report day's
                data ended: an indication interval still open then (a green, yellow or red with no end yet) counts as
                invalid from its start to the end of the day for the conflict and overlap checks, as a dropped event
                just before midnight leaves one running (phase_conflict_processing.open_intervals).
            alarm_history: Accumulated daily controller alarm counts with columns:
                DeviceId, AlarmType, Date, Count, LatestAlarm. For callers that
                pass one day of timeline: six-week totals are carried across runs
                here. Days present in the timeline replace the matching history rows.
            preempt_history: Accumulated daily preempt call counts with columns:
                DeviceId, Preempt, Date, Count, ValidCount, TotalDuration, MaxDuration.
                Carried across runs like alarm_history; the preempt frequency
                baseline is built from it.
            device_days: Which days each signal reported data, columns DeviceId, Date.
                Only needed with a multi-day timeline whose older days were trimmed:
                the preempt check treats a reported day with no calls as zero, and
                without this it infers reported days from each day's timeline span.
            preempt_calls: Stored preempt calls with columns DeviceId, Preempt,
                StartTime, Duration, IsValid, carried across runs like
                preempt_history (returned as 'updated_preempt_calls'). Used to
                learn preempt cascades between neighbouring signals and to check
                call durations. Signals need Latitude/Longitude for the cascades.
                Each call gets a Class (emergency vehicle, TSP, bus call that ran as
                a preempt, rail, unclassified), which the returned record carries.
            preempt_events: Raw preempt events (DeviceId, TimeStamp, EventId,
                Parameter = the preempt number) over the days of the stored calls:
                at least 105 (preempt entry), and 112 (TSP check-in) where logged.
                They tell a bus call that ran as a full preempt (an entry) from a
                TSP request. Without them a burst of short pulses is taken as TSP.
            atspm_detector_findings: atspm-detector's findings table for vehicle
                detectors and ped buttons together, one row per finding (no row =
                no finding): DeviceId, DetectorType (Vehicle or Ped), Detector,
                Start, End, Label, Confidence, Detail. A detector or button is
                reported when its bad minutes (Confidence 0.8 or more) or, more
                slowly, its suspect minutes (0.5 to under 0.8) add up (running
                totals over atspm_detector_minutes and this window), or at once
                for a finding with no time of its own at Confidence 0.8 or more.
                Lane closures of an hour or more and timing plan changes are
                listed as information, closures every run, and so are ped set-up
                issues. Vehicle rows go in the Detector Health section, ped rows
                in the Pedestrian Button Health section. The report day (latest
                timeline day, else the last finding's day) is the alert date. An
                empty table is a run that found nothing: clean days lower the
                running totals. None is a run without a health check.
            atspm_detector_minutes: Stored daily minutes per detector (DeviceId,
                DetectorType, Detector, Date, BadMinutes, SuspectMinutes), carried
                across runs like alarm_history (returned as
                'updated_atspm_detector_minutes').
            atspm_detector_status: atspm-detector's status table of the same run
                (DeviceId, DetectorType, Detector, ...): the detectors it judged. It
                judges only detectors with events in its window; one it did not
                judge keeps its stored minutes. None counts every stored detector
                without a finding as clean.
            atspm_detector_config: The detector table the health run read
                (DeviceId, Detector, phase, function, lanes). The findings table
                names no phase, so this puts 'Ph6 Advance' in the tables and groups
                the charts by phase. Without it they name the detector only.
            ped_press_counts: Presses per 15 minutes of ped inputs (TimeStamp,
                DeviceId, Detector = the input, Total) over the health window. Only
                used to draw the Pedestrian Button Health charts and their sparklines.
            expected_data_end: When the data should end (the midnight after the last day the report covers), to tell when the
                source stopped being updated. By default the end of the day most signals last reported on.
            atspm_ped_inputs: The phase each ped input calls (DeviceId, Input, Phase), from
                atspm-detector's ped health. Needed to rank ped buttons with the detectors.
            detector_usual_counts: What each detector usually counts (DeviceId, Detector,
                weekend, clock, Total), the traffic weights of the detector triage; see
                detector_triage.usual_detector_counts. Without it the triage reads them
                off detector_counts, which only reach over the health window.
            dead_detector_inputs: For carry_dead_detectors: 'last_counts' (DeviceId,
                Detector, LastCount: the end of each detector's last 15-minute bin with a
                count; for carry_unalerted_dead_detectors also DailyCount: its average
                count on the days it counted), and 'terminations' and 'has_data' reaching back before those
                counts (a detector dead for weeks is judged against the weeks before it
                died), at least for the signals with a detector silent since before the
                health window.
            weekend_history: For weekend_history_days: 'terminations', 'has_data',
                'pedestrian' and 'phase_wait' as above, of the weekend days and holidays
                before those inputs' first day (weekend_history_days before the health
                window), at least for the signals with a finding. Without it a weekend
                fault is compared with the weekend days the inputs hold.
            split_failures, arrival_on_green, platoon_ratio, approach_delay: atspm's
                per-phase measures in 15-minute bins, each optional; a check or chart that
                needs one is left out without it. A DuckDB relation is filtered to the
                signals and days needed before anything is read, so weeks can be passed.
                Hours whose zones had a known fault (health findings, timeline Stuck On
                and Erratic, atspm_detector_minutes) are never used.
                - split_failures: TimeStamp, DeviceId, Phase, Split_Failure (cycles
                  failed), Cycles (cycles ended in the bin), Green_Occupancy and
                  Red_Occupancy (0-1), from the stop-bar zones. The split failure trend
                  (historical_window_days) and the phase timing checks (the report day and
                  the two earlier days of its kind, up to three weeks back).
                - arrival_on_green: TimeStamp, DeviceId, Phase, Total_Actuations (vehicles
                  from the advance zones reaching the stop bar), Percent_AOG (0-1).
                - approach_delay: TimeStamp, DeviceId, Phase, Delay_Seconds (measured),
                  Queued_Delay_Seconds (estimated) and optionally Queue_Delay_Seconds (the
                  whole delay by atspm 3.1's Queue Model, queue_model=True), seconds summed
                  over the bin's vehicles. The delay is Queue_Delay_Seconds where present,
                  else (also on a row where it is NULL) Delay_Seconds + Queued_Delay_Seconds.
                  With arrival_on_green: delay per vehicle = SUM(delay) /
                  SUM(Total_Actuations), bins joined first. Told
                  in the detector triage's Impact (wait_days before its window), drawn on
                  the coordination impact charts (as many days as given, three weeks is
                  enough) and judged by the delay rise check (STEP_LOOKBACK_DAYS).
                - platoon_ratio: TimeStamp, DeviceId, Phase, Total_Actuations,
                  Green_Actuations, Green_Seconds (seconds of green in the bin); never
                  averaged over bins: SUM(Green_Actuations) / SUM(Total_Actuations) /
                  (SUM(Green_Seconds) / (bins x 900)). Supporting evidence of the delay
                  rise check, and the platoon ratio trend (historical_window_days).
            past_alerts: Dict of alert_type -> DataFrame for suppression.
                Keys: 'maxout', 'missing_data',
                      'phase_skips', 'clearance_intervals', 'overlap_dual_indications',
                      'general_phase_conflicts', 'overlap_conflicts', 'system_outages',
                      'preempts', 'atspm_detector_health', 'coordination'
            ongoing_last_shown: When each ongoing alert was last shown in an Ongoing table (AlertType, Key = its id
                columns joined by '|', LastShown), for the rotation (ongoing_rotation_enabled); returned updated as
                'updated_ongoing_last_shown'. None: nothing shown yet.
            actuations: 15-minute detector counts (TimeStamp, DeviceId, Detector, Total) over the Timing Insights'
                weekdays, for Downstream Bottleneck; only the detector table's count zones (Function 'Count') are read.
            controller_events: Raw controller events (DeviceId, TimeStamp, EventId, Parameter), only read by the checks
                switched on that need them: flash_verification_enabled (173, 174 and 1 over the report day, and up to
                as_of for Today) and coordination_holding_enabled (coordination_holding.EVENT_IDS over the report day, and
                the plan events 131-149 of the day before), and each check of controller_event_checks (its events over the
                report day and the day before). A DuckDB relation is queried on its own connection, so only
                the findings are read.
            report_date: The day the report covers (a date). By default the latest timeline day (else the day after the
                latest has_data day, less one). Given, every input is cut at the midnight after it, so rows from later days
                never change what the report finds, and expected_data_end defaults to that midnight.
            as_of: With report_date, when the run looks from (the time of the data the inputs reach, wall clock as the data):
                the rows from the report day's end up to it only say whether each problem still shows today, in the 'Today'
                column of signal_problems (today.today_flags: max outs, phase skips, missing data; None where that cannot
                be told). Without as_of signal_problems has no Today column.
            analytics_only: Analyse only: no charts and no PDF ('reports' is empty), and every 'updated_*' state is the
                one passed in, unchanged, so a run between two reports never files, suppresses or rotates anything. The
                alerts and signal_problems are those a report run on the same inputs would give.

        Returns:
            dict with keys:
                - 'reports': Dict[str, BytesIO] - region name -> PDF bytes (empty if no alerts)
                - 'alerts': Dict[str, pd.DataFrame] - alert type -> alert DataFrame
                    Keys: 'maxout', 'missing_data',
                          'phase_skips', 'clearance_intervals', 'overlap_dual_indications',
                          'general_phase_conflicts', 'overlap_conflicts', 'system_outages',
                          'preempts', 'atspm_detector_health', 'coordination'
                - 'ongoing_alerts': Dict[str, pd.DataFrame] - repeat alerts suppression
                    removed, carrying an OngoingSince column; empty unless
                    include_ongoing_issues is set. With the rotation, only the ones the reports show
                - 'updated_past_alerts': Dict[str, pd.DataFrame] - for next run's suppression
                - 'updated_ongoing_last_shown': pd.DataFrame - for next run's rotation (unchanged on a run without
                    Ongoing Issues)
                - 'updated_alarm_history': pd.DataFrame - for next run's alarm totals
                - 'updated_preempt_history': pd.DataFrame - for next run's preempt baseline
                - 'updated_preempt_calls': pd.DataFrame - for next run's cascade and duration checks
                - 'updated_atspm_detector_minutes': pd.DataFrame - for next run's detector health running totals
                - 'preempt_cascade_links': pd.DataFrame - cascade patterns learned this run
                - 'overruled_preempt_alerts': pd.DataFrame - frequency alerts the cascade review dropped
                - 'alarms': pd.DataFrame - controller alarms listed this run
                - 'power_outages': pd.DataFrame - signals of a region that started up together on the report day
                  (Region, Start, End, DeviceIds, Signals)
                - 'data_stopped_at': pd.Timestamp or None - when the data stopped for the whole network, if it did
                - 'signal_focus': Dict[str, pd.DataFrame] - report (region or 'All Regions') -> its Signal Focus rows
                - 'signal_problems': pd.DataFrame - every signal's problems, one row per area (signal_focus.PROBLEM_COLUMNS:
                    Category, Points = its severity counting new alerts only, Lines = what to tell), new and held back alike
                - 'silent_ped_phases': pd.DataFrame - with the detector triage, ped phases with no press at all that normally
                    get many: for review, not alerts, as a button with no press is not on the ped health list
                - 'hourly_data': Dict[str, pd.DataFrame] - intermediate hourly aggregates
                    Keys: 'maxout_hourly', and with has_data 'missing_hourly' (DeviceId, TimeStamp,
                    MissingData: the share of each hour's 15-minute records missing over the last 7 days) and 'outage_hourly'
                    (the same per Region over every day), which the system outage table shows, and 'missing_hourly_own'
                    ('missing_hourly' without the hours the region was out), which the missing data tables and charts show
        """
        # Validate required input
        if _is_empty(signals):
            raise ValueError("'signals' is required and cannot be None or empty")
        
        # Normalize DeviceId to string in all inputs
        signals = _normalize_deviceid(signals)
        terminations = _normalize_deviceid(terminations)
        detector_counts = _normalize_deviceid(detector_counts)
        has_data = _normalize_deviceid(has_data)
        pedestrian = _normalize_deviceid(pedestrian)
        phase_wait = _normalize_deviceid(phase_wait)
        coordination_agg = _normalize_deviceid(coordination_agg)
        timeline = _normalize_deviceid(timeline)
        device_days = _normalize_deviceid(device_days)
        preempt_events = _normalize_deviceid(preempt_events)
        atspm_detector_findings = _normalize_deviceid(atspm_detector_findings)
        ped_press_counts = _normalize_deviceid(ped_press_counts)
        atspm_ped_inputs = _normalize_deviceid(atspm_ped_inputs)
        detector_usual_counts = _normalize_deviceid(detector_usual_counts)
        controller_events = _normalize_deviceid(controller_events)
        split_failures, arrival_on_green, platoon_ratio, approach_delay = (
            _normalize_deviceid(table) if measure_inputs.present(table) else None
            for table in (split_failures, arrival_on_green, platoon_ratio, approach_delay))

        # Convert signals to pandas (needed for downstream operations)
        signals = _to_pandas(signals)

        # The state passed in, returned unchanged by an analytics-only run.
        state_in = {'past_alerts': dict(past_alerts) if past_alerts is not None else None, 'ongoing_last_shown': ongoing_last_shown, 'alarm_history': alarm_history,
                    'preempt_history': preempt_history, 'preempt_calls': preempt_calls,
                    'atspm_detector_minutes': atspm_detector_minutes}

        # An explicit report day: everything after it is cut, kept only to tell what still shows today (as_of).
        # Today so far (report_date is as_of's day): what today's hours up to as_of show (is_today_so_far).
        report_end, today_inputs = None, None
        today_so_far = is_today_so_far(report_date, as_of)
        if today_so_far and not analytics_only:
            raise ValueError("A run on today so far (report_date is as_of's day) is analytics_only: no report of part of a day")
        day_end = None
        if report_date is not None:
            report_end = pd.Timestamp(report_date).normalize() + pd.Timedelta(days=1)
            # today so far: the day's data up to as_of's bin; else the whole report day
            cut = pd.Timestamp(as_of).floor(f'{today_check.BIN_MINUTES}min') if today_so_far else report_end
            if today_so_far and not _is_empty(has_data):
                # where the data reaches (the last bins come in a little after their time), so nothing reads as missing
                # that is only not in yet
                newest = pd.to_datetime(_to_pandas(has_data)['TimeStamp'], errors='coerce').max()
                if pd.notna(newest):
                    newest = newest.tz_localize(None) if newest.tzinfo else newest
                    cut = min(cut, newest.floor(f'{today_check.BIN_MINUTES}min')
                              + pd.Timedelta(minutes=today_check.BIN_MINUTES))
            if today_so_far:
                # at least a bin of today
                cut = max(cut, pd.Timestamp(report_date).normalize() + pd.Timedelta(minutes=today_check.BIN_MINUTES))
                day_end = cut - cut.normalize()
            if expected_data_end is None or today_so_far:
                expected_data_end = cut.to_pydatetime()
            if not today_so_far and as_of is not None and today_check.window(report_end, as_of) is not None:
                today_inputs = {'terminations': terminations, 'phase_wait': phase_wait, 'has_data': has_data}
            terminations = _before(terminations, 'TimeStamp', cut)
            detector_counts = _before(detector_counts, 'TimeStamp', cut)
            has_data = _before(has_data, 'TimeStamp', cut)
            pedestrian = _before(pedestrian, 'TimeStamp', cut)
            phase_wait = _before(phase_wait, 'TimeStamp', cut)
            coordination_agg = _before(coordination_agg, 'TimeStamp', cut)
            timeline = _before(timeline, 'StartTime', cut)
            if today_so_far and timeline is not None and not _is_empty(timeline):
                # an interval still going at as_of is not known yet (a replay of a past day would read its end)
                timeline = _to_pandas(timeline)
                ends = pd.to_datetime(timeline['EndTime'], errors='coerce')
                if getattr(ends.dt, 'tz', None) is not None:
                    ends = ends.dt.tz_localize(None)
                timeline = timeline[~(ends > cut)]
            device_days = _before(device_days, 'Date', cut)
            preempt_events = _before(preempt_events, 'TimeStamp', cut)
            atspm_detector_findings = _before(atspm_detector_findings, 'Start', cut)
            ped_press_counts = _before(ped_press_counts, 'TimeStamp', cut)
            actuations = _before(actuations, 'TimeStamp', cut)
            split_failures, arrival_on_green, platoon_ratio, approach_delay = (
                _before(table, 'TimeStamp', cut) for table in (split_failures, arrival_on_green, platoon_ratio, approach_delay))

        # Latest day = report day for the clearance and conflict checks; every day
        # feeds the alarm and preempt counters (see _split_timeline_days).
        timeline_latest, report_day = None, None
        if not _is_empty(timeline):
            timeline, timeline_latest, report_day = _split_timeline_days(_to_pandas(timeline))
        if report_end is not None:
            report_day = report_end - pd.Timedelta(days=1)
            if timeline_latest is not None:
                timeline_latest = timeline_latest.iloc[0:0] if timeline is None else timeline[
                    pd.to_datetime(timeline['StartTime'], errors='coerce') >= report_day]
        device_days = _to_pandas(device_days) if not _is_empty(device_days) else None
        today = self.report_today = _report_today(report_day, has_data)
        reset_base_map()   # a base map that failed in an earlier report is tried again
        
        verbosity = self.config['verbosity']
        log_message("Starting signal analysis...", 1, verbosity)
        
        # Initialize past alerts if not provided. Today so far holds nothing back: what shows today is told, a problem
        # the report told too included (the application shows them once), so a repeat is never lost.
        if past_alerts is None or today_so_far:
            past_alerts = {}
        for alert_type in ALERT_CONFIG:
            if alert_type not in past_alerts:
                past_alerts[alert_type] = pd.DataFrame()
        past_alerts = dict(past_alerts)
        past_alerts['preempts'] = _preempt_alert_classes(past_alerts['preempts'], self.config['preempt_rail_numbers'])
        # History from before ped health holds vehicle detectors only.
        past_health = past_alerts[ATSPM_DETECTOR_HEALTH]
        if not past_health.empty and 'DetectorType' not in past_health.columns:
            past_alerts[ATSPM_DETECTOR_HEALTH] = past_health.assign(DetectorType=ATSPM_VEHICLE)
        
        # Initialize result containers
        new_alerts = {}
        hourly_data = {}

        # The source itself can stop being updated: nothing after that is missing data, and a fault's end there is only the data's.
        data_stopped_at = detect_feed_stop(has_data, expected_data_end) if not _is_empty(has_data) else None
        if data_stopped_at is not None:
            log_message(f"Data stopped updating at {data_stopped_at}", 1, verbosity)
        
        # Process maxout data if provided
        if not _is_empty(terminations):
            log_message("Processing max out data...", 1, verbosity)
            maxout_daily, maxout_hourly = process_maxout_data(terminations, day_end=day_end)
            hourly_data['maxout_hourly'] = _to_pandas(maxout_hourly)
            log_message(f"Processed max out data. Shape: {_get_shape_str(maxout_daily)}", 1, verbosity)
            
            log_message("Calculating CUSUM statistics for maxout...", 1, verbosity)
            def maxout_alerts(sustained=False):
                found = alert(cusum(maxout_daily, k_value=1, baseline_gap_days=SUSTAINED_GAP_DAYS if sustained else 0),
                              self._maxout_thresholds(), self.config['alert_recency_days'], sustained=sustained)
                if self.config['maxout_drain_enabled']:
                    found = drain_maxout_alerts(
                        found, terminations, self.config['maxout_drain_per_hour'],
                        self.config['maxout_drain_threshold'], self.config['alert_recency_days'],
                        hours=24 if day_end is None else int(day_end // pd.Timedelta(hours=1)))
                return found

            new_alerts['maxout'] = maxout_alerts()
            if self.config['maxout_sustained_enabled']:
                new_alerts['maxout'] = add_sustained_alerts(new_alerts['maxout'], maxout_alerts(sustained=True))
        else:
            new_alerts['maxout'] = pd.DataFrame()
            hourly_data['maxout_hourly'] = pd.DataFrame()
        
        # Process missing data if provided
        if not _is_empty(has_data):
            log_message("Processing missing data...", 1, verbosity)
            missing_data = process_missing_data(has_data, data_stopped_at, day_end=day_end)
            log_message(f"Processed missing data. Shape: {_get_shape_str(missing_data)}", 1, verbosity)
            
            # Filter out dates with system-wide missing data: a region-day whose
            # signals average 30% or more missing is a system outage, reported on
            # its own and kept out of the per-signal check.
            missing_data_filtered = run_sql("""
                WITH valid_date_regions AS (
                    SELECT md.Date, s.Region
                    FROM md JOIN sig AS s ON md.DeviceId = s.DeviceId
                    GROUP BY 1, 2
                    HAVING AVG(md.MissingData) < 0.3
                ),
                valid_combos AS (
                    SELECT v.Date, s.DeviceId
                    FROM valid_date_regions AS v JOIN sig AS s ON v.Region = s.Region
                )
                SELECT md.DeviceId, md.Date, md.MissingData
                FROM md JOIN valid_combos AS v ON md.DeviceId = v.DeviceId AND md.Date = v.Date
                ORDER BY md.Date, md.DeviceId
            """, single_thread=True, md=missing_data, sig=signals)

            # Get system outages (dates/regions where avg missing data >= 0.3)
            system_outages = run_sql("""
                SELECT md.Date, s.Region, AVG(md.MissingData) AS MissingData,
                       (SELECT MAX(Date) FROM md) AS LatestDataDay
                FROM md JOIN sig AS s ON md.DeviceId = s.DeviceId
                GROUP BY 1, 2
                HAVING AVG(md.MissingData) >= 0.3
                ORDER BY 1, 2
            """, single_thread=True, md=missing_data, sig=signals)

            log_message("Calculating CUSUM statistics for missing data...", 1, verbosity)
            t_missing_data = cusum(missing_data_filtered, k_value=1)
            new_alerts['missing_data'] = alert(
                t_missing_data, recency_days=self.config['alert_recency_days']
            )
            if self.config['missing_data_sustained_enabled']:
                new_alerts['missing_data'] = add_sustained_alerts(new_alerts['missing_data'], alert(
                    cusum(missing_data_filtered, k_value=1, baseline_gap_days=SUSTAINED_GAP_DAYS),
                    recency_days=self.config['alert_recency_days'], sustained=True))
            new_alerts['system_outages'] = system_outages
            # What the report shows of them, hour by hour: where in time the data went missing. The alerts stay daily.
            hourly_data['missing_hourly'] = missing_data_by_hour(has_data, data_stopped_at)
            hourly_data['outage_hourly'] = region_missing_by_hour(has_data, signals, data_stopped_at)
            # The missing data tables and charts show the signal's own hours; the other charts leave every hour without data blank.
            hourly_data['missing_hourly_own'] = hourly_data['missing_hourly']
            if self.config['missing_data_leave_out_outage_hours']:
                hourly_data['missing_hourly_own'] = own_missing_hours(
                    hourly_data['missing_hourly'], hourly_data['outage_hourly'], signals)
                new_alerts['missing_data'] = without_outage_only(
                    new_alerts['missing_data'], hourly_data['missing_hourly'], hourly_data['missing_hourly_own'])
        else:
            new_alerts['missing_data'] = pd.DataFrame()
            new_alerts['system_outages'] = pd.DataFrame()
        
        # Process phase wait data if provided
        if not _is_empty(phase_wait):
            log_message("Processing phase wait data...", 1, verbosity)
            
            phase_coordination = coordination_agg
            if self.config['coordination_plan_check_enabled'] and not _is_empty(coordination_agg):
                # The plan check reads weeks of coordination_agg; the cycle line under the phase waits covers their span.
                phase_coordination = run_sql("SELECT * FROM c WHERE TimeStamp >= (SELECT min(TimeStamp) FROM w)",
                                             c=coordination_agg, w=phase_wait)
            phase_skip_waits, phase_skip_alert_rows, cycle_length_data = process_phase_wait_data(
                phase_wait,
                phase_coordination
            )
            
            # Convert to pandas for downstream processing
            phase_skip_waits_pd = _to_pandas(phase_skip_waits)
            phase_skip_alert_rows_pd = _to_pandas(phase_skip_alert_rows)
            cycle_length_data_pd = _to_pandas(cycle_length_data)
            
            # Apply retention to phase skip alert rows
            if self.config['phase_skip_retention_days'] > 0 and 'Date' in phase_skip_alert_rows_pd.columns:
                cutoff_datetime = (today - pd.Timedelta(days=self.config['phase_skip_retention_days'])).to_pydatetime()
                # Coerce to pandas datetime for robust comparisons, including empty frames.
                phase_skip_dates = pd.to_datetime(phase_skip_alert_rows_pd['Date'], errors='coerce').dt.tz_localize(None)
                phase_skip_alert_rows_pd = phase_skip_alert_rows_pd[phase_skip_dates >= cutoff_datetime]
            
            # Summarize and generate alerts
            phase_skip_summary, phase_skip_alert_candidates = self._summarize_phase_skip_alerts(
                phase_skip_alert_rows_pd,
                self.config['phase_skip_alert_threshold']
            )
            new_alerts['phase_skips'] = phase_skip_alert_candidates
            
            # Store for report generation
            self.phase_skip_waits = phase_skip_waits_pd
            self.phase_skip_all_rows = phase_skip_alert_rows_pd
            self.phase_skip_summary = phase_skip_summary
            self.cycle_length_data = cycle_length_data_pd
        else:
            new_alerts['phase_skips'] = pd.DataFrame()
            self.phase_skip_waits = pd.DataFrame()
            self.phase_skip_all_rows = pd.DataFrame()
            self.phase_skip_summary = pd.DataFrame()
            self.cycle_length_data = pd.DataFrame()

        # Process clearance interval data if provided
        if not _is_empty(timeline_latest):
            log_message("Processing clearance interval data...", 1, verbosity)
            clearance_alerts = process_clearance_intervals(timeline_latest, self.config)
            new_alerts['clearance_intervals'] = clearance_alerts
            log_message(f"Processed clearance interval data. Shape: {clearance_alerts.shape}", 1, verbosity)
        else:
            new_alerts['clearance_intervals'] = pd.DataFrame()

        # Controller alarms are deliberately kept out of `new_alerts`: they are
        # never suppressed against past alerts. The section is self-clearing
        # because a pair is only listed when it alarmed again on the report day.
        log_message("Processing controller alarms...", 1, verbosity)
        alarms_until = pd.Timestamp(as_of) if today_so_far else (
            report_day + pd.Timedelta(days=1) if report_day is not None else None)
        daily_alarms = summarize_daily_alarms(
            timeline, self.config['manual_flash_min_seconds'], self.config['cycle_fault_gap_seconds'],
            until=alarms_until, reported=_reported_days(has_data))
        updated_alarm_history = update_alarm_history(
            daily_alarms,
            alarm_history if alarm_history is not None else pd.DataFrame(),
            verbosity=verbosity,
            recomputed=alarm_rows(timeline)['StartTime'].dt.normalize().unique(),
        )
        alarm_alerts = build_alarm_alerts(updated_alarm_history, report_date=report_day)
        # The checks on the raw events judge the report day only; the flash state after it (up to as_of) only tells Today.
        events_day = None
        event_checks = controller_event_checks.switched_on(self.config)
        if not _is_empty(controller_events) and (self.config['flash_verification_enabled']
                                                 or self.config[coordination_holding.CONFIG_SWITCH] or event_checks):
            events_day = (report_end - pd.Timedelta(days=1) if report_end is not None else report_day)
            if events_day is None:
                latest = query_table(controller_events, "SELECT MAX(CAST(TimeStamp AS TIMESTAMP)) AS t FROM raw")['t'].iloc[0]
                events_day = pd.Timestamp(latest).normalize() if pd.notna(latest) else None
        if self.config['flash_verification_enabled']:
            verdicts = flash_verdicts(controller_events, events_day, as_of) if events_day is not None else None
            alarm_alerts = verify_flash_alarms(alarm_alerts, verdicts)
        alarm_alerts = with_flash_time(alarm_alerts, daily_alarms)
        outages, start_ups = power_outages(
            timeline, None if _is_empty(controller_events) else controller_events, signals, report_day,
            self.config['power_outage_signals'], self.config['power_outage_seconds'])
        alarm_alerts = without_outage_start_ups(alarm_alerts, start_ups)
        if not self.config['alarm_flash_time_enabled']:
            alarm_alerts = alarm_alerts.drop(columns=['FlashSeconds', 'StillInFlash'], errors='ignore')
        holding_findings = None
        if self.config[coordination_holding.CONFIG_SWITCH]:
            log_message("Checking coordination holding...", 1, verbosity)
            holding_findings = (coordination_holding.holding_findings(
                controller_events, events_day, walk_every_cycle=self.config['coordination_walk_every_cycle_enabled'])
                if events_day is not None
                                else pd.DataFrame(columns=coordination_holding.COLUMNS))
        event_findings = None
        if event_checks:
            log_message("Checking controller events...", 1, verbosity)
            event_findings = controller_event_checks.event_findings(controller_events, events_day, self.config, as_of)
        log_message(
            f"Processed controller alarms. Shape: {alarm_alerts.shape}",
            1,
            verbosity,
        )

        # Preempt frequency uses the same accumulator pattern as alarms, but
        # its alerts DO go through suppression (keyed on direction) so each
        # signal/preempt shows up once per change rather than daily.
        log_message("Processing preempt frequency...", 1, verbosity)
        rail_numbers = self.config['preempt_rail_numbers']
        # Every call with its timestamp, kept like the daily counts, feeds the
        # cascade review (neighbouring preempts on one route or rail line) and
        # the duration checks. Each call is classed (emergency vehicle, TSP, bus
        # call that ran as a preempt, rail) by the shape of its episode and the
        # raw preempt events, and the daily counts are kept per class.
        # The raw events also give the TSP charts their normal buses (check-ins).
        self.preempt_events = _to_pandas(preempt_events) if not _is_empty(preempt_events) else None
        updated_preempt_calls = classify_preempt_calls(
            update_preempt_calls(preempt_calls_from_timeline(timeline), preempt_calls),
            events=self.preempt_events,
            rail_preempts=rail_numbers,
        )
        daily_preempts = summarize_daily_preempts(timeline, device_days=device_days)
        updated_preempt_history = rebuild_history_classes(
            update_preempt_history(
                daily_preempts,
                preempt_history if preempt_history is not None else pd.DataFrame(),
                verbosity=verbosity,
            ),
            updated_preempt_calls,
        )
        preempt_alerts = build_section_preempt_alerts(
            updated_preempt_history, report_date=report_day, rail_preempts=rail_numbers,
            neighbours=preempt_neighbours(_to_pandas(signals) if not _is_empty(signals) else None),
        )

        preempt_cascade_links = pd.DataFrame()
        overruled_preempt_alerts = pd.DataFrame()
        if self.config['preempt_cascade_enabled'] and report_day is not None:
            cascade = evaluate_preempt_cascades(
                preempt_alerts,
                updated_preempt_calls,
                signals,
                report_day,
                rail_preempts=self.config['preempt_rail_numbers'],
                max_miles=self.config['preempt_cascade_max_miles'],
                min_mph=self.config['preempt_cascade_min_mph'],
                max_mph=self.config['preempt_cascade_max_mph'],
                verbosity=verbosity,
                has_data=_to_pandas(has_data) if not _is_empty(has_data) else None,
                false_calls=self.config['preempt_false_calls_enabled'],
            )
            preempt_alerts = cascade['alerts']
            overruled_preempt_alerts = cascade['overruled']
            preempt_cascade_links = cascade['links']
        # TSP: bus priority calls that pulsed a preempt input, whether or not they ran as preempts.
        if report_day is not None:
            bus_alerts = build_bus_preempt_alerts(updated_preempt_calls, report_day)
            if not bus_alerts.empty:
                bus_alerts['ChartSeries'] = [[[d, int(p)]] for d, p in zip(bus_alerts['DeviceId'], bus_alerts['Preempt'])]
                preempt_alerts = pd.concat([df for df in (preempt_alerts, bus_alerts) if not df.empty], ignore_index=True)
        if self.config['preempt_timed_out_enabled'] and report_day is not None:
            timed_out = build_timed_out_alerts(self.preempt_events, report_day)
            if self.config['preempt_track_green_enabled']:
                timed_out = add_track_greens(timed_out, self.preempt_events, timeline_latest, report_day)
            if not timed_out.empty:
                preempt_alerts = pd.concat([df for df in (preempt_alerts, timed_out) if not df.empty], ignore_index=True)
        preempt_alerts = _preempt_alert_classes(preempt_alerts, rail_numbers)
        if today_so_far and not preempt_alerts.empty and 'Direction' in preempt_alerts:
            preempt_alerts = preempt_alerts[preempt_alerts['Direction'].isin(TODAY_SO_FAR_PREEMPTS)]
        if not preempt_alerts.empty:
            preempt_alerts = _attach_daily_counts(preempt_alerts, updated_preempt_history, report_day, rail_numbers)
        new_alerts['preempts'] = preempt_alerts
        log_message(
            f"Processed preempt frequency. Shape: {preempt_alerts.shape}",
            1,
            verbosity,
        )

        # Coordination: clocks off against nearby signals (from the preempt calls above) and plans set wrong against
        # the signal's group (from coordination_agg history), each behind its own switch.
        new_alerts[COORDINATION] = pd.DataFrame()
        coordination_pairs = None          # the signal pairs the plan check learns (Cycle Longer than Demand reads them)
        plan_check = self.config['coordination_plan_check_enabled'] and not _is_empty(coordination_agg)
        clock_check = self.config['coordination_clock_check_enabled']
        if report_day is not None and (plan_check or clock_check):
            log_message("Processing coordination plans and clocks...", 1, verbosity)
            coordination = build_coordination_alerts(
                signals, report_day,
                coordination=coordination_agg if plan_check else None,
                preempt_calls=updated_preempt_calls if clock_check else None,
                plan_check=plan_check, clock_check=clock_check, verbosity=verbosity,
                by_position=self.config['coordination_position_check_enabled'],
            )
            new_alerts[COORDINATION] = coordination['alerts']
            coordination_pairs = coordination.get('pairs') if plan_check else None

        # The atspm-detector health check judged each detector and ped button before
        # it got here; this adds its minutes to the running totals, picks the ones
        # to report and dates them to the report day.
        atspm_window = None
        if today_so_far:
            atspm_detector_findings = None
        updated_atspm_minutes = atspm_detector_minutes
        atspm_info = atspm_detector_info(atspm_detector_config)
        silent_phases = pd.DataFrame()
        carried = None
        if self.config['carry_dead_detectors'] and atspm_detector_findings is not None and report_day is not None:
            if atspm_detector_status is None or dead_detector_inputs is None:
                raise ValueError("carry_dead_detectors needs atspm_detector_status and dead_detector_inputs")
            carried = carried_dead_detectors(past_alerts.get(ATSPM_DETECTOR_HEALTH), atspm_detector_status, atspm_info,
                                             dead_detector_inputs['terminations'], dead_detector_inputs['has_data'],
                                             dead_detector_inputs['last_counts'], report_day,
                                             need_alert=not self.config['carry_unalerted_dead_detectors'],
                                             holidays_as_weekends=self.config['holidays_compared_with_weekends'],
                                             skip_lane_closures=self.config['carry_skips_lane_closures'])
            log_message(f"Carrying {len(carried)} dead detectors whose phase runs to its limit or is not served", 1, verbosity)
            if not carried.empty:
                atspm_detector_findings = pd.concat([_to_pandas(atspm_detector_findings), carried[ATSPM_FINDING_COLUMNS]],
                                                    ignore_index=True)
        # No measure from a detector while it is faulting: when each phase's stop-bar and advance zones had a known fault.
        measure_faults = None
        if any(table is not None for table in (split_failures, arrival_on_green, platoon_ratio, approach_delay)):
            measure_faults = measure_inputs.fault_spans(
                trim_findings_to_stop(_to_pandas(atspm_detector_findings), data_stopped_at)
                if atspm_detector_findings is not None else None,
                atspm_info, timeline, atspm_detector_minutes)
        if atspm_detector_findings is not None:
            log_message("Processing atspm-detector health...", 1, verbosity)
            atspm_detector_findings = trim_findings_to_stop(_to_pandas(atspm_detector_findings), data_stopped_at)
            atspm_alerts, updated_atspm_minutes = build_atspm_detector_health_alerts(
                _to_pandas(atspm_detector_findings), report_date=report_day,
                minutes_history=atspm_detector_minutes,
                reported=_reported_days(has_data), info=atspm_detector_config,
                judged=atspm_detector_status,
            )
            # The health judges several days for context; the report shows only the
            # days no earlier report showed (the report day, plus a skipped one).
            if not atspm_alerts.empty:
                atspm_window = atspm_report_window(atspm_alerts['Date'].max(),
                                                   past_alerts.get(ATSPM_DETECTOR_HEALTH))
                if self.config['hide_resolved_faults'] and not today_so_far:
                    # Judged on the whole health window, before it is cut to the report's days.
                    signal_ends = query_table(has_data, "SELECT CAST(DeviceId AS VARCHAR) AS DeviceId, "
                                              "max(TimeStamp) + INTERVAL 15 MINUTE AS t FROM raw GROUP BY ALL")
                    over = atspm_resolved(atspm_alerts, _to_pandas(detector_counts), _to_pandas(detector_usual_counts),
                                          signal_ends.set_index('DeviceId')['t'], _to_pandas(atspm_detector_minutes))
                    log_message(f"Leaving out {int(over.sum())} detector faults whose counts are back to usual", 1, verbosity)
                    atspm_alerts = atspm_alerts[~over].reset_index(drop=True)
                atspm_alerts = mark_open_periods(atspm_limit_to_window(atspm_alerts, *atspm_window), data_stopped_at)
            if self.config['detector_triage_enabled'] and not (
                    atspm_alerts.empty or _is_empty(terminations) or _is_empty(phase_wait) or _is_empty(has_data)):
                log_message("Ranking detectors and ped buttons by urgency...", 1, verbosity)
                usual = _to_pandas(detector_usual_counts) if not _is_empty(detector_usual_counts) else usual_detector_counts(detector_counts)
                triage_rows = rank_detectors(
                    atspm_findings_frame(_to_pandas(atspm_detector_findings)), atspm_info, terminations, phase_wait, has_data,
                    atspm_alerts['Date'].max(),
                    baseline_days=max(self.config['historical_window_days'] - 3, 0),
                    wait_days=max(self.config['phase_skip_retention_days'] - 3, 0),
                    pedestrian=pedestrian, ped_inputs=_to_pandas(atspm_ped_inputs), usual_counts=usual,
                    coordination=coordination_agg, approach_delay=approach_delay, arrival_on_green=arrival_on_green,
                    measure_faults=measure_faults,
                    weekend_history=weekend_history, weekend_history_days=self.config['weekend_history_days'],
                    holidays_as_weekends=self.config['holidays_compared_with_weekends'],
                    false_calls=false_call_days(updated_atspm_minutes, atspm_info)
                    if self.config['usual_greens_without_false_calls'] else None,
                )
                atspm_alerts = attach_triage(atspm_alerts, carry_tiers(triage_rows, carried))
                silent_phases = silent_ped_phases(pedestrian, terminations, has_data, atspm_alerts['Date'].max())
            # Faults with one cause told once: over an area, a region's advance zones, a whole signal.
            if not atspm_alerts.empty:
                health_findings = atspm_findings_frame(_to_pandas(atspm_detector_findings))
                if self.config['area_event_line_enabled']:
                    atspm_alerts = fold_area_events(atspm_alerts, health_findings, signals)
                if self.config['region_rain_line_enabled']:
                    atspm_alerts = fold_region_drops(atspm_alerts, _to_pandas(detector_counts), _to_pandas(detector_usual_counts),
                                                     atspm_info, signals)
                if self.config['signal_event_row_enabled']:
                    atspm_alerts = mark_signal_events(atspm_alerts, health_findings, atspm_info)
            new_alerts[ATSPM_DETECTOR_HEALTH] = atspm_alerts
            log_message(
                f"Processed atspm-detector health. Shape: {new_alerts[ATSPM_DETECTOR_HEALTH].shape}",
                1,
                verbosity,
            )
        else:
            new_alerts[ATSPM_DETECTOR_HEALTH] = pd.DataFrame()

        # Checks on atspm's per-phase measures, each behind its own switch; none takes part in Signal Focus.
        measure_devices = signals['DeviceId'].astype(str).unique().tolist()
        for alert_type in (*measure_checks.MEASURE_ALERT_TYPES, timing_insights.ALERT_TYPE):
            new_alerts[alert_type] = pd.DataFrame()
        if report_day is not None:
            # The report day and the earlier days the last report did not cover (a Monday run judges Friday to Sunday).
            check_from = atspm_report_window(report_day, past_alerts.get(ATSPM_DETECTOR_HEALTH),
                                             self.config['measure_check_days'])[0]
            check_days = (pd.Timestamp(report_day).normalize() - check_from).days + 1
            weeks = self.config['holiday_weeks']
            still_on = self.config['measure_changes_still_on'] and not today_so_far
            if self.config['delay_rise_check_enabled'] and approach_delay is not None and arrival_on_green is not None:
                log_message("Checking for sudden rises in delay per vehicle...", 1, verbosity)
                new_alerts[DELAY_RISE] = delay_rise_alerts(approach_delay, arrival_on_green, report_day, measure_faults,
                                                           platoon_ratio, devices=measure_devices,
                                                           coordination=coordination_agg, check_days=check_days, weeks=weeks)
            for alert_type, switch, table in ((SPLIT_FAIL_TREND, 'split_failure_trend_enabled', split_failures),
                                              (PLATOON_TREND, 'platoon_ratio_trend_enabled', platoon_ratio)):
                if self.config[switch] and table is not None:
                    log_message(f"Checking {alert_type.replace('_', ' ')}s...", 1, verbosity)
                    new_alerts[alert_type] = trend_alerts(alert_type, table, report_day, measure_faults,
                                                          history_days=self.config['historical_window_days'],
                                                          recency_days=self.config['alert_recency_days'],
                                                          devices=measure_devices, check_days=check_days,
                                                          coordination=coordination_agg, weeks=weeks)
            if self.config['split_failure_change_enabled'] and split_failures is not None:
                log_message("Checking for lasting rises in split failures...", 1, verbosity)
                new_alerts[SPLIT_FAIL_CHANGE] = split_failure_change_alerts(split_failures, report_day, measure_faults,
                                                                            devices=measure_devices, check_days=check_days, still_on=still_on, weeks=weeks)
            if self.config['delay_change_enabled'] and approach_delay is not None and arrival_on_green is not None:
                log_message("Checking for lasting rises in delay per vehicle...", 1, verbosity)
                new_alerts[DELAY_CHANGE] = delay_change_alerts(approach_delay, arrival_on_green, report_day, measure_faults,
                                                               devices=measure_devices, check_days=check_days, still_on=still_on, weeks=weeks)
            if self.config['platoon_ratio_change_enabled'] and platoon_ratio is not None:
                log_message("Checking for lasting falls in platoon ratio...", 1, verbosity)
                new_alerts[PLATOON_CHANGE] = platoon_change_alerts(platoon_ratio, report_day, measure_faults,
                                                                   coordination=coordination_agg, devices=measure_devices,
                                                                   check_days=check_days, still_on=still_on, weeks=weeks)
            if self.config['long_wait_check_enabled'] and not _is_empty(phase_wait):
                log_message("Checking for long waits...", 1, verbosity)
                new_alerts[LONG_WAIT] = long_wait_alerts(phase_wait, report_day, devices=measure_devices, check_days=check_days)
            insight_checks = timing_insights.enabled_checks(self.config)
            if insight_checks:
                log_message("Checking timing insights (green use by phase)...", 1, verbosity)
                # the measure faults with the count zones too (Downstream Bottleneck reads them)
                insight_faults = measure_inputs.fault_spans(
                    trim_findings_to_stop(_to_pandas(atspm_detector_findings), data_stopped_at)
                    if atspm_detector_findings is not None else None,
                    atspm_info, timeline, atspm_detector_minutes, zones_of=measure_inputs.WITH_COUNT_ZONES)
                # Cycle Longer than Demand leaves out a corridor with a signal at Max Capacity, so it needs that check
                cycle_check = timing_insights.CYCLE_LONG in insight_checks
                insights = timing_insights.build_insight_alerts(
                    split_failures, terminations, report_day, signals=signals, pedestrian=pedestrian,
                    coordination_agg=coordination_agg, actuations=actuations, detectors=atspm_info,
                    faults=insight_faults, verbosity=verbosity, platoon_ratio=platoon_ratio,
                    checks=tuple(insight_checks) + ((timing_insights.CAPACITY,) if cycle_check else ()),
                    capacity_cycle=self.config[timing_insights.CAPACITY_CYCLE_CONFIG],
                    days_with_data=self.config[timing_insights.DAYS_CONFIG])
                at_capacity = set(insights.loc[insights['Check'] == timing_insights.CAPACITY, 'DeviceId'].astype(str))
                new_alerts[timing_insights.ALERT_TYPE] = insights[insights['Check'].isin(insight_checks)].reset_index(drop=True)
                if cycle_check:
                    log_message("Checking cycle length against demand...", 1, verbosity)
                    corridors = cycle_demand.build_cycle_alerts(
                        split_failures, terminations, coordination_agg, report_day, signals, pedestrian=pedestrian,
                        actuations=actuations, detectors=atspm_info, faults=insight_faults,
                        timings=cycle_demand.event_timings(
                            timeline_latest, None if _is_empty(controller_events) else controller_events, report_day),
                        pairs=coordination_pairs, at_capacity=at_capacity, verbosity=verbosity,
                        days_with_data=self.config[timing_insights.DAYS_CONFIG])
                    new_alerts[timing_insights.ALERT_TYPE] = pd.concat(
                        [df for df in (new_alerts[timing_insights.ALERT_TYPE], corridors) if not df.empty]
                        or [new_alerts[timing_insights.ALERT_TYPE]], ignore_index=True)

        # The overlap dual indication and signal conflict checks read the report
        # day's clean indications, which are built once for all of them. The dual
        # indication check is opt-in because not every agency uses same-numbered
        # phase/overlap relationships.
        conflict_checks = {}
        if self.config['overlap_dual_indications_enabled']:
            conflict_checks['overlap_dual_indications'] = (
                overlap_dual_indication_sql(self.config), dual_indications_frame)
        if self.config['general_phase_conflicts_enabled']:
            general_phase_config = _config_with_signal_exclusions(
                self.config,
                signals,
                'general_phase_conflict_excluded_signals',
                'general_phase_conflict_excluded_device_ids',
            )
            conflict_checks['general_phase_conflicts'] = (
                general_phase_conflict_sql(general_phase_config), conflicts_frame)
        if self.config['overlap_conflicts_enabled']:
            overlap_conflict_config = _config_with_signal_exclusions(
                self.config,
                signals,
                'overlap_conflict_excluded_signals',
                'overlap_conflict_excluded_device_ids',
            )
            conflict_checks['overlap_conflicts'] = (
                overlap_conflict_sql(overlap_conflict_config), conflicts_frame)
        if self.config['same_movement_color_conflicts_enabled']:
            conflict_checks['same_movement_color_conflicts'] = (
                same_movement_color_conflict_sql(self.config), conflicts_frame)

        for alert_type in ('overlap_dual_indications', 'general_phase_conflicts',
                           'overlap_conflicts', 'same_movement_color_conflicts'):
            new_alerts[alert_type] = pd.DataFrame()
        if conflict_checks:
            log_message(f"Processing {', '.join(conflict_checks)}...", 1, verbosity)
            queries = {name: sql for name, (sql, _) in conflict_checks.items() if sql is not None}
            context = ' for overlap dual indications' if 'overlap_dual_indications' in queries else ''
            checked_timeline = validate_timeline(timeline_latest, context) if queries else None
            open_spans = (open_intervals(unmatched_events, report_day, report_day + pd.Timedelta(days=1))
                          if report_day is not None else None)
            results = run_conflict_queries(checked_timeline, queries, open_spans) if checked_timeline is not None else {}
            for name, (_, to_alerts) in conflict_checks.items():
                new_alerts[name] = to_alerts(results.get(name, pd.DataFrame()))
                log_message(f'Processed {name}. Shape: {new_alerts[name].shape}', 1, verbosity)
            new_alerts['overlap_dual_indications'] = note_logging_errors(
                new_alerts['overlap_dual_indications'], signals, self.config)

        # Filter new alerts to only recent ones (alert_flagging_days)
        log_message(f"Filtering newly generated alerts to the last {self.config['alert_flagging_days']} days...", 1, verbosity)
        # Counted from the report day, not the clock, so a re-run of an old day flags what its own run flagged.
        flagging_cutoff_date_naive = (today - pd.Timedelta(days=self.config['alert_flagging_days'])).to_pydatetime()
        
        recent_new_alerts = {}
        for alert_type, df in new_alerts.items():
            if not df.empty and 'Date' in df.columns:
                recent_new_alerts[alert_type] = df[df['Date'] >= flagging_cutoff_date_naive].copy()
            else:
                recent_new_alerts[alert_type] = df

        # Apply the recency rule to the checks that do not go through alert(),
        # which already enforces it. An issue that occurred earlier in the window
        # and has not recurred since is not something to report today.
        recency_days = self.config['alert_recency_days']
        for alert_type in ('phase_skips', 'clearance_intervals', 'general_phase_conflicts',
                           'overlap_conflicts', 'same_movement_color_conflicts',
                           'overlap_dual_indications', 'preempts', ATSPM_DETECTOR_HEALTH):
            df = recent_new_alerts.get(alert_type)
            if df is None or df.empty or 'Date' not in df.columns:
                continue
            dates = pd.to_datetime(df['Date'])
            cutoff = dates.max().normalize() - timedelta(days=recency_days)
            recent_new_alerts[alert_type] = df[dates >= cutoff].copy()

        # Apply suppression if enabled
        suppressed_alerts = {alert_type: pd.DataFrame() for alert_type in ALERT_CONFIG}
        if self.config['suppress_repeated_alerts']:
            log_message("Applying alert suppression...", 1, verbosity)
            final_alerts = {}
            for alert_type in ALERT_CONFIG:
                if alert_type in UNSUPPRESSED_ALERT_TYPES:
                    final_alerts[alert_type] = recent_new_alerts.get(alert_type, pd.DataFrame())
                elif alert_type == ATSPM_DETECTOR_HEALTH and not recent_new_alerts.get(
                        alert_type, pd.DataFrame()).empty:
                    # Lane closures and area events are information, listed every run (the
                    # window already keeps one an earlier report showed out); only
                    # faults, timing plans and ped set-up issues go through suppression.
                    frame = recent_new_alerts[alert_type]
                    every_run = frame['Issue'].isin(('lane_closure', ATSPM_AREA_EVENT))
                    closures = frame[every_run]
                    kept, suppressed_alerts[alert_type] = self._suppress_alerts(
                        frame[~every_run],
                        past_alerts.get(alert_type, pd.DataFrame()),
                        self.config['alert_suppression_days'],
                        ALERT_CONFIG[alert_type]['id_cols'],
                        verbosity,
                        today,
                    )
                    final_alerts[alert_type] = pd.concat(
                        [f for f in (kept, closures) if not f.empty] or [closures], ignore_index=True)
                elif alert_type == 'system_outages' and not recent_new_alerts.get(alert_type, pd.DataFrame()).empty:
                    # An outage is judged as a whole, not by its region alone.
                    final_alerts[alert_type], suppressed_alerts[alert_type] = _split_system_outages(
                        new_alerts[alert_type],
                        recent_new_alerts[alert_type],
                        past_alerts.get(alert_type, pd.DataFrame()),
                    )
                elif alert_type in recent_new_alerts and not recent_new_alerts[alert_type].empty:
                    final_alerts[alert_type], suppressed_alerts[alert_type] = self._suppress_alerts(
                        recent_new_alerts[alert_type],
                        past_alerts.get(alert_type, pd.DataFrame()),
                        self.config['alert_suppression_days'],
                        ALERT_CONFIG[alert_type]['id_cols'],
                        verbosity,
                        today,
                    )
                else:
                    final_alerts[alert_type] = recent_new_alerts.get(alert_type, pd.DataFrame())
        else:
            final_alerts = recent_new_alerts
            log_message("Alert suppression skipped (disabled in config)", 1, verbosity)

        # Suppressed alerts still count as reported - they are the Ongoing list -
        # so they are tracked separately from whether the report displays them.
        # History is written from both, never from the wider working frames.
        if self.config['include_ongoing_issues']:
            ongoing_alerts = dict(suppressed_alerts)
            # Ongoing means still happening: a repeat detector or button fault that ended before the end of the data is filed
            # (and told in Signal Focus as first reported then), not listed as ongoing.
            ongoing_alerts[ATSPM_DETECTOR_HEALTH] = atspm_still_going_on(ongoing_alerts.get(ATSPM_DETECTOR_HEALTH))
            # A coordination alert stays on the Ongoing list only at high confidence; the others were told once.
            held = ongoing_alerts.get(COORDINATION)
            if held is not None and not held.empty and 'Confidence' in held.columns:
                ongoing_alerts[COORDINATION] = listed_alerts(held[held['Confidence'] == CONFIDENCE_HIGH], signals,
                                                             self.config['coordination_figures'])
        else:
            ongoing_alerts = {alert_type: pd.DataFrame() for alert_type in ALERT_CONFIG}

        # Every new coordination alert, before the reports chose theirs (returned as 'coordination_alerts_all').
        coordination_all = final_alerts.get(COORDINATION)
        # Coordination alerts: a few per region each run, every one with its chart. The ones left over are not in
        # final_alerts, so they are not filed as told and come up on the next run.
        if final_alerts.get(COORDINATION) is not None and not final_alerts[COORDINATION].empty:
            final_alerts[COORDINATION] = listed_alerts(final_alerts[COORDINATION], signals,
                                                       self.config['coordination_figures'])

        # Timing Insights are never Ongoing Issues (user, 2026-11-23): a repeat is held back and filed, not shown again.
        ongoing_alerts[timing_insights.ALERT_TYPE] = pd.DataFrame()
        # Timing Insights: each table lists a few rows per report; the ones left over are not filed as told and come up later.
        insight_waiting = final_alerts.get(timing_insights.ALERT_TYPE)    # every new one, for the tables' totals
        final_alerts[timing_insights.ALERT_TYPE] = timing_insights.listed_alerts(
            final_alerts.get(timing_insights.ALERT_TYPE), signals, self.config[timing_insights.ROWS_CONFIG])

        # Each signal's problems, returned as 'signal_problems' (a per-signal status) with or without a Signal Focus section,
        # and Signal Focus: each report's worst signals across the checks, which then leave its other tables and charts.
        signal_focus = {}
        # Counts of the signals with vehicle faults, so 'all detectors down' can tell spare channels from dead detectors.
        focus_counts = None
        fault_frames = [frame for frame in (final_alerts.get(ATSPM_DETECTOR_HEALTH), suppressed_alerts.get(ATSPM_DETECTOR_HEALTH))
                        if frame is not None and not frame.empty and 'DetectorType' in frame]
        if fault_frames and atspm_window is not None and not _is_empty(detector_counts):
            fault_devices = sorted(pd.concat([frame.loc[frame['DetectorType'] == ATSPM_VEHICLE, 'DeviceId']
                                              for frame in fault_frames]).astype(str).unique())
            if fault_devices:
                focus_counts = _window_counts(detector_counts, fault_devices, *atspm_window)
        # The phases each signal with a fault ran, so a rise on every one of them reads 'all phases'.
        runs = {}
        if fault_frames and atspm_window is not None and not _is_empty(terminations):
            runs = signal_phases(terminations, sorted(pd.concat([frame['DeviceId'] for frame in fault_frames]).astype(str).unique()),
                                 *atspm_window)
        problems, problem_information = collect_problems(
            final_alerts, {} if today_so_far else suppressed_alerts, alarm_alerts, atspm_info,
            self.config['phase_skip_retention_days'],
            detector_counts=focus_counts, signal_phases=runs, holding=holding_findings, controller_events=event_findings)
        if today_so_far and problems is not None and len(problems):
            # only what shows today: last seen today, and the alarms, coordination holding and controller events (judged on
            # today alone; an alarm also seen in the last six weeks is no first one, so has no LastDay)
            day = pd.Timestamp(report_date).normalize()
            problems = problems[problems['Category'].isin([FOCUS_ALARMS, FOCUS_COORDINATION, FOCUS_CONTROLLER_EVENTS])
                                | (pd.to_datetime(problems['LastDay'], errors='coerce') == day)].reset_index(drop=True)
        if report_end is not None and as_of is not None and problems is not None:
            problems = problems.copy()
            problems[today_check.TODAY_COLUMN] = (
                today_check.today_flags(problems, report_end, as_of, **today_inputs) if today_inputs is not None
                else pd.Series([None] * len(problems), index=problems.index, dtype=object))
            if self.config['flash_verification_enabled']:
                flags = today_check.alarm_flags(problems, alarm_alerts)
                problems.loc[flags.notna(), today_check.TODAY_COLUMN] = flags[flags.notna()]
        if self.config['signal_focus_signals'] > 0:
            signal_focus = build_signal_focus(problems, signals, problem_information, self.config['signal_focus_signals'],
                                              related_only=self.config['signal_focus_related_only'])
        focus_hidden = hidden_signals(signal_focus)

        if analytics_only:
            # Between reports: what a report would find, with nothing drawn, filed, suppressed or rotated.
            log_message("Analysis complete (analytics only: no report, state unchanged).", 1, verbosity)
            return {
                'reports': {},
                'alerts': final_alerts,
                'ongoing_alerts': ongoing_alerts,
                'updated_past_alerts': state_in['past_alerts'] if state_in['past_alerts'] is not None else {},
                'updated_ongoing_last_shown': state_in['ongoing_last_shown'],
                'updated_alarm_history': state_in['alarm_history'],
                'updated_preempt_history': state_in['preempt_history'],
                'updated_preempt_calls': state_in['preempt_calls'],
                'updated_atspm_detector_minutes': state_in['atspm_detector_minutes'],
                'preempt_cascade_links': preempt_cascade_links,
                'overruled_preempt_alerts': overruled_preempt_alerts,
                'alarms': alarm_alerts,
                'power_outages': outages,
                'signal_focus': signal_focus,
                'signal_problems': problems,
                'data_stopped_at': data_stopped_at,
                'silent_ped_phases': silent_phases,
                'hourly_data': hourly_data,
                **({'coordination_holding': holding_findings} if holding_findings is not None else {}),
                **({'controller_event_findings': event_findings} if event_findings is not None else {}),
                **self._everything_found(suppressed_alerts, coordination_all, insight_waiting, problem_information),
            }

        # Report length (table_limits). The Ongoing tables show each region the signals waiting longest since they were
        # last shown, worse ones sooner; every ongoing alert is still filed, as it was told before. New phase skips: only
        # the ones the tables have room for are filed (and charted), so the rest come up on a later run.
        updated_ongoing_last_shown = table_limits.normalize_state(ongoing_last_shown)
        ongoing_rotated = bool(self.config['include_ongoing_issues'] and self.config['ongoing_rotation_enabled'])
        ongoing_waiting = ongoing_alerts    # every ongoing alert, for the tables' totals ('Showing 15 of 40')
        if ongoing_rotated:
            ongoing_alerts, updated_ongoing_last_shown = table_limits.rotate_ongoing(
                ongoing_alerts, signals, ongoing_last_shown, self._ongoing_limits(),
                {alert_type: config['id_cols'] for alert_type, config in ALERT_CONFIG.items()}, datetime.now(),
                hidden=focus_hidden, retention_days=7 * self.config['alert_retention_weeks'])
        listed_phase_skips = table_limits.listed_phase_skips(
            final_alerts['phase_skips'], self.phase_skip_all_rows, signals, self.config['max_table_rows'],
            self.config['phase_skip_table_signals'], self.config['phase_skip_alert_threshold'], hidden=focus_hidden)

        # Generate visualizations
        log_message("Creating visualization plots...", 1, verbosity)
        num_figures = self.config['figures_per_device']

        phase_figures = create_device_plots(final_alerts['maxout'], signals, num_figures,
                                           hourly_data.get('maxout_hourly', pd.DataFrame()), exclude=focus_hidden)
        missing_hourly = hourly_data.get('missing_hourly_own')
        missing_data_figures = create_device_plots(final_alerts['missing_data'], signals, num_figures, missing_hourly, exclude=focus_hidden)

        # Ongoing issues get their own charts, drawn the same way and capped the same.
        # Ongoing Issues draw fewer charts (ongoing_figures), the first rows of each table.
        ongoing_charts = self.config['ongoing_figures'] or num_figures
        ongoing_phase_figures = create_device_plots(ongoing_alerts['maxout'], signals, ongoing_charts,
                                                   hourly_data.get('maxout_hourly', pd.DataFrame()), exclude=focus_hidden)
        ongoing_missing_data_figures = create_device_plots(ongoing_alerts['missing_data'], signals, ongoing_charts,
                                                          missing_hourly, exclude=focus_hidden)

        # Phase skip visualizations
        # A new skip is news about one day; an ongoing one is about persistence.
        phase_skip_figures = self._create_phase_skip_figures(
            listed_phase_skips, signals, num_figures,
            days_plotted=self.config['phase_skip_new_chart_days'], exclude=focus_hidden,
        )
        ongoing_phase_skip_figures = self._create_phase_skip_figures(
            ongoing_alerts['phase_skips'], signals, ongoing_charts,
            days_plotted=self.config['phase_skip_ongoing_chart_days'], exclude=focus_hidden,
        )
        
        preempt_figures = self._create_preempt_figures(
            final_alerts['preempts'], updated_preempt_calls, updated_preempt_history, signals, exclude=focus_hidden
        )
        ongoing_preempt_figures = self._create_preempt_figures(
            ongoing_alerts['preempts'], updated_preempt_calls, updated_preempt_history, signals, exclude=focus_hidden,
            num_figures=min(self.config['preempt_figures'], ongoing_charts if self.config['ongoing_preempt_figures'] is None
                            else self.config['ongoing_preempt_figures']),
        )
        # Coordination: each listed group's map and charts (coordination_check.create_coordination_plots), no table.
        coordination_figures = create_coordination_plots(final_alerts.get(COORDINATION), signals,
                                                         self.config['coordination_figures'])
        ongoing_groups = (self.config['coordination_figures'] if self.config['ongoing_coordination_figures'] is None
                          else self.config['ongoing_coordination_figures'])
        ongoing_coordination_figures = (create_coordination_plots(ongoing_alerts.get(COORDINATION), signals, ongoing_groups)
                                        if ongoing_groups > 0 else [])
        insight_rows = self.config[timing_insights.ROWS_CONFIG]
        insight_figures = timing_insights.create_insight_plots(final_alerts.get(timing_insights.ALERT_TYPE), signals, insight_rows)
        ongoing_insight_figures = []

        # Detector health (atspm-detector): one chart per signal phase for the faults, the lane
        # closures and the timing plans, from the 15-minute actuations in
        # detector_counts over the days this report covers; ped buttons one chart per
        # signal, from their presses.
        def charted(alerts, statuses, kind=ATSPM_VEHICLE):
            if alerts is None or alerts.empty or 'Status' not in alerts.columns or atspm_window is None:
                return None
            chosen = alerts[alerts['Status'].isin(statuses) & (alerts['DetectorType'] == kind)]
            return None if chosen.empty else chosen

        atspm_charted = {
            'fault': charted(final_alerts[ATSPM_DETECTOR_HEALTH], ATSPM_FAULT_STATUSES),
            'closure': charted(final_alerts[ATSPM_DETECTOR_HEALTH], ('lane_closure',)),
            'plan': charted(final_alerts[ATSPM_DETECTOR_HEALTH], ('timing_plan',)),
            'ongoing': charted(ongoing_alerts.get(ATSPM_DETECTOR_HEALTH), ATSPM_FAULT_STATUSES),
        }
        ped_charted = {
            'ped_fault': charted(final_alerts[ATSPM_DETECTOR_HEALTH], ATSPM_FAULT_STATUSES, ATSPM_PED),
            'ped_ongoing': charted(ongoing_alerts.get(ATSPM_DETECTOR_HEALTH), ATSPM_FAULT_STATUSES, ATSPM_PED),
        }
        # The counts of every charted signal, read once for all the chart sets.
        chart_counts = None
        charted_frames = [frame for frame in atspm_charted.values() if frame is not None]
        if charted_frames and not _is_empty(detector_counts):
            devices = pd.concat([frame['DeviceId'] for frame in charted_frames]).astype(str).unique().tolist()
            devices = sorted(set(devices).union(*focus_hidden.values()))
            chart_counts = _window_counts(detector_counts, devices, *atspm_window)
        atspm_detector_hourly = _hourly_actuations(chart_counts, *atspm_window) if chart_counts is not None else {}
        charted_pairs = sorted({(str(device), int(detector)) for frame in charted_frames
                                for device, detector in zip(frame['DeviceId'], frame['Detector'])})
        atspm_detector_expected = _usual_by_hour(
            _to_pandas(detector_usual_counts) if not _is_empty(detector_usual_counts) else None,
            sorted({device for device, _ in atspm_detector_hourly} | {device for device, _ in charted_pairs}),
            *(atspm_window or (None, None)), stop=data_stopped_at)
        # A count judged against its phase mates: the grey line is what their traffic gives.
        atspm_detector_expected.update(_phase_mate_expected(
            atspm_detector_hourly, [final_alerts.get(ATSPM_DETECTOR_HEALTH), ongoing_alerts.get(ATSPM_DETECTOR_HEALTH)],
            atspm_info, *(atspm_window or (None, None)), stop=data_stopped_at))
        # A listed detector without a row of counts is silent: a flat line at 0, not an empty cell.
        if chart_counts is not None:
            atspm_detector_hourly.update(_silent_by_hour(
                [pair for pair in charted_pairs if pair not in atspm_detector_hourly], *atspm_window,
                hourly_data.get('missing_hourly'), data_stopped_at))

        # Ped charts and sparklines read the presses and walks of the signals with a flagged or set-up button.
        ped_rows = [frame for frame in (final_alerts[ATSPM_DETECTOR_HEALTH], ongoing_alerts.get(ATSPM_DETECTOR_HEALTH))
                    if frame is not None and not frame.empty]
        ped_rows = pd.concat(ped_rows, ignore_index=True) if ped_rows else pd.DataFrame()
        if not ped_rows.empty:
            ped_rows = ped_rows[ped_rows['DetectorType'] == ATSPM_PED]
        atspm_ped_hourly, atspm_ped_expected, ped_services = {}, {}, None
        ped_inputs_table = _to_pandas(atspm_ped_inputs)
        # Greens by hour of the Signal Focus signals and the signals with a flagged button, from far enough back for the
        # overview's normal range: the overview's max outs and greens, and the ped charts' cycles.
        ped_devices = sorted(set(ped_rows['DeviceId'].astype(str)).union(*focus_hidden.values())) if not ped_rows.empty else []
        # The lane closure charts show the closed phase's greens too.
        closure_devices = set(atspm_charted['closure']['DeviceId'].astype(str)) if atspm_charted['closure'] is not None else set()
        # The max out tables' hourly sparklines, with their usual share.
        maxout_rows = [frame[frame['Alert'] == 1] for frame in (final_alerts.get('maxout'), ongoing_alerts.get('maxout'))
                       if frame is not None and not frame.empty and 'Alert' in frame]
        maxout_pairs = (pd.concat(maxout_rows)[['DeviceId', 'Phase']].astype({'DeviceId': str}).drop_duplicates()
                        if maxout_rows else pd.DataFrame(columns=['DeviceId', 'Phase']))
        maxout_devices = set(maxout_pairs['DeviceId']) if atspm_window is not None else set()
        overview_devices = sorted(set(ped_devices).union(closure_devices, maxout_devices, *focus_hidden.values()))
        term_hourly, ped_cycles, maxout_hourly = None, None, None
        if overview_devices and not _is_empty(terminations):
            reach_end = atspm_window[1] if atspm_window is not None else today
            # The max out sparklines cover the last MAXOUT_SPARKLINE_DAYS days; the max out charts are drawn apart, over their own days.
            maxout_start = reach_end - pd.Timedelta(days=MAXOUT_SPARKLINE_DAYS)
            reach_start = (min(atspm_window[0], maxout_start) if atspm_window is not None else reach_end - pd.Timedelta(days=1)) - pd.Timedelta(days=OVERVIEW_BASELINE_DAYS)
            term_hourly = hourly_terminations(terminations, overview_devices, reach_start, reach_end)
            if atspm_window is not None:
                ped_cycles = hourly_cycles(term_hourly, *atspm_window)
            if maxout_devices:
                maxout_hourly = {}
                hours = pd.date_range(maxout_start, reach_end, freq='h', inclusive='left')
                missing = hourly_data.get('missing_hourly')
                for device, phase in maxout_pairs.itertuples(index=False):
                    mine = term_hourly[(term_hourly['DeviceId'].astype(str) == device) & (term_hourly['Phase'] == int(phase))]
                    if mine.empty:
                        continue
                    stamp = pd.to_datetime(mine['TimeStamp']).dt.floor('h')
                    # An hour without a green has no max out: 0 %, not a gap; only hours the signal sent no data stay blank.
                    greens = count_by_hour(mine.groupby(stamp)['Total'].sum(), maxout_start, reach_end, missing, device)
                    maxouts = count_by_hour(mine.groupby(stamp)['MaxOut'].sum(), maxout_start, reach_end, missing, device)
                    share = (maxouts / greens.where(greens > 0)).where(greens.isna() | (greens > 0), 0.0)
                    maxout_hourly[(device, int(phase))] = (share.reindex(hours).tolist(),
                                                           usual_by_hour(share, maxout_start, reach_end).tolist())
        if not ped_rows.empty and atspm_window is not None:
            if not _is_empty(ped_press_counts):
                atspm_ped_hourly = _hourly_actuations(_window_counts(ped_press_counts, ped_devices, *atspm_window), *atspm_window, fill=0.0)
            hours = len(pd.date_range(*atspm_window, freq='h', inclusive='left'))
            for key in zip(ped_rows['DeviceId'].astype(str), ped_rows['Detector'].astype(int)):
                atspm_ped_hourly.setdefault(key, [0.0] * hours)    # no row for a button nobody pressed
            atspm_ped_expected = _usual_presses(pedestrian, ped_devices, *atspm_window, _reported_days(has_data), data_stopped_at)
            if not _is_empty(pedestrian):
                ped_services = _window_services(pedestrian, ped_devices, *atspm_window)

        def operational(chosen):
            """With the urgency tiers, only the faults that affect operations are charted: the others are data only."""
            if chosen is None or 'Tier' not in chosen.columns:
                return chosen
            kept = chosen[atspm_affects_operations(chosen)]
            return None if kept.empty else kept

        def atspm_figures(key, kind, figures=None):
            chosen = operational(atspm_charted[key]) if kind == 'fault' else atspm_charted[key]
            if chosen is None or chart_counts is None:
                return []
            devices = chosen['DeviceId'].astype(str).unique().tolist()
            counts = chart_counts[chart_counts['DeviceId'].isin(devices)]
            extra = {'phase_greens': term_hourly, 'missing_hourly': hourly_data.get('missing_hourly')} if key == 'closure' else {}
            if kind == 'fault':
                extra['usual_range'] = _usual_range(_to_pandas(detector_usual_counts) if not _is_empty(detector_usual_counts) else None,
                                                    devices, *atspm_window)
            return create_atspm_detector_health_plots(chosen, signals, figures or num_figures, counts, atspm_info,
                                                      window=atspm_window, kind=kind, exclude=focus_hidden, **extra)
        def ped_figures_for(key, figures=None):
            chosen = operational(ped_charted[key])
            if chosen is None or _is_empty(ped_press_counts):
                return []
            devices = chosen['DeviceId'].astype(str).unique().tolist()
            presses = _window_counts(ped_press_counts, devices, *atspm_window)
            # Fewer than the detectors': one chart per signal, and two panels each.
            return create_atspm_detector_health_plots(chosen, signals, figures or max(num_figures - 1, 1), presses, window=atspm_window,
                                                      kind='ped', exclude=focus_hidden, ped_services=ped_services,
                                                      ped_inputs=ped_inputs_table, ped_cycles=ped_cycles)
        atspm_detector_health_figures = {
            'fault': atspm_figures('fault', 'fault'),
            # Lane closures and timing plans are information: fewer charts.
            'closure': atspm_figures('closure', 'closure', max(num_figures - 1, 1)),
            'plan': atspm_figures('plan', 'closure', max(num_figures - 1, 1)),
            'ped_fault': ped_figures_for('ped_fault'),
        }
        ongoing_atspm_detector_health_figures = atspm_figures('ongoing', 'fault', ongoing_charts)
        ongoing_atspm_ped_figures = ped_figures_for('ped_ongoing', ongoing_charts)

        signal_focus_figures = self._signal_focus_figures(
            signal_focus, final_alerts, suppressed_alerts, signals, hourly_data, updated_preempt_calls,
            updated_preempt_history, chart_counts, atspm_info, atspm_window,
            ped_press_counts if not _is_empty(ped_press_counts) else None, ped_services, ped_inputs_table,
            term_hourly=term_hourly, ped_cycles=ped_cycles,
            usual_counts=_to_pandas(detector_usual_counts) if not _is_empty(detector_usual_counts) else None,
            delay_inputs=(approach_delay, arrival_on_green, measure_faults))

        log_message("Plots created successfully", 1, verbosity)
        
        # Generate PDF reports
        log_message("Generating PDF reports...", 1, verbosity)
        reports = generate_pdf_report(
            report_title=self.config.get('report_title', 'Signal Health Report'),
            all_regions_label=self.config.get('all_regions_label', 'All Regions'),
            report_today=today,
            filtered_df_maxouts=final_alerts['maxout'],
            filtered_df_missing_data=final_alerts['missing_data'],
            system_outages_df=final_alerts['system_outages'],
            phase_figures=phase_figures,
            missing_data_figures=missing_data_figures,
            signals_df=signals,
            verbosity=verbosity,
            phase_skip_rows=self.phase_skip_all_rows,
            phase_skip_figures=phase_skip_figures,
            phase_skip_alerts_df=final_alerts['phase_skips'],
            phase_skip_threshold=self.config['phase_skip_alert_threshold'],
            clearance_alerts_df=final_alerts['clearance_intervals'],
            overlap_dual_indications_df=final_alerts['overlap_dual_indications'],
            general_phase_conflicts_df=final_alerts['general_phase_conflicts'],
            overlap_conflicts_df=final_alerts['overlap_conflicts'],
            same_movement_color_conflicts_df=final_alerts['same_movement_color_conflicts'],
            max_table_rows=self.config['max_table_rows'],
            joke_index=self.config['joke_index'],
            custom_logo_path=self.config['custom_logo_path'],
            alarms_df=alarm_alerts,
            power_outages_df=outages,
            preempt_alerts_df=final_alerts['preempts'],
            atspm_detector_health_df=final_alerts[ATSPM_DETECTOR_HEALTH],
            atspm_detector_hourly=atspm_detector_hourly,
            atspm_detector_expected=atspm_detector_expected,
            atspm_ped_hourly=atspm_ped_hourly,
            atspm_ped_expected=atspm_ped_expected,
            table_row_limits=self.config['table_row_limits'],
            atspm_detector_health_figures=atspm_detector_health_figures,
            ongoing_atspm_detector_health_figures=ongoing_atspm_detector_health_figures,
            ongoing_atspm_ped_figures=ongoing_atspm_ped_figures,
            ongoing_alerts=ongoing_alerts,
            ongoing_phase_figures=ongoing_phase_figures,
            ongoing_missing_data_figures=ongoing_missing_data_figures,
            ongoing_phase_skip_figures=ongoing_phase_skip_figures,
            preempt_figures=preempt_figures,
            ongoing_preempt_figures=ongoing_preempt_figures,
            signal_focus=signal_focus,
            signal_focus_figures=signal_focus_figures,
            data_stopped_at=data_stopped_at,
            missing_data_hourly=missing_hourly,
            system_outages_hourly=hourly_data.get('outage_hourly'),
            coordination_alerts_df=final_alerts.get(COORDINATION),
            coordination_figures=coordination_figures,
            ongoing_coordination_figures=ongoing_coordination_figures,
            measure_alerts={alert_type: final_alerts.get(alert_type) for alert_type in measure_checks.MEASURE_ALERT_TYPES},
            insight_alerts=final_alerts.get(timing_insights.ALERT_TYPE),
            insight_waiting=insight_waiting,
            maxout_hourly=maxout_hourly,
            insight_figures=insight_figures,
            ongoing_insight_figures=ongoing_insight_figures,
            insight_rows=insight_rows,
            table_signal_limits={'data_only': self.config['data_only_table_signals'],
                                 'phase_skips': self.config['phase_skip_table_signals'],
                                 'alarms': self.config['alarm_table_signals']},
            ongoing_rotated=ongoing_rotated,
            ongoing_waiting=ongoing_waiting if ongoing_rotated else None,
        )

        # Update and save past alerts with retention
        log_message("Updating past alerts history...", 1, verbosity)
        # The tables that stop at max_table_rows: only what one of them listed is filed (table_limits.listed_by_table).
        rows_limit = self.config['max_table_rows']

        def preempt_table(alerts, scope, report):
            classes = alerts['Class'].fillna(SECTION_EV) if 'Class' in alerts.columns else pd.Series(SECTION_EV, index=alerts.index)
            parts = [prepare_preempt_alerts_table(alerts[classes == section], scope, region=report, max_rows=rows_limit)[0]
                     for section in classes.unique()]
            parts = [part for part in parts if part is not None and not part.empty]
            return (pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()), 0
        listing_tables = {
            'clearance_intervals': lambda alerts, scope, report: prepare_clearance_interval_alerts_table(
                alerts, scope, region=report, max_rows=rows_limit),
            'maxout': lambda alerts, scope, report: prepare_phase_termination_alerts_table(alerts, scope, max_rows=rows_limit),
            'missing_data': lambda alerts, scope, report: prepare_missing_data_alerts_table(
                alerts, scope, max_rows=rows_limit, hourly=missing_hourly),
            'preempts': preempt_table,
        }
        updated_past_alerts = {}
        for alert_type in ALERT_CONFIG:
            # Record exactly what the report accounted for: the new alerts plus the
            # repeats suppression moved to Ongoing. Writing the wider working frame
            # would file alerts that no report ever showed, and suppression would
            # then hide them for the next three weeks - silently, and forever.
            new_reported = final_alerts.get(alert_type, pd.DataFrame())
            if alert_type == ATSPM_DETECTOR_HEALTH and new_reported is not None and not new_reported.empty:
                # Only what the tables listed: an alert cut by the row limit was never
                # seen, so it must not be suppressed as a repeat on the next run.
                new_reported = atspm_listed_alerts(new_reported, signals, self.config['max_table_rows'], hidden=focus_hidden,
                                                   limits=self.config['table_row_limits'],
                                                   data_only_signals=self.config['data_only_table_signals'])
            if alert_type == 'phase_skips':
                new_reported = listed_phase_skips    # the same: only the signals the tables had room for
            if alert_type in listing_tables and new_reported is not None and not new_reported.empty:
                new_reported = table_limits.listed_by_table(new_reported, signals, listing_tables[alert_type], hidden=focus_hidden)
            reported = [
                frame for frame in (
                    new_reported,
                    suppressed_alerts.get(alert_type, pd.DataFrame()),
                ) if frame is not None and not frame.empty
            ]
            reported_alerts = (
                pd.concat(reported, ignore_index=True) if reported else pd.DataFrame()
            )
            if alert_type == timing_insights.ALERT_TYPE:
                # charts are drawn from each run's own rows, never from history: keep the history small
                reported_alerts = reported_alerts.drop(columns=['ChartData'], errors='ignore')
            updated_past_alerts[alert_type] = self._update_alert_history(
                reported_alerts,
                past_alerts.get(alert_type, pd.DataFrame()),
                alert_type,
                self.config['alert_retention_weeks'],
                verbosity
            )
        
        log_message("Report generation complete.", 1, verbosity)
        
        return {
            'reports': reports,
            'alerts': final_alerts,
            'ongoing_alerts': ongoing_alerts,
            'updated_past_alerts': updated_past_alerts,
            'updated_ongoing_last_shown': updated_ongoing_last_shown,
            'updated_alarm_history': updated_alarm_history,
            'updated_preempt_history': updated_preempt_history,
            'updated_preempt_calls': updated_preempt_calls,
            'updated_atspm_detector_minutes': updated_atspm_minutes,
            'preempt_cascade_links': preempt_cascade_links,
            'overruled_preempt_alerts': overruled_preempt_alerts,
            'alarms': alarm_alerts,
            'power_outages': outages,
            'signal_focus': signal_focus,
            'signal_problems': problems,
            'data_stopped_at': data_stopped_at,
            'silent_ped_phases': silent_phases,
            'hourly_data': hourly_data,
            **({'coordination_holding': holding_findings} if holding_findings is not None else {}),
            **({'controller_event_findings': event_findings} if event_findings is not None else {}),
            **self._everything_found(suppressed_alerts, coordination_all, insight_waiting, problem_information),
            # What the emailed reports drew, so a caller can tell which alerts their tables and charts showed.
            'email_listing': {
                'focus_hidden': focus_hidden,
                'ongoing_rotated': ongoing_rotated,
                'maxout_figure_regions': sorted({region for _, region in phase_figures}),
                'missing_data_figure_regions': sorted({region for _, region in missing_data_figures}),
                'coordination_groups': [(list(group.devices), region) for group, region in coordination_figures],
                'ongoing_coordination_groups': [(list(group.devices), region)
                                                for group, region in ongoing_coordination_figures],
            },
        }

    @staticmethod
    def _everything_found(held_back: dict, coordination_all, insight_waiting, problem_information) -> dict:
        """The result keys with everything a run found, beyond what its reports list: every held-back repeat per alert
        type (with OngoingSince; 'ongoing_alerts' holds only the ones a Monday's tables show), every new coordination
        alert and Timing Insight before the reports chose theirs, and each signal's information lines (lane closures,
        timing plans, set-up issues)."""
        return {
            'held_back_alerts': held_back,
            'coordination_alerts_all': coordination_all,
            'insight_waiting': insight_waiting,
            'problem_information': problem_information,
        }

    def _summarize_phase_skip_alerts(self, alert_rows_all: pd.DataFrame, threshold: int) -> tuple:
        """Aggregate alert rows by device/phase and flag those exceeding the skip threshold."""
        PHASE_SKIP_SUMMARY_COLUMNS = ['DeviceId', 'Phase', 'AggregatedSkips', 'LatestDate']
        PHASE_SKIP_ALERT_CANDIDATE_COLUMNS = ['DeviceId', 'Phase', 'Date', 'AggregatedSkips']
        
        if alert_rows_all is None or alert_rows_all.empty:
            return (
                pd.DataFrame(columns=PHASE_SKIP_SUMMARY_COLUMNS),
                pd.DataFrame(columns=PHASE_SKIP_ALERT_CANDIDATE_COLUMNS)
            )

        grouped = (
            alert_rows_all.groupby(['DeviceId', 'Phase'], as_index=False)
            .agg(
                AggregatedSkips=('TotalSkips', 'sum'),
                LatestDate=('Date', 'max')
            )
        )
        grouped['LatestDate'] = pd.to_datetime(grouped['LatestDate']).dt.normalize()

        alerts = grouped[grouped['AggregatedSkips'] > threshold].copy()
        alerts = alerts.rename(columns={'LatestDate': 'Date'})

        return grouped, alerts.reindex(columns=PHASE_SKIP_ALERT_CANDIDATE_COLUMNS)

    def _ongoing_limits(self) -> dict:
        """Signals each region's Ongoing tables show (table_limits.rotate_ongoing): the 'ongoing' limit, or a table's own
        where lower; 0 is no limit. Coordination lists its own (coordination_check.listed_alerts) and the system outages
        are by region, so neither rotates."""
        rows, default = self.config['table_row_limits'], self.config['max_table_rows']

        def lowest(*limits):
            positive = [limit for limit in limits if limit and limit > 0]
            return min(positive) if positive else 0

        ongoing = rows.get('ongoing', default)
        faults = rows.get('detector_faults', default)
        limits = {alert_type: ongoing for alert_type in table_limits.SEVERITY}
        limits['phase_skips'] = lowest(ongoing, self.config['phase_skip_table_signals'])
        limits[ATSPM_DETECTOR_HEALTH] = lowest(ongoing, faults)
        limits[(ATSPM_DETECTOR_HEALTH, table_limits.DATA_ONLY_TABLE)] = lowest(ongoing, faults, self.config['data_only_table_signals'])
        limits[(ATSPM_DETECTOR_HEALTH, ATSPM_PED)] = lowest(ongoing, rows.get('ped_faults', default))
        return limits

    def _maxout_thresholds(self) -> dict:
        """Phase termination thresholds taken from config, defaults where unset."""
        return {
            key: self.config[key]
            for key in MAXOUT_ALERT_DEFAULTS
            if self.config.get(key) is not None
        }

    def _signal_focus_figures(self, focus, new_alerts, held_back, signals, hourly_data, preempt_calls, preempt_history,
                              detector_counts, detector_table, window, ped_presses, ped_services=None, ped_inputs=None,
                              term_hourly=None, ped_cycles=None, usual_counts=None, delay_inputs=None) -> dict:
        """{signal: (figure, width, height, chart kinds) charts} for the signals of every report's Signal Focus, in the order of its table.

        First one overview (focus_overview): the faults of its detectors and buttons over the max outs, waits and greens of the
        phases its table names, against their normal range, with its skips, preempt calls and hours without data, all on the days
        its detector charts cover. Then the detector charts, the phases hurt first (none when every detector was down at once: the
        overview shows that), the preempt section's charts of its preempt alerts, and its ped buttons' chart. Conflicts,
        clearance and alarms have no chart.

        delay_inputs: (approach_delay, arrival_on_green, measure_faults). The phases whose harm the triage told as delay per
        vehicle get a delay per vehicle panel in place of their wait, without the hours whose advance zones had a fault.
        """
        approach_delay, arrival_on_green, measure_faults = delay_inputs or (None, None, None)

        def delay_hours(device):
            hours = measure_inputs.hourly_delay(approach_delay, arrival_on_green, start - pd.Timedelta(days=OVERVIEW_BASELINE_DAYS),
                                                end, [device])
            return measure_inputs.unmasked(hours, measure_faults, measure_inputs.ADVANCE)
        per_signal = self.config['signal_focus_charts_per_signal']
        wanted = {}
        for rows in focus.values():
            for _, row in rows.iterrows():
                wanted[row['DeviceId']] = row
        if window is None:
            end = getattr(self, 'report_today', None) or pd.Timestamp(datetime.now().date())
            window = (end - pd.Timedelta(days=1), end)
        start, end = pd.Timestamp(window[0]), pd.Timestamp(window[1])
        waits = self.phase_skip_waits if self.phase_skip_waits is not None else pd.DataFrame()

        def rows_of(key, device):
            frames = [source.get(key) for source in (new_alerts, held_back)]
            frames = [frame[frame['DeviceId'].astype(str) == device] for frame in frames if frame is not None and not frame.empty]
            frames = [frame for frame in frames if not frame.empty]
            return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

        def unique(created):
            return list(dict.fromkeys(figure for figure, _ in created))

        def of_device(frame, device):
            return frame[frame['DeviceId'].astype(str) == device] if frame is not None and not frame.empty else pd.DataFrame()

        figures = {}
        for device, row in wanted.items():
            one = signals[signals['DeviceId'] == device]
            health = rows_of(ATSPM_DETECTOR_HEALTH, device)
            types = {told['type'] for told in row['Rows']}
            phases = row['Charts']
            charts = []

            def add(created, kind, width=6.5 * inch, height=2.8 * inch):
                charts.extend((figure, width, height, kind) for figure in created)

            def detector_charts(faults):
                if faults.empty or detector_counts is None:
                    return []
                counts = detector_counts[detector_counts['DeviceId'] == device]
                return unique(create_atspm_detector_health_plots(faults, one, faults['Detector'].nunique(), counts, detector_table, window=window, max_drawn=12,
                                                                 usual_range=_usual_range(usual_counts, [device], start, end)))

            faults = health[(health['DetectorType'] == ATSPM_VEHICLE) & health['Status'].isin(ATSPM_FAULT_STATUSES)] if not health.empty else health
            buttons = health[(health['DetectorType'] == ATSPM_PED) & health['Status'].isin(ATSPM_FAULT_STATUSES)] if not health.empty else health
            harm_faults, other_faults = faults, faults.iloc[0:0]
            if not faults.empty:
                placed = faults.drop(columns=['Phase'], errors='ignore').merge(
                    detector_table[['DeviceId', 'Detector', 'Phase']].assign(DeviceId=detector_table['DeviceId'].astype(str)), on=['DeviceId', 'Detector'], how='left')
                placed['Phase'] = placed['Phase'].fillna(-1)
                hurting = placed['Tier'].isin(FOCUS_HARM_TIERS) if 'Tier' in placed else pd.Series(False, index=placed.index)
                first = placed['Phase'].isin(placed.loc[hurting, 'Phase']).to_numpy()
                harm_faults, other_faults = faults[first], faults[~first]
            # Every detector down at once: one row of the overview for them all, and no chart per phase that all say the same.
            device_counts = detector_counts[detector_counts['DeviceId'] == device] if detector_counts is not None else None
            known = active_detectors(known_detectors(detector_table, device), device_counts)
            together = detectors_down_together(faults, known, device_counts) if not faults.empty else []

            # The overview.
            strip = []
            if not (faults.empty and buttons.empty):
                strip = fault_rows(_with_fault_phases(pd.concat([harm_faults, other_faults, buttons], ignore_index=True),
                                                      detector_table, ped_inputs), start, end, together, len(known))
            covered = {FOCUS_CHART_DETECTOR} if strip else set()
            mine = of_device(term_hourly, device)
            stamps = pd.to_datetime(mine['TimeStamp']) if not mine.empty else None
            in_window = mine[(stamps >= start) & (stamps < end)] if not mine.empty else mine
            all_phases = sorted(in_window.loc[in_window['Total'] > 0, 'Phase'].astype(int).unique()) if not in_window.empty else []
            panels = []
            for kind, chart in ((OVERVIEW_MAX_OUT, FOCUS_CHART_MAX_OUT), (OVERVIEW_DELAY, FOCUS_CHART_DELAY), (OVERVIEW_WAIT, FOCUS_CHART_WAIT),
                                (OVERVIEW_GREEN, FOCUS_CHART_GREEN)):
                wanted_phases = phases.get(chart)
                if not wanted_phases:
                    continue
                data = (of_device(waits, device) if kind == OVERVIEW_WAIT else delay_hours(device) if kind == OVERVIEW_DELAY
                        else mine)
                series = overview_measure(kind, data, wanted_phases)
                if series.empty:
                    continue
                if kind == OVERVIEW_GREEN:
                    series = count_by_hour(series, start, end, hourly_data.get('missing_hourly'), device)
                # Wait is measured from a call to its green: with no calls logged (every detector down) there is none to show.
                panels.append({'kind': kind, 'series': series, 'band': normal_range(series, start, end), 'phases': list(wanted_phases),
                               'title': f"{OVERVIEW_TITLES[kind]} ({overview_phase_words(wanted_phases, all_phases)})",
                               'blank': OVERVIEW_NO_WAIT if kind == OVERVIEW_WAIT else None})
                covered.add(chart)
            ticks = []
            if FOCUS_SKIPS in types:
                skipped = sorted(rows_of('phase_skips', device)['Phase'].dropna().astype(int).unique())
                bins = of_device(waits, device)
                bins = bins[bins['TotalSkips'] > 0] if not bins.empty else bins
                ticks.append({'title': 'Skips', 'empty': 'none in these days', 'phases': skipped,
                              'rows': [(f"Ph{phase}", bins.loc[bins['Phase'] == phase, 'TimeStamp'].tolist() if not bins.empty else [])
                                       for phase in skipped]})
                covered.add(FOCUS_CHART_SKIPS)
            if FOCUS_PREEMPT in types:
                alerted_rows = rows_of('preempts', device)
                alerted = sorted(alerted_rows['Preempt'].dropna().astype(int).unique())
                tsp_alerted = set(alerted_rows.loc[alerted_rows.get('Class', pd.Series(dtype=object)) == SECTION_TSP, 'Preempt']
                                  .dropna().astype(int)) if 'Class' in alerted_rows.columns else set()
                calls = of_device(preempt_calls, device)
                days = of_device(preempt_history, device)
                rail = {int(p) for p in (self.config['preempt_rail_numbers'] or [])}
                rows = []
                for number in alerted:
                    mine = calls[calls['Preempt'].astype(int) == number] if not calls.empty else calls
                    classes = mine['Class'] if 'Class' in mine.columns else pd.Series(None, index=mine.index, dtype=object)
                    if number in rail:
                        times = mine['StartTime'].tolist() if not mine.empty else []
                        rows.append((f"Rail P{number}", times, _no_calls_note(number, times, days, start)))
                        continue
                    # Emergency vehicle calls and bus calls on their own rows, so the bus pulses are not read as vehicles.
                    ev = mine[~classes.isin(TSP_CLASSES)] if not mine.empty else mine
                    times = ev['StartTime'].tolist() if not ev.empty else []
                    in_window = (mine['StartTime'] >= start) & (mine['StartTime'] < end) if not mine.empty else None
                    ev_alerted = number in set(alerted_rows.loc[alerted_rows.get('Class') != SECTION_TSP, 'Preempt']
                                               .dropna().astype(int)) if 'Class' in alerted_rows.columns else True
                    if ev_alerted or (not ev.empty and bool(in_window[~classes.isin(TSP_CLASSES)].any())):
                        # The last call before these days counts emergency vehicle calls only, not bus pulses.
                        ev_days = days
                        if not days.empty and 'Class' in days.columns:
                            ev_days = days[~days['Class'].isin(TSP_CLASSES)]
                        rows.append((f"P{number} emergency", times, _no_calls_note(number, times, ev_days, start)))
                    for cls, label in ((CLASS_BUS_PREEMPT, 'bus, ran preempt'), (CLASS_TSP, 'bus, no preempt')):
                        bus = mine[classes == cls] if not mine.empty else mine
                        if number in tsp_alerted or (not bus.empty and bool(in_window[classes == cls].any())):
                            rows.append((f"P{number} {label}", bus['StartTime'].tolist() if not bus.empty else [],
                                         'none in these days'))
                ticks.append({'title': 'Preempt Calls', 'empty': 'no calls in these days', 'rows': rows})
                covered.add(FOCUS_CHART_PREEMPT)
            gaps = no_data_hours(hourly_data.get('missing_hourly'), device, start, end)
            if gaps:
                covered.add(FOCUS_CHART_MISSING)
            overview = create_focus_overview(row['Signal'], (start, end), strip, panels, ticks, gaps)
            if overview is not None:
                add([overview], frozenset(covered), 7.5 * inch, None)

            if together:
                harm_faults = other_faults = faults.iloc[0:0]
            add(detector_charts(harm_faults), FOCUS_CHART_DETECTOR, 7.5 * inch, None)
            if FOCUS_SKIPS in types:
                # The phase skip section's chart over the days the table counts its skips (user, 2026-11-24: 08411 said 3
                # skips in 14 days while the overview, on the report's days only, showed one).
                skip_rows = rows_of('phase_skips', device)
                add(unique(self._create_phase_skip_figures(skip_rows, one, 1, days_plotted=self.config['phase_skip_retention_days'])),
                    FOCUS_CHART_SKIPS, 6.5 * inch, None)
            if FOCUS_PREEMPT in types:
                # The preempt section's own charts (calls a day over the call lengths), which the signal has left.
                drawn = self._create_preempt_figures(rows_of('preempts', device), preempt_calls, preempt_history, one)
                add(unique(created for section in PREEMPT_SECTIONS for created in drawn.get(section, [])), FOCUS_CHART_PREEMPT,
                    6.5 * inch, None)
            if not buttons.empty and ped_presses is not None:
                presses = _window_counts(ped_presses, [device], *window)
                add(unique(create_atspm_detector_health_plots(buttons, one, 1, presses, window=window, kind='ped', max_drawn=12,
                                                              ped_services=ped_services, ped_inputs=ped_inputs,
                                                              ped_cycles=ped_cycles))[:1], FOCUS_CHART_PED, 7.5 * inch, None)
            other_charts = detector_charts(other_faults)
            add(other_charts, FOCUS_CHART_DETECTOR, 7.5 * inch, None)
            figures[device] = charts[:per_signal]
            # Both detector rows share a kind of chart, so past the limit the second has to say so itself.
            kept = {id(chart[0]) for chart in figures[device]}
            if other_charts and not any(id(figure) in kept for figure in other_charts) and FOCUS_CHART_DETECTOR not in covered:
                for told in row['Rows']:
                    if told['type'] == FOCUS_OTHER_DETECTORS_ROW:
                        told['no_chart'] = True
        return figures

    def _create_preempt_figures(self, alerts_df, calls, history, signals, exclude=None, num_figures=None) -> dict:
        """{section: (figure, region) charts} for preempt alerts: stacked daily-count and call-duration charts, each section
        drawing only its own calls. The TSP charts count bus calls (bursts of pulses), split into those that ran as
        preempts and normal TSP requests, over the length of each pulse."""
        if alerts_df is None or alerts_df.empty:
            return {}
        rail = self.config['preempt_rail_numbers']
        alerts_df = _preempt_alert_classes(alerts_df, rail)
        calls = calls if calls is not None else pd.DataFrame()
        hist = history if history is not None else pd.DataFrame()
        call_sections = _history_sections(calls, rail)
        hist_sections = _history_sections(hist, rail)
        presence = hist[hist['Preempt'] == PRESENCE_PREEMPT] if not hist.empty else hist
        figures = {}
        for section in PREEMPT_SECTIONS:
            alerts = alerts_df[alerts_df['Class'] == section]
            if alerts.empty:
                continue
            section_calls = calls[call_sections == section] if not calls.empty else calls
            extra = {}
            if section == SECTION_TSP:
                days = preempt_episode_days(section_calls)
                section_history = pd.concat([df for df in (presence, days) if not df.empty]) if not days.empty else presence
                # Every bus of the week by day and time of day, normal buses (check-ins) included (user, 2026-12-02).
                extra = dict(bus_events=self.preempt_events if self.preempt_events is not None else pd.DataFrame())
            elif not hist.empty:
                section_history = pd.concat([presence, hist[(hist_sections == section) & (hist['Preempt'] != PRESENCE_PREEMPT)]])
            else:
                section_history = hist
            if section == SECTION_EV and self.config['preempt_false_calls_enabled'] and not section_calls.empty:
                lengths = pd.to_numeric(section_calls.loc[section_calls['IsValid'].fillna(False).astype(bool), 'Duration'], errors='coerce')
                if lengths.notna().any():
                    extra['usual_lengths'] = tuple(float(lengths.quantile(q)) for q in USUAL_LENGTH_QUANTILES)
            figures[section] = create_preempt_plots(
                alerts,
                section_calls,
                section_history,
                signals,
                num_figures=self.config['preempt_figures'] if num_figures is None else num_figures,
                rail_preempts=rail,
                exclude=exclude,
                **extra,
            )
        return figures

    def _create_phase_skip_figures(self, alerts_df: pd.DataFrame, signals: pd.DataFrame,
                                   num_figures: int, days_plotted: int = None, exclude: dict = None) -> list:
        """Build phase skip charts for one set of alerts, ranking devices by total skips."""
        if alerts_df is None or alerts_df.empty or self.phase_skip_summary.empty:
            return []

        alert_pairs = alerts_df[['DeviceId', 'Phase']].drop_duplicates()
        if alert_pairs.empty or self.phase_skip_waits.empty:
            return []

        ranking_source = self.phase_skip_summary.merge(alert_pairs, on=['DeviceId', 'Phase'], how='inner')
        rankings = pd.DataFrame()
        if not ranking_source.empty:
            rankings = (
                ranking_source.groupby('DeviceId', as_index=False)['AggregatedSkips']
                .sum()
                .rename(columns={'AggregatedSkips': 'TotalSkips'})
            )

        # Only the alerting signals are drawn, so only their rows are annotated.
        alert_devices = alert_pairs['DeviceId'].unique()
        alert_device_waits = self.phase_skip_waits[self.phase_skip_waits['DeviceId'].isin(alert_devices)]
        plot_phase_skip_waits = alert_device_waits.merge(
            alert_pairs.assign(AlertPhase=True),
            on=['DeviceId', 'Phase'],
            how='left'
        )
        plot_phase_skip_waits['AlertPhase'] = plot_phase_skip_waits['AlertPhase'].fillna(False).astype(bool)

        return create_phase_skip_plots(
            plot_phase_skip_waits,
            signals,
            rankings,
            num_figures,
            self.cycle_length_data,
            days_plotted=days_plotted,
            exclude=exclude,
        )

    def _suppress_alerts(self, new_alerts_df: pd.DataFrame, past_alerts_df: pd.DataFrame,
                         suppression_days: int, id_cols: list, verbosity: int, today=None) -> tuple:
        """Filters new alerts based on recent past alerts.

        Returns (surviving alerts, suppressed alerts). The suppressed frame carries
        an OngoingSince column so the report can say how long each repeat has been
        running; it is empty when nothing was suppressed.
        """
        if past_alerts_df.empty:
            return new_alerts_df, new_alerts_df.head(0)

        # The suppression_days days before today (_report_today: the day after the report day), as a daily run reads them.
        today = pd.Timestamp(datetime.now().date()) if today is None else pd.Timestamp(today).normalize()
        past_dates_naive = pd.to_datetime(past_alerts_df['Date']).dt.tz_localize(None).dt.normalize()
        recent_past_alerts = past_alerts_df[past_dates_naive > today - pd.Timedelta(days=suppression_days)]

        if recent_past_alerts.empty:
            return new_alerts_df, new_alerts_df.head(0)

        # Get unique keys from recent alerts
        suppression_keys = recent_past_alerts[id_cols].drop_duplicates()
        log_message(f"Found {len(suppression_keys)} unique items for suppression based on the last {suppression_days} days.", 2, verbosity)

        # Perform suppression using merge
        merged = new_alerts_df.merge(suppression_keys, on=id_cols, how='left', indicator=True)
        surviving_alerts_df = merged[merged['_merge'] == 'left_only'].drop(columns=['_merge'])
        suppressed_alerts_df = merged[merged['_merge'] == 'both'].drop(columns=['_merge'])

        num_suppressed = len(new_alerts_df) - len(surviving_alerts_df)
        log_message(f"Suppressed {num_suppressed} new alerts.", 1, verbosity)

        if not suppressed_alerts_df.empty:
            suppressed_alerts_df = suppressed_alerts_df.merge(
                self._ongoing_since(past_alerts_df, id_cols, suppression_days),
                on=id_cols,
                how='left',
            )

        return surviving_alerts_df, suppressed_alerts_df

    def _ongoing_since(self, past_alerts_df: pd.DataFrame, id_cols: list,
                       suppression_days: int) -> pd.DataFrame:
        """Return the start date of each key's current run of repeat alerts.

        An issue counts as one continuous run for as long as it keeps reappearing
        inside the suppression window; a longer quiet gap means the problem went
        away and later came back, so the run restarts there rather than reaching
        all the way back through the retained history.

        History holds one row per alert day, so the date is the day the issue was
        genuinely first reported.
        """
        history = past_alerts_df[id_cols + ['Date']].copy()
        history['Date'] = pd.to_datetime(history['Date']).dt.tz_localize(None).dt.normalize()
        history = history.dropna(subset=['Date']).drop_duplicates()
        if history.empty:
            return pd.DataFrame(columns=id_cols + [ONGOING_SINCE_COLUMN])

        history = history.sort_values(id_cols + ['Date'])
        gaps = history.groupby(id_cols, dropna=False)['Date'].diff()
        run_starts = gaps.isna() | (gaps > pd.Timedelta(days=suppression_days))
        history['RunId'] = run_starts.groupby([history[col] for col in id_cols], dropna=False).cumsum()

        latest_run = history.groupby(id_cols, dropna=False)['RunId'].transform('max')
        current_run = history[history['RunId'] == latest_run]

        return (
            current_run.groupby(id_cols, dropna=False, as_index=False)['Date']
            .min()
            .rename(columns={'Date': ONGOING_SINCE_COLUMN})
        )

    def _update_alert_history(self, new_alerts_df: pd.DataFrame, past_alerts_df: pd.DataFrame,
                               alert_type: str, retention_weeks: int, verbosity: int) -> pd.DataFrame:
        """Combines new and past alerts, applies retention, and returns updated history."""
        config = ALERT_CONFIG[alert_type]
        id_cols = config['id_cols']
        required_cols = id_cols + ['Date']

        # Prepare new alerts. The CUSUM checks carry every day of their window so
        # the charts have context, but only the days that actually alerted belong
        # in the history: filing the quiet days too would make a single alert look
        # like a week-long run, suppress it as a repeat on the next run, and date
        # its 'ongoing since' to before the problem started.
        if not new_alerts_df.empty:
            alert_rows = new_alerts_df
            if 'Alert' in alert_rows.columns:
                alert_rows = alert_rows[alert_rows['Alert'] == 1]
            new_alerts_to_save = alert_rows[required_cols].copy()
            new_alerts_to_save['Date'] = pd.to_datetime(new_alerts_to_save['Date'])
        else:
            new_alerts_to_save = pd.DataFrame(columns=required_cols)

        # Prepare past alerts
        if not past_alerts_df.empty:
            past_alerts_df = past_alerts_df[required_cols].copy()
        else:
            past_alerts_df = pd.DataFrame(columns=required_cols)

        # Combine past and new alerts
        to_concat = [df for df in [past_alerts_df, new_alerts_to_save] if not df.empty]
        if to_concat:
            combined_alerts = pd.concat(to_concat, ignore_index=True)
        else:
            combined_alerts = pd.DataFrame(columns=required_cols)

        # Drop duplicates
        if not combined_alerts.empty:
            combined_alerts = combined_alerts.drop_duplicates(subset=required_cols)

            # Apply retention policy
            if retention_weeks > 0:
                retention_cutoff = datetime.now() - timedelta(weeks=retention_weeks)
                combined_dates_naive = pd.to_datetime(combined_alerts['Date']).dt.tz_localize(None)
                retention_cutoff_naive = retention_cutoff.replace(tzinfo=None)
                
                retained_alerts = combined_alerts[combined_dates_naive >= retention_cutoff_naive]
                num_dropped = len(combined_alerts) - len(retained_alerts)
                if num_dropped > 0:
                    log_message(f"Dropped {num_dropped} '{alert_type}' alerts due to retention policy ({retention_weeks} weeks).", 1, verbosity)
            else:
                retained_alerts = combined_alerts
        else:
            retained_alerts = combined_alerts
            
        log_message(f"Updated {len(retained_alerts)} '{alert_type}' alerts in history", 1, verbosity)
        
        return retained_alerts
