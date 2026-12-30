"""The Performance Measure Changes section: every check on atspm's per-phase measures (measure_checks) in one table.

The checks stay separate alert types (each with its own history, suppression and Ongoing rotation); only the report shows
them together, one row per alert: the measure, the kind of change, its value before and now, and what happened. Long waits
are not a change of a measure: they have a section of their own, Long Waits, right after Phase Skips (long_wait_table).
"""

from __future__ import annotations

from typing import Optional

import pandas as pd

from . import measure_checks

SECTION_TITLE = 'Performance Measure Changes'
DELAY, SPLIT, PLATOON = 'Delay per vehicle', 'Split failures', 'Platoon ratio'
LONG_WAITS_TITLE = 'Long Waits'
LONG_WAITS_NOTE = ('The phase was called and waited over 1.5 times the cycle length, but the signal did not pass it by, so it is not a '
                   f'skip. Listed at {measure_checks.LONG_WAIT_MIN_PER_DAY} or more long waits a day at a signal.')


def alert_types() -> list:
    """The alert types of this section, in report order."""
    return [alert_type for alert_type in measure_checks.MEASURE_ALERT_TYPES if alert_type != measure_checks.LONG_WAIT]


def measure_name(alert_type: str) -> str:
    """The measure an alert type watches, in plain words."""
    kind = str(alert_type)
    return DELAY if kind.startswith('delay') else SPLIT if kind.startswith('split') else PLATOON


def change_words(alert_type: str) -> str:
    """The kind of change ('Sudden rise', 'Lasting fall', ...), from the check's own title."""
    title = measure_checks.SECTION_TITLES.get(alert_type, '')
    words = title.split(' in ')[0] if ' in ' in title else f"{title.split(' ')[0]} trend"
    return words[:1].upper() + words[1:].lower()


def value_text(measure: str, value) -> str:
    """A measure's value as the reader reads it: seconds, percent of cycles, or the ratio."""
    if value is None or pd.isna(value):
        return ''
    if measure == DELAY:
        return f"{value:.0f} s"
    if measure == SPLIT:
        return f"{100 * value:.0f} %"
    return f"{value:.2f}"


def combined(alerts: Optional[dict]) -> pd.DataFrame:
    """All measure-check alerts of one report in one frame, each row with AlertType, Measure, Change, Before and Now."""
    frames = []
    for alert_type in alert_types():
        frame = (alerts or {}).get(alert_type)
        if frame is None or frame.empty:
            continue
        measure = measure_name(alert_type)
        frames.append(frame.assign(AlertType=alert_type, Measure=measure, Change=change_words(alert_type), _order=len(frames),
                                   Before=[value_text(measure, v) for v in frame.get('Usual', pd.Series(None, index=frame.index))],
                                   Now=[value_text(measure, v) for v in frame.get('Value', pd.Series(None, index=frame.index))]))
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def prepare_table(alerts: Optional[dict], signals_df: Optional[pd.DataFrame], region=None, max_rows: int = 10) -> tuple:
    """(table rows, total) of the section: Signal, Phase, Measure, Change, Before, Now and What Happened, by signal name, with
    the Ongoing date for held-back repeats."""
    from .table_generation import _add_ongoing_column
    rows = combined(alerts)
    if rows.empty or signals_df is None:
        return pd.DataFrame(), 0
    info = signals_df.assign(DeviceId=signals_df['DeviceId'].astype(str))[['DeviceId', 'Name', 'Region']].drop_duplicates('DeviceId')
    rows = rows.assign(DeviceId=rows['DeviceId'].astype(str)).merge(info, on='DeviceId', how='inner')
    if region and region != 'All Regions':
        rows = rows[rows['Region'] == region]
    if rows.empty:
        return pd.DataFrame(), 0
    total = len(rows)
    rows = rows.sort_values(['Name', 'Phase', '_order']).head(max_rows if max_rows > 0 else len(rows))
    rows = rows.assign(Signal=rows['Name'], Phase=rows['Phase'].astype(int), **{'What Happened': rows['Text']})
    rows, columns = _add_ongoing_column(rows, ['Signal', 'Phase', 'Measure', 'Change', 'Before', 'Now', 'What Happened'])
    return rows[columns].reset_index(drop=True), total


def long_wait_table(alerts: Optional[pd.DataFrame], signals_df: Optional[pd.DataFrame], region=None, max_rows: int = 10) -> tuple:
    """(table rows, total) of the Long Waits section: Signal, Date, Phase and Long Waits (the phase's that day), a signal's rows
    together, the signal with the most long waits first, with the Ongoing date for held-back repeats."""
    from .table_generation import _add_ongoing_column, head_by_signal
    if alerts is None or alerts.empty or signals_df is None:
        return pd.DataFrame(), 0
    info = signals_df.assign(DeviceId=signals_df['DeviceId'].astype(str))[['DeviceId', 'Name', 'Region']].drop_duplicates('DeviceId')
    rows = alerts.assign(DeviceId=alerts['DeviceId'].astype(str)).merge(info, on='DeviceId', how='inner')
    if region and region != 'All Regions':
        rows = rows[rows['Region'] == region]
    if rows.empty:
        return pd.DataFrame(), 0
    rows = rows.assign(Signal=rows['Name'], Date=pd.to_datetime(rows['Date']).dt.strftime('%Y-%m-%d'), Phase=rows['Phase'].astype(int),
                       _total=rows.groupby('DeviceId')['Value'].transform('sum'), **{'Long Waits': rows['Value'].astype(int)})
    rows = rows.sort_values(['_total', 'Signal', 'Phase'], ascending=[False, True, True])
    total = len(rows)
    rows, columns = _add_ongoing_column(head_by_signal(rows, max_rows) if max_rows > 0 else rows, ['Signal', 'Date', 'Phase', 'Long Waits'])
    return rows[columns].reset_index(drop=True), total


def _day(value) -> str:
    stamp = pd.Timestamp(value)
    return f"{stamp:%a} {stamp.month}/{stamp.day}"


def focus_line(alert_type: str, row) -> str:
    """One alert as a Signal Focus line: 'Delay per vehicle on phase 4 rose from 10 s to 25 s on Wed 11/18'."""
    if alert_type == measure_checks.LONG_WAIT:
        count = int(row['Value'])
        date = pd.to_datetime(row.get('Date'), errors='coerce')
        on = f" on {_day(date.tz_localize(None) if date.tzinfo else date)}" if pd.notna(date) else ''
        return f"Phase {int(row['Phase'])} waited over 1.5 times the cycle length {count} {'time' if count == 1 else 'times'}{on}"
    measure = measure_name(alert_type)
    before, now = value_text(measure, row.get('Usual')), value_text(measure, row.get('Value'))
    text = f"{measure} on phase {int(row['Phase'])}"
    if before and now:
        text += f" {'fell' if row['Value'] < row['Usual'] else 'rose'} from {before} to {now}"
    else:
        text += f": {change_words(alert_type).lower()}"
    date = pd.to_datetime(row.get('Date'), errors='coerce')
    if pd.notna(date):
        date = date.tz_localize(None) if date.tzinfo else date
        when = 'since' if str(alert_type).endswith('change') else 'to' if str(alert_type).endswith('trend') else 'on'
        if when == 'since':
            # A lasting change is told _change_lag_days() after the day it began; 'since' names that day.
            date = date - pd.Timedelta(days=measure_checks._change_lag_days())
        text += f" {'in the days ' if when == 'to' else ''}{when} {_day(date)}"
    return text
