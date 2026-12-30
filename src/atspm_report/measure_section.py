"""The Performance Measure Changes section: every check on atspm's per-phase measures (measure_checks) in one table.

The checks stay separate alert types (each with its own history, suppression and Ongoing rotation); only the report shows
them together, one row per alert: the measure, the kind of change, its value before and now, and what happened.
"""

from __future__ import annotations

from typing import Optional

import pandas as pd

from . import measure_checks

SECTION_TITLE = 'Performance Measure Changes'
DELAY, SPLIT, PLATOON, WAIT = 'Delay per vehicle', 'Split failures', 'Platoon ratio', 'Phase wait'


def alert_types() -> list:
    """Every measure-check alert type, in report order."""
    return list(measure_checks.MEASURE_ALERT_TYPES)


def measure_name(alert_type: str) -> str:
    """The measure an alert type watches, in plain words."""
    kind = str(alert_type)
    if kind == measure_checks.LONG_WAIT:
        return WAIT
    return DELAY if kind.startswith('delay') else SPLIT if kind.startswith('split') else PLATOON


def change_words(alert_type: str) -> str:
    """The kind of change ('Sudden rise', 'Lasting fall', ...), from the check's own title."""
    if alert_type == measure_checks.LONG_WAIT:
        return 'Long waits'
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
    if measure == WAIT:
        return f"{value:.0f} over 2 cycles"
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


def _day(value) -> str:
    stamp = pd.Timestamp(value)
    return f"{stamp:%a} {stamp.month}/{stamp.day}"


def focus_line(alert_type: str, row) -> str:
    """One alert as a Signal Focus line: 'Delay per vehicle on phase 4 rose from 10 s to 25 s on Wed 11/18'."""
    measure = measure_name(alert_type)
    if alert_type == measure_checks.LONG_WAIT:
        count = int(row['Value'])
        date = pd.to_datetime(row.get('Date'), errors='coerce')
        on = f" on {_day(date.tz_localize(None) if date.tzinfo else date)}" if pd.notna(date) else ''
        return f"Phase {int(row['Phase'])} waited over 1.5 times the cycle length {count} {'time' if count == 1 else 'times'}{on}"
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
