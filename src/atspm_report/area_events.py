"""One cause, one line: detector faults that came over many zones at the same time (user, 2026-12-29).

atspm-detector judges each detector by itself, so fog on the cameras of a town reads as a fault of every zone. The detectors
stay as judged; this groups their alerts:

- **Area** (fold_area_events): AREA_SIGNALS or more signals within AREA_MILES of one of them, each with AREA_ZONES or more
  zones stuck on in the same hour. Their detectors leave the fault tables (Status and Issue AREA_EVENT, information) and the
  report prints one line for the event, naming its signals and how many zones each had (AreaText).
- **Signal** (mark_signal_events): SIGNAL_DETECTORS or more detectors on SIGNAL_PHASES or more phases of one signal stuck on in
  the same hour read as one row of the fault tables (column SignalEvent, see atspm_detector_health.signal_wide_rows).

A detector is part of an event only when its own fault is: nearly all of its faulty time (MEMBER_SHARE) is the event's kind of
fault within MARGIN of the event's hours, and less than OUTSIDE_MINUTES of it is not. One stuck since well before, or long
after, keeps its row, and so does one whose phase lost its service. A detector stuck for more than LONG_HOURS on end is a fault
of its own, and does not count towards an event either.
"""

from __future__ import annotations

from typing import Optional

import pandas as pd

from .atspm_detector_health import AREA_EVENT, FAULT_STATUSES, MIN_CONFIDENCE, VEHICLE
from .detector_triage import FAULT_KINDS, OTHER_PHASES, SERVICE_LOST
from .preempt_cascade import signal_neighbours

STUCK_LABELS = tuple(label for label, kind in FAULT_KINDS.items() if kind == 'Stuck on')
AREA_MILES = 10.0
AREA_SIGNALS, AREA_ZONES = 3, 3
SIGNAL_DETECTORS, SIGNAL_PHASES = 5, 3
HOUR_MINUTES = 15.0             # a zone is stuck in an hour with this many minutes of it
LONG_HOURS = 24.0
JOIN_GAP = pd.Timedelta(hours=3)    # hours of one place this close are one event
MARGIN = pd.Timedelta(hours=2)
MEMBER_SHARE, OUTSIDE_MINUTES = 0.8, 60.0
# On one signal's row, which names its detectors, a zone that came and went again is part of the event with most of its time.
SIGNAL_SHARE, SIGNAL_OUTSIDE_MINUTES = 0.5, 240.0
EVENT_COLUMNS = ['AreaEvent', 'AreaText']


def _hours(findings: pd.DataFrame, labels) -> pd.DataFrame:
    """DeviceId, Detector, Hour of each vehicle zone with HOUR_MINUTES or more of a fault with one of the labels in the hour. A
    fault of more than LONG_HOURS on end is left out."""
    columns = ['DeviceId', 'Detector', 'Hour']
    if findings is None or findings.empty:
        return pd.DataFrame(columns=columns)
    f = findings[(findings['DetectorType'] == VEHICLE) & findings['Label'].isin(labels) & (findings['Confidence'] >= MIN_CONFIDENCE)
                 & findings['Start'].notna() & (findings['End'] > findings['Start'])]
    rows = []
    for (device, detector), group in f.sort_values('Start').groupby([f['DeviceId'].astype(str), f['Detector'].astype(int)]):
        spans = []
        for start, end in zip(group['Start'], group['End']):
            if spans and start <= spans[-1][1] + pd.Timedelta(minutes=15):
                spans[-1][1] = max(spans[-1][1], end)
            else:
                spans.append([start, end])
        minutes = {}
        for start, end in spans:
            if end - start > pd.Timedelta(hours=LONG_HOURS):
                continue
            for hour in pd.date_range(start.floor('h'), end, freq='h'):
                minutes[hour] = minutes.get(hour, 0.0) + (min(end, hour + pd.Timedelta(hours=1)) - max(start, hour)).total_seconds() / 60
        rows += [(device, detector, hour) for hour, total in minutes.items() if total >= HOUR_MINUTES]
    return pd.DataFrame(rows, columns=columns)


def _spans(hours) -> list:
    """[(start, end)] of the hours, those JOIN_GAP or less apart joined."""
    spans = []
    for hour in sorted(hours):
        if spans and hour - spans[-1][1] <= JOIN_GAP:
            spans[-1][1] = hour + pd.Timedelta(hours=1)
        else:
            spans.append([hour, hour + pd.Timedelta(hours=1)])
    return [tuple(span) for span in spans]


def area_events(findings: pd.DataFrame, signals: pd.DataFrame) -> list:
    """The events of stuck zones over an area, in time order: [{'start', 'end', 'zones': {DeviceId: set of detectors}}]. None
    without the signals' coordinates."""
    near = signal_neighbours(signals, AREA_MILES)
    if near.empty:
        return []
    hours = _hours(findings, STUCK_LABELS)
    busy = hours[hours.groupby(['DeviceId', 'Hour'])['Detector'].transform('nunique') >= AREA_ZONES]
    around = near.groupby('DeviceId')['NextDeviceId'].agg(set).to_dict()
    events = []
    for hour, rows in busy.groupby('Hour', sort=True):
        zones = rows.groupby('DeviceId')['Detector'].agg(set).to_dict()
        places = []
        for device in zones:
            place = {device} | (around.get(device, set()) & set(zones))
            if len(place) >= AREA_SIGNALS:
                joined = [p for p in places if p & place]
                places = [p for p in places if not p & place] + [place.union(*joined)]
        for place in places:
            # An hour goes on with the events it shares a signal with, JOIN_GAP or less before.
            before = [e for e in events if set(e['zones']) & place and hour - e['end'] <= JOIN_GAP]
            event = {'start': min([hour] + [e['start'] for e in before]), 'end': hour + pd.Timedelta(hours=1), 'zones': {}}
            for found in [e['zones'] for e in before] + [{device: zones[device] for device in place}]:
                for device, detectors in found.items():
                    event['zones'].setdefault(device, set()).update(detectors)
            events = [e for e in events if not any(e is b for b in before)] + [event]
    return sorted(events, key=lambda e: e['start'])


def _part_of(periods, labels, spans, share: float = MEMBER_SHARE, outside_minutes: float = OUTSIDE_MINUTES) -> bool:
    """Whether a fault with these periods is part of an event over the spans (start, end)."""
    inside = outside = 0.0
    for period in periods or []:
        start, end = pd.to_datetime(period.get('start'), errors='coerce'), pd.to_datetime(period.get('end'), errors='coerce')
        if pd.isna(start) or pd.isna(end):
            return False
        minutes = (end - start).total_seconds() / 60
        if period.get('what') in labels and any(start >= a - MARGIN and end <= b + MARGIN for a, b in spans):
            inside += minutes
        else:
            outside += minutes
    return inside > 0 and outside < outside_minutes and inside >= share * (inside + outside)


def _own_row(alerts: pd.DataFrame) -> pd.Series:
    """The alerts that keep their row whatever happened around them: not a vehicle fault, or the phase lost its service."""
    keep = ~alerts['Status'].isin(FAULT_STATUSES) | (alerts['DetectorType'] != VEHICLE)
    return keep | alerts['Tier'].eq(SERVICE_LOST) if 'Tier' in alerts.columns else keep


def _when(start, end) -> str:
    day = lambda t: f"{t:%a} {t.month}/{t.day} {t:%H:%M}"
    return f"{day(start)} to {f'{end:%H:%M}' if end.normalize() == start.normalize() else day(end)}"


def _named(zones: dict, names: dict) -> str:
    found = sorted((names.get(device, device), len(detectors)) for device, detectors in zones.items())
    return ', '.join(f"{name} ({count})" for name, count in found)


def _event_key(event: dict) -> str:
    return f"{event['start']:%Y-%m-%d %H} {min(event['zones'])}"


def _names(signals: pd.DataFrame) -> dict:
    from .coordination_check import signal_number
    return {str(device): signal_number(name) for device, name in zip(signals['DeviceId'], signals['Name'])}


def _fold(alerts: pd.DataFrame, events: list, labels, text, names: dict) -> pd.DataFrame:
    """The alerts with those that are part of an event as AREA_EVENT rows carrying its text, which names the signals where they
    were measured to harm other phases."""
    if alerts is None or alerts.empty or not events:
        return alerts
    out = alerts.copy()
    for column in EVENT_COLUMNS:
        if column not in out.columns:
            out[column] = None
        out[column] = out[column].astype(object)
    own = _own_row(out)
    for event in events:
        folded = []
        for index in out.index[~own & out['Status'].isin(FAULT_STATUSES)]:
            device, detector = str(out.at[index, 'DeviceId']), int(out.at[index, 'Detector'])
            if (detector in event['zones'].get(device, ())
                    and _part_of(out.at[index, 'Periods'], labels, [(event['start'], event['end'])])):
                out.at[index, 'Status'] = out.at[index, 'Issue'] = AREA_EVENT
                out.at[index, 'AreaEvent'] = _event_key(event)
                folded.append(index)
        if folded:
            harmed = (sorted({names.get(d, d) for d in out.loc[folded, 'DeviceId'][out.loc[folded, 'Tier'].eq(OTHER_PHASES)].astype(str)})
                      if 'Tier' in out.columns else [])
            out.loc[folded, 'AreaText'] = f"{text(event)}.{' Harm to other phases at ' + ', '.join(harmed) + '.' if harmed else ''}"
    return out


def fold_area_events(alerts: pd.DataFrame, findings: pd.DataFrame, signals: pd.DataFrame) -> pd.DataFrame:
    """The health alerts with the detectors of an area event as information rows: 'Sun 12/27 07:00 to 10:00: 111 detectors stuck
    on together at 16 signals in one area: 08037 (5), ... Harm to other phases at 08096.' findings: the health window's."""
    if alerts is None or alerts.empty:
        return alerts
    names = _names(signals)

    def text(event):
        return (f"{_when(event['start'], event['end'])}: {sum(map(len, event['zones'].values()))} detectors stuck on together at "
                f"{len(event['zones'])} signals in one area: {_named(event['zones'], names)}")
    return _fold(alerts, area_events(findings, signals), STUCK_LABELS, text, names)


def mark_signal_events(alerts: pd.DataFrame, findings: pd.DataFrame, info: pd.DataFrame) -> pd.DataFrame:
    """The health alerts with a SignalEvent on the fault rows of a signal's event, and one urgency for them all: the most
    urgent row's, so they read as one row of one table."""
    if alerts is None or alerts.empty or info is None or info.empty:
        return alerts
    hours = _hours(findings, STUCK_LABELS).merge(
        info[['DeviceId', 'Detector', 'Phase']].astype({'DeviceId': str, 'Detector': int}), on=['DeviceId', 'Detector'], how='left')
    per_hour = hours.groupby(['DeviceId', 'Hour']).agg(detectors=('Detector', 'nunique'), phases=('Phase', 'nunique'))
    per_hour = per_hour[(per_hour['detectors'] >= SIGNAL_DETECTORS) & (per_hour['phases'] >= SIGNAL_PHASES)].reset_index()
    if per_hour.empty:
        return alerts
    out = alerts.assign(SignalEvent=None)
    out['SignalEvent'] = out['SignalEvent'].astype(object)
    own = _own_row(out)
    for device, found in per_hour.groupby('DeviceId'):
        mine = out.index[~own & (out['DeviceId'].astype(str) == device)]
        for start, end in _spans(found['Hour']):
            zones = set(hours.loc[(hours['DeviceId'] == device) & hours['Hour'].between(start, end, inclusive='left'), 'Detector'])
            # A finding with no time of its own (busy at night...) says how the zone counted that day, not of another fault.
            members = [index for index in mine if pd.isna(out.at[index, 'SignalEvent']) and int(out.at[index, 'Detector']) in zones
                       and _part_of(_timed(out.at[index, 'Periods']), STUCK_LABELS, [(start, end)],
                                                                                  SIGNAL_SHARE, SIGNAL_OUTSIDE_MINUTES)]
            if len(members) < SIGNAL_DETECTORS:
                continue
            out.loc[members, 'SignalEvent'] = f'{start:%Y-%m-%d %H}'
            if 'TriageRank' in out.columns:
                ranks = pd.to_numeric(out.loc[members, 'TriageRank'], errors='coerce').dropna()
                lead = ranks.idxmin() if len(ranks) else None
                if lead is not None and out.at[lead, 'Tier'] == OTHER_PHASES:
                    for column in SHARED_COLUMNS:
                        if column in out.columns:
                            out.loc[members, column] = pd.Series([out.at[lead, column]] * len(members), index=members, dtype=out[column].dtype)
    return out


# What the detectors of a signal's event take from its most urgent row.
SHARED_COLUMNS = ('Tier', 'ImpactText', 'ImpactLabel', 'ImpactLines', 'HurtPhases', 'TriageRank')


def _timed(periods) -> list:
    from .atspm_detector_health import WHOLE_WINDOW_LABELS
    return [period for period in periods or [] if period.get('what') not in WHOLE_WINDOW_LABELS and period.get('what') != 'spiky counts']


def area_event_spans(findings: pd.DataFrame, signals: pd.DataFrame) -> dict:
    """{AreaEvent: (event, spans)} for the events' charts. spans: Signal, Detector, Start, End of the times each detector of the
    event was stuck on, within MARGIN of the event's hours."""
    if findings is None or findings.empty:
        return {}
    names, charts = _names(signals), {}
    for event in area_events(findings, signals):
        first, last = event['start'] - MARGIN, event['end'] + MARGIN
        f = findings[(findings['DetectorType'] == VEHICLE) & findings['Label'].isin(STUCK_LABELS) & (findings['Confidence'] >= MIN_CONFIDENCE)
                     & (findings['Start'] < last) & (findings['End'] > first)]
        f = f[[int(detector) in event['zones'].get(str(device), ()) for device, detector in zip(f['DeviceId'], f['Detector'])]]
        charts[_event_key(event)] = event, pd.DataFrame({
            'Signal': f['DeviceId'].astype(str).map(lambda device: names.get(device, device)), 'Detector': f['Detector'].astype(int),
            'Start': f['Start'].clip(lower=first), 'End': f['End'].clip(upper=last)}).sort_values(['Signal', 'Detector', 'Start'], ignore_index=True)
    return charts


def area_lines(alerts: Optional[pd.DataFrame], signals: pd.DataFrame, region: Optional[str] = None) -> list:
    """The lines of the events a report tells: those with a signal of its region, in time order."""
    return [text for _, text in area_rows(alerts, signals, region)]


def area_rows(alerts: Optional[pd.DataFrame], signals: pd.DataFrame, region: Optional[str] = None) -> list:
    """area_lines with each event's key: [(AreaEvent, line)]."""
    if alerts is None or alerts.empty or 'AreaText' not in alerts.columns:
        return []
    rows = alerts[(alerts['Status'] == AREA_EVENT) & alerts['AreaText'].notna()]
    if region and region != 'All Regions':
        rows = rows[rows['DeviceId'].astype(str).isin(signals.loc[signals['Region'] == region, 'DeviceId'].astype(str))]
    rows = rows.drop_duplicates('AreaEvent').sort_values('AreaEvent')
    return list(zip(rows['AreaEvent'], rows['AreaText']))
