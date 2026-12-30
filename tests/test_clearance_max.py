"""Clearance over the MUTCD maximum (clearance_max_enabled) and the yellow-by-plan case the median check already tells."""

import pandas as pd
import pytest

from atspm_report.clearance_processing import CLEARANCE_ALERT_COLUMNS, process_clearance_intervals
from atspm_report.generator import ReportGenerator
from atspm_report.signal_focus import _clearance_problems
from atspm_report.table_generation import prepare_clearance_interval_alerts_table

ON = {'clearance_max_enabled': True}


def _timeline(durations, event_class='Yellow', event_value=2, device_id='1'):
    start = pd.Timestamp('2026-05-26 14:00:00')
    starts = [start + pd.Timedelta(minutes=i) for i in range(len(durations))]
    return pd.DataFrame({
        'DeviceId': [device_id] * len(durations), 'StartTime': starts,
        'EndTime': [ts + pd.Timedelta(seconds=float(d)) for ts, d in zip(starts, durations)],
        'Duration': durations, 'IsValid': [True] * len(durations),
        'EventClass': [event_class] * len(durations), 'EventValue': [event_value] * len(durations),
    })


def test_on_by_default_and_output_unchanged_when_off():
    assert ReportGenerator({})._set_defaults({})['clearance_max_enabled'] is True
    assert process_clearance_intervals(_timeline([6.5] * 20)).empty
    alerts = process_clearance_intervals(_timeline([4.0] * 19 + [4.5]))
    assert list(alerts.columns) == CLEARANCE_ALERT_COLUMNS


def test_steady_yellow_over_six_seconds_is_told():
    alerts = process_clearance_intervals(_timeline([6.5] * 20), ON)
    assert len(alerts) == 1
    row = alerts.iloc[0]
    assert row['MaxSeconds'] == 6.0 and row['ShortCount'] == 0 and row['LongCount'] == 0
    assert row['MaxAbsDelta'] == pytest.approx(0.5)
    assert row['Date'] == pd.Timestamp('2026-05-26')


def test_yellow_within_tolerance_of_the_maximum_is_not():
    assert process_clearance_intervals(_timeline([6.1] * 20), ON).empty


def test_red_judged_on_its_usual_value_not_single_intervals():
    # red extension: a few long reds over a usual 2 s red are allowed to vary
    assert process_clearance_intervals(_timeline([2.0] * 17 + [8.0] * 3, event_class='Red'), ON).empty
    alerts = process_clearance_intervals(_timeline([7.0] * 20, event_class='Red'), ON)
    assert len(alerts) == 1 and alerts.iloc[0]['MaxSeconds'] == 6.0


def test_overlaps_are_not_judged():
    assert process_clearance_intervals(_timeline([6.5] * 20, event_class='Overlap Red'), ON).empty


def test_too_few_intervals_are_no_timing():
    # judged on CLEARANCE_MAX_MIN_SAMPLES (10) or more of its intervals in the day
    assert process_clearance_intervals(_timeline([6.5] * 9), ON).empty
    assert len(process_clearance_intervals(_timeline([6.5] * 10), ON)) == 1


def test_maximums_are_configurable():
    config = {**ON, 'clearance_yellow_max_seconds': 7.0}
    assert process_clearance_intervals(_timeline([6.5] * 20), config).empty


def test_yellow_that_differs_by_plan_is_already_told_without_the_switch():
    # two timing plans, 4.0 s and 4.5 s yellow in one day: the 4.5 s ones are long against the median
    alerts = process_clearance_intervals(_timeline([4.0] * 30 + [4.5] * 20))
    assert len(alerts) == 1 and alerts.iloc[0]['LongCount'] == 20


def test_table_and_signal_focus_say_it():
    alerts = process_clearance_intervals(_timeline([6.5] * 20), ON)
    signals = pd.DataFrame({'DeviceId': ['1'], 'Name': ['Main & 1st'], 'Region': ['North']})
    table, total = prepare_clearance_interval_alerts_table(alerts, signals)
    assert total == 1
    assert table.iloc[0]['Details'] == 'Of 20 samples, usually 6.5s, over 6.0s maximum'
    problems = _clearance_problems(alerts)
    assert len(problems) == 1 and problems[0]['Points'] > 0
    assert 'usually 6.5 s, over 6.0 s maximum' in str(problems[0]['Lines'])


def _generate(timeline, signals, past_alerts):
    from unittest.mock import patch
    generator = ReportGenerator({'verbosity': 0, 'figures_per_device': 1, 'clearance_max_enabled': True})
    with patch('atspm_report.generator.create_device_plots', return_value=[]), \
         patch('atspm_report.generator.create_phase_skip_plots', return_value=[]), \
         patch('atspm_report.generator.generate_pdf_report', return_value={}):
        return generator.generate(signals=signals, timeline=timeline, past_alerts=past_alerts)


def test_generate_tells_it_then_holds_it_back_as_ongoing():
    from datetime import datetime, timedelta
    signals = pd.DataFrame([{'DeviceId': 'c1', 'Name': 'Clearance Signal', 'Region': 'R1'}])
    now = datetime(2026, 12, 8, 12, 0, 0, 200000)
    timeline = pd.DataFrame({
        'DeviceId': ['c1'] * 12, 'StartTime': [now - timedelta(minutes=i) for i in range(12)],
        'EndTime': [now - timedelta(minutes=i) + timedelta(seconds=6.5) for i in range(12)],
        'Duration': [6.5] * 12, 'IsValid': [True] * 12, 'EventClass': ['Yellow'] * 12, 'EventValue': [2] * 12,
    })
    first = _generate(timeline, signals, {})
    told = first['alerts']['clearance_intervals']
    assert len(told) == 1 and told.iloc[0]['MaxSeconds'] == 6.0
    history = first['updated_past_alerts']['clearance_intervals']
    assert len(history) == 1 and 'MaxSeconds' not in history.columns

    second = _generate(timeline, signals, {'clearance_intervals': history})
    assert second['alerts']['clearance_intervals'].empty
    held = second['held_back_alerts']['clearance_intervals']
    assert len(held) == 1 and held.iloc[0]['MaxSeconds'] == 6.0


def _overlap(ends):
    """Overlap 9 of signal 1, a minute apart: each (yellows logged one after the other, [(phase, its yellow) that end with it])."""
    rows = []
    for i, (yellows, phases) in enumerate(ends):
        t = pd.Timestamp('2026-05-26 14:00:00') + pd.Timedelta(minutes=i)
        rows.append((t - pd.Timedelta(seconds=20), t, 'Overlap Green', 9))
        rows += [(t, t + pd.Timedelta(seconds=length), 'Yellow', phase) for phase, length in phases]
        for length in yellows:
            rows.append((t, t + pd.Timedelta(seconds=length), 'Overlap Yellow', 9))
            t += pd.Timedelta(seconds=length)
    frame = pd.DataFrame(rows, columns=['StartTime', 'EndTime', 'EventClass', 'EventValue'])
    return frame.assign(DeviceId='1', IsValid=True, Duration=(frame['EndTime'] - frame['StartTime']).dt.total_seconds())


def _overlap_alerts(ends):
    found = process_clearance_intervals(_overlap(ends))
    return found[found['EventClass'] == 'Overlap Yellow']


def test_an_overlap_yellow_may_match_either_phase_it_ends_with():
    usual = [([4.0], [(2, 4.0)])] * 30 + [([3.5], [(3, 3.5)])] * 6
    assert _overlap_alerts(usual + [([3.5], [(2, 4.0), (3, 3.5)]), ([4.0], [(2, 4.0), (3, 3.5)])]).empty
    assert _overlap_alerts(usual + [([3.0], [(3, 3.5)])]).iloc[0].ShortCount == 1   # under the minimum: always told
    assert _overlap_alerts(usual + [([3.5], [(2, 4.0)])]).iloc[0].ShortCount == 1


def test_a_yellow_logged_twice_is_measured_from_its_first_record():
    usual = [([3.5], [(5, 3.5)])] * 20
    assert _overlap_alerts(usual + [([0.5, 3.0], [(5, 3.5)])]).empty
    short = _overlap_alerts(usual + [([0.1, 3.0], [(5, 3.5)])]).iloc[0]
    assert short.ShortCount == 1 and short.RepresentativeShortDuration == pytest.approx(3.1)
