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


def test_off_by_default_and_output_unchanged():
    assert ReportGenerator({})._set_defaults({})['clearance_max_enabled'] is False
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
