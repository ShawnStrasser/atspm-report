"""resolved(): which detector faults are over before the end of their report day (hide_resolved_faults)."""
import pandas as pd

from atspm_report.atspm_detector_health import resolved

DAY = pd.Timestamp('2026-12-08')


def row(device, detector, spans, status='bad', kind='Vehicle'):
    return {'DeviceId': device, 'Detector': detector, 'DetectorType': kind, 'Status': status, 'Date': DAY,
            'Label': spans[0][2], 'Periods': [{'start': str(a), 'end': str(b), 'what': w} for a, b, w in spans]}


def at(hours):
    return DAY + pd.Timedelta(hours=hours)


def judge(rows, **kwargs):
    return resolved(pd.DataFrame(rows), **kwargs).tolist()


def test_a_silent_detector_that_came_back_is_over():
    assert judge([row('A', 1, [(at(-30), at(10), 'silent')])]) == [True]


def test_a_fault_lasting_to_the_end_of_the_day_is_not_over():
    assert judge([row('A', 1, [(at(-30), at(23.8), 'silent')])]) == [False]


def test_a_fault_that_came_and_went_is_not_over():
    assert judge([row('A', 1, [(at(2), at(4), 'stuck on'), (at(10), at(12), 'stuck on')])]) == [False]


def test_a_count_fault_is_not_over_when_its_period_ends_in_the_evening():
    # 09007 Det 16 on 12/8: counts too high 16:00-22:00, still counting 3x its usual at 23:00.
    assert judge([row('A', 16, [(at(16), at(22), 'counts too high')])]) == [False]


def test_a_fault_running_when_its_signal_stopped_sending_data_is_not_over():
    # Five signals stopped at 14:45 on 12/8 with detectors stuck on.
    ends = pd.Series({'A': at(15), 'B': DAY + pd.Timedelta(days=1)})
    rows = [row('A', 8, [(at(-30), at(14.9), 'stuck on')]), row('B', 8, [(at(-30), at(14.9), 'stuck on')])]
    assert judge(rows, signal_ends=ends) == [False, True]


def test_count_faults_at_a_signal_fixed_on_the_report_day_are_over():
    # 01081 on 12/8: detectors silent for days came back at 05:40; the others' counts went back to their old levels,
    # which read as too high against the broken days.
    rows = [row('A', 1, [(at(-48), at(5.7), 'silent')]), row('A', 56, [(at(9), at(24), 'counts too high')])]
    assert judge(rows) == [True, True]


def test_count_faults_after_a_fix_the_day_before_are_their_own():
    # 03123 Det 1 erratic on 12/8, the day after a fix there on 12/7.
    rows = [row('A', 31, [(at(-48), at(-22), 'silent')]), row('A', 1, [(at(0), at(24), 'busy at night')])]
    assert judge(rows) == [True, False]
