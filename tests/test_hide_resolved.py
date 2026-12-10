"""resolved(): which detector faults are over before the end of their report day (hide_resolved_faults): one unbroken
fault whose detector's counts since it ended are back to its usual level."""
import pandas as pd

from atspm_report.atspm_detector_health import resolved

DAY = pd.Timestamp('2026-12-08')    # a Tuesday
END = DAY + pd.Timedelta(days=1)


def row(detector, spans, status='bad', kind='Vehicle', device='A'):
    return {'DeviceId': device, 'Detector': detector, 'DetectorType': kind, 'Status': status, 'Date': DAY,
            'Label': spans[0][2], 'Periods': [{'start': str(a), 'end': str(b), 'what': w} for a, b, w in spans]}


def at(hours):
    return DAY + pd.Timedelta(hours=hours)


def counts(detector, per_bin, start=-72, device='A'):
    stamps = pd.date_range(at(start), END, freq='15min', inclusive='left')
    return pd.DataFrame({'DeviceId': device, 'Detector': detector, 'TimeStamp': stamps, 'Total': per_bin})


def usual(detector, per_bin, device='A'):
    clocks = pd.date_range('2026-01-01', periods=96, freq='15min').time
    return pd.DataFrame([{'DeviceId': device, 'Detector': detector, 'weekend': w, 'clock': c, 'Total': per_bin}
                         for w in (False, True) for c in clocks])


def judge(rows, count_frames, usual_frames, ends=None):
    ends = ends if ends is not None else pd.Series({'A': END})
    return resolved(pd.DataFrame(rows), pd.concat(count_frames), pd.concat(usual_frames), ends).tolist()


def test_a_silent_detector_counting_its_usual_again_is_over():
    assert judge([row(1, [(at(-30), at(10), 'silent')])], [counts(1, 5)], [usual(1, 5)]) == [True]


def test_a_silent_detector_still_counting_too_little_is_not_over():
    # 12065 Det 8 on 12/8: its silent period ended at 15:00, then it counted 9 % of its usual.
    assert judge([row(1, [(at(-30), at(15), 'silent')])], [counts(1, 1)], [usual(1, 10)]) == [False]


def test_counts_too_high_still_too_high_after_its_period_is_not_over():
    # 09007 Det 16 on 12/8: counts too high 16:00-22:00, still about twice its usual after.
    assert judge([row(16, [(at(16), at(22), 'counts too high')])], [counts(16, 10)], [usual(16, 5)]) == [False]


def test_counts_too_high_back_to_usual_is_over():
    assert judge([row(16, [(at(5), at(9), 'counts too high')])], [counts(16, 5)], [usual(16, 5)]) == [True]


def test_too_little_traffic_to_tell_keeps_the_fault():
    # 04115 Det 18: a detector that counts a few a day; one count after a silent spell tells nothing.
    assert judge([row(18, [(at(-30), at(20), 'silent')])], [counts(18, 0.1)], [usual(18, 0.1)]) == [False]


def test_a_fault_lasting_to_the_end_of_the_day_is_not_over():
    assert judge([row(1, [(at(-30), at(23.8), 'silent')])], [counts(1, 5)], [usual(1, 5)]) == [False]


def test_a_fault_that_came_and_went_is_not_over():
    rows = [row(1, [(at(2), at(4), 'stuck on'), (at(10), at(12), 'stuck on')])]
    assert judge(rows, [counts(1, 5)], [usual(1, 5)]) == [False]


def test_a_fault_running_when_its_signal_stopped_sending_data_is_not_over():
    # Five signals stopped at 14:45 on 12/8 with detectors stuck on.
    ends = pd.Series({'A': at(15), 'B': END})
    rows = [row(8, [(at(-30), at(14.9), 'stuck on')]), row(8, [(at(-30), at(14.9), 'stuck on')], device='B')]
    assert judge(rows, [counts(8, 5), counts(8, 5, device='B')], [usual(8, 5), usual(8, 5, device='B')], ends) == [False, True]


def test_ped_buttons_and_labels_counts_cannot_judge_are_never_over():
    rows = [row(2, [(at(-30), at(10), 'silent')], kind='Ped'), row(3, [(at(-30), at(10), 'no daily pattern')])]
    assert judge(rows, [counts(2, 5), counts(3, 5)], [usual(2, 5), usual(3, 5)]) == [False, False]


def minutes(detector, days, device='A'):
    return pd.DataFrame({'DeviceId': device, 'Detector': detector, 'Date': [pd.Timestamp(d) for d in days],
                         'BadMinutes': 30.0, 'SuspectMinutes': 0.0})


def test_a_detector_whose_faults_keep_coming_back_is_never_over():
    # 2B358 Det 9: stuck on 2 hours on 12/7 and fine after, but faulty on 8 other days of the 3 weeks before.
    rows = [row(9, [(at(-24), at(-22), 'stuck on')])]
    history = minutes(9, ['2026-11-20', '2026-11-28'])
    assert resolved(pd.DataFrame(rows), counts(9, 5), usual(9, 5), pd.Series({'A': END}), history, at(-48)).tolist() == [False]
    assert resolved(pd.DataFrame(rows), counts(9, 5), usual(9, 5), pd.Series({'A': END}), minutes(9, ['2026-11-20']), at(-48)).tolist() == [True]


def test_the_days_a_long_fault_ran_into_the_window_are_not_a_return():
    # 01081: silent from 11/29 straight into the window; those days are the same fault.
    rows = [row(1, [(at(-48), at(5.7), 'silent')])]
    history = minutes(1, ['2026-11-29', '2026-11-30', '2026-12-01', '2026-12-02', '2026-12-05'])
    assert resolved(pd.DataFrame(rows), counts(1, 5), usual(1, 5), pd.Series({'A': END}), history, at(-48)).tolist() == [True]
