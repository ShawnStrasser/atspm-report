"""Which days a detector fault is compared with (detector_triage): holidays, weekends, days of false calls."""

import pandas as pd
import pytest

from atspm_report.atspm_detector_health import daily_minutes, update_minutes_history
from atspm_report.detector_triage import (
    DATA_ONLY, NOT_MEASURED, OTHER_PHASES, SERVICE_LOST, false_call_days, rank_detectors, usual_detector_counts, weekend_dates,
)
from atspm_report.visualization import _served_words

DETECTORS = pd.DataFrame([('A', 5, 2, 'Presence'), ('A', 6, 4, 'Presence')], columns=['DeviceId', 'Detector', 'Phase', 'Function'])


def tables(days, greens, wait=lambda ts, phase: 20.0):
    """greens(ts, phase): gap outs of a phase of signal A in a 15-minute bin."""
    bins = [ts for day in days for ts in pd.date_range(day, periods=96, freq='15min')]
    return {
        'terminations': pd.DataFrame([(ts, 'A', phase, 'GapOut', greens(ts, phase)) for ts in bins for phase in (2, 4)],
                                     columns=['TimeStamp', 'DeviceId', 'Phase', 'PerformanceMeasure', 'Total']),
        'phase_wait': pd.DataFrame([(ts, 'A', phase, wait(ts, phase)) for ts in bins for phase in (2, 4)],
                                   columns=['TimeStamp', 'DeviceId', 'Phase', 'AvgPhaseWait']),
        'has_data': pd.DataFrame({'TimeStamp': bins, 'DeviceId': 'A'})}


def judge(report_day, greens, periods, label='silent', history_days=None, missing=(), wait=lambda ts, phase: 20.0, **kwargs):
    day = pd.Timestamp(report_day)
    days = [d for d in pd.date_range(day - pd.Timedelta(days=20), day) if f'{d:%Y-%m-%d}' not in missing]
    findings = pd.DataFrame([('A', 'Vehicle', 5, pd.Timestamp(a), pd.Timestamp(b), label, 0.8) for a, b in periods],
                            columns=['DeviceId', 'DetectorType', 'Detector', 'Start', 'End', 'Label', 'Confidence'])
    counts = pd.DataFrame([(ts, 'A', detector, 100.0) for start in ('2026-10-08', '2026-10-10')
                           for ts in pd.date_range(start, periods=96, freq='15min') for detector in (5, 6)],
                          columns=['TimeStamp', 'DeviceId', 'Detector', 'Total'])
    if history_days is not None:
        earlier = [d for d in history_days if pd.Timestamp(d) < days[0]]
        kwargs['weekend_history'] = tables(earlier, greens, wait)
    return rank_detectors(findings, DETECTORS, report_day=report_day, usual_counts=usual_detector_counts(counts),
                          **tables(days, greens, wait), **kwargs).iloc[0]


def christmas(ts, phase):
    """Phase 2 has 5 greens a quarter hour on weekdays and 1 on weekend days, and 1 an hour on Christmas Eve and Christmas."""
    if phase == 4:
        return 5
    if ts.month == 12 and ts.day in (24, 25):
        return int(ts.minute == 0)
    return 1 if ts.dayofweek >= 5 else 5


def test_a_holiday_s_few_greens_are_not_served_less():
    fault = [('2026-12-25 06:00', '2026-12-25 18:00')]
    told = judge('2026-12-27', christmas, fault, holidays_as_weekends=False)
    assert told.Tier == SERVICE_LOST and told.ImpactText == 'Ph2 got 12 greens against 240 normal over 12 h'
    assert judge('2026-12-27', christmas, fault).Tier == DATA_ONLY
    # the day before is compared with weekend days: 1 green of 4 is less than usual there too
    eve = [('2026-12-24 06:00', '2026-12-24 18:00')]
    assert judge('2026-12-24', christmas, eve).ImpactText == 'Ph2 got 12 greens against 48 normal over 12 h'
    assert judge('2026-12-24', lambda ts, phase: 2 * christmas(ts, phase) if ts.day == 24 else christmas(ts, phase), eve).Tier == DATA_ONLY


def test_a_phase_with_no_green_at_all_on_a_holiday_is_told():
    fault = [('2026-12-25 06:00', '2026-12-25 18:00')]
    row = judge('2026-12-27', lambda ts, phase: 0 if phase == 2 and ts.day == 25 and ts.month == 12 else christmas(ts, phase), fault)
    assert row.Tier == SERVICE_LOST and row.ImpactText == 'Ph2 got 0 greens against 48 normal over 12 h'


def test_a_holiday_is_no_weekday_s_normal():
    # Of the weekdays before a fault on Tuesday 12/29 only 12/22, 12/28, Christmas Eve and Christmas have data.
    fault = [('2026-12-29 06:00', '2026-12-29 18:00')]
    missing = [f'{d:%Y-%m-%d}' for d in pd.date_range('2026-12-08', '2026-12-23') if d.day != 22]
    greens = lambda ts, phase: 0 if ts.day == 29 and phase == 2 else 5
    assert judge('2026-12-29', greens, fault, missing=missing).ImpactText == 'Not measured: no normal to compare'
    assert judge('2026-12-29', greens, fault, missing=missing, holidays_as_weekends=False).Tier == SERVICE_LOST


def test_hours_are_those_of_the_days_whose_greens_are_counted():
    # Friday has a normal, the weekend has none: 10 greens of Friday are not told over three days.
    missing = [f'{d:%Y-%m-%d}' for d in pd.date_range('2026-10-05', '2026-10-22') if d.dayofweek >= 5]
    periods = [(f'2026-10-{day} 08:00', f'2026-10-{day} 18:00') for day in (23, 24, 25)]
    row = judge('2026-10-25', lambda ts, phase: int(ts.minute == 0) if phase == 2 and ts.month == 10 and ts.day >= 23 else 5, periods, missing=missing)
    assert row.ImpactText == 'Ph2 got 10 greens against 200 normal over 10 h' and row.FaultHours == pytest.approx(10)


def test_a_weekend_fault_is_compared_with_earlier_weekends():
    saturday = [('2026-10-24 08:00', '2026-10-24 18:00')]
    missing = ['2026-10-10', '2026-10-11', '2026-10-17', '2026-10-18']      # an outage took two weekends
    slow = lambda ts, phase: 60.0 if phase == 4 and ts.day == 24 and ts.month == 10 and 8 <= ts.hour < 18 else 20.0
    lost = lambda ts, phase: 5
    row = judge('2026-10-24', lost, saturday, label='stuck on', missing=missing, wait=slow)
    assert row.Tier == NOT_MEASURED and row.ImpactText == 'Not measured: no normal to compare'
    dates = weekend_dates('2026-10-22', '2026-10-25')
    row = judge('2026-10-24', lost, saturday, label='stuck on', missing=missing, wait=slow, history_days=dates)
    assert row.Tier == OTHER_PHASES and row.ImpactText == 'Phase wait on other phases up 40 s on average over 10 h: Ph4 20 to 60 s'
    assert judge('2026-10-24', lost, saturday, label='stuck on', missing=missing, wait=slow, history_days=dates,
                 weekend_history_days=0).Tier == NOT_MEASURED


def test_only_the_last_four_weekend_days_count():
    # From 10/10 on phase 2 gets 5 greens where it had 1 before: the usual is what it is now.
    greens = lambda ts, phase: (0 if ts.day == 24 else 5) if phase == 2 and ts >= pd.Timestamp('2026-10-10') else 5 if phase == 4 else 1
    row = judge('2026-10-24', greens, [('2026-10-24 08:00', '2026-10-24 18:00')], history_days=weekend_dates('2026-10-22', '2026-10-25'))
    assert row.ImpactText == 'Ph2 got 0 greens against 200 normal over 10 h'


def test_weekend_dates_only_for_a_window_with_a_weekend_day_or_holiday():
    assert weekend_dates('2026-10-26', '2026-10-29') == []          # Monday to Wednesday
    found = weekend_dates('2026-12-22', '2026-12-25')               # Thursday is the day before Christmas
    assert found[0] == pd.Timestamp('2026-11-11').date() and pd.Timestamp('2026-11-26').date() in found and len(found) == 15


def test_greens_from_false_calls_are_not_the_usual_ones():
    fault = [('2026-10-28 08:00', '2026-10-28 18:00')]
    noisy = [d for d in pd.date_range('2026-10-08', '2026-10-27') if d.dayofweek < 5 and d.day % 2 == 0]
    greens = lambda ts, phase: 5 if phase == 4 else 1 if ts.normalize() == pd.Timestamp('2026-10-28') else 9 if ts.normalize() in noisy else 1
    minutes = pd.DataFrame({'DeviceId': 'A', 'DetectorType': 'Vehicle', 'Detector': 5, 'Date': noisy, 'FalseCallMinutes': 300.0})
    calls = false_call_days(minutes, DETECTORS)
    assert set(calls['Phase']) == {2} and len(calls) == len(noisy)
    assert judge('2026-10-28', greens, fault, false_calls=calls).Tier == DATA_ONLY
    # Every usual day had them: nothing to compare with, but a phase with no green at all is still told.
    all_days = minutes.iloc[[0]].drop(columns='Date').merge(pd.DataFrame({'Date': pd.date_range('2026-10-08', '2026-10-27')}), how='cross')
    busy = lambda ts, phase: 5 if phase == 4 or ts.normalize() != pd.Timestamp('2026-10-28') else 1
    assert judge('2026-10-28', busy, fault).Tier == SERVICE_LOST
    assert judge('2026-10-28', busy, fault, false_calls=false_call_days(all_days, DETECTORS)).Tier == DATA_ONLY
    gone = lambda ts, phase: 5 if phase == 4 or ts.normalize() != pd.Timestamp('2026-10-28') else 0
    assert judge('2026-10-28', gone, fault, false_calls=false_call_days(all_days, DETECTORS)).Tier == SERVICE_LOST


def test_a_detector_counting_too_high_does_not_take_greens_away():
    fault = [('2026-10-28 08:00', '2026-10-28 18:00')]
    few = lambda ts, phase: 5 if phase == 4 or ts.normalize() != pd.Timestamp('2026-10-28') else int(ts.minute == 0)
    assert judge('2026-10-28', few, fault, label='silent').Tier == SERVICE_LOST
    assert judge('2026-10-28', few, fault, label='counts too high').Tier == DATA_ONLY


def test_minutes_of_false_calls_are_kept_per_day():
    findings = pd.DataFrame({'DeviceId': 'A', 'DetectorType': 'Vehicle', 'Detector': [5, 5, 6], 'Label': ['stuck on', 'busy at night', 'silent'],
                             'Start': pd.to_datetime(['2026-10-26 08:00', '2026-10-27 00:00', '2026-10-26 08:00']),
                             'End': pd.to_datetime(['2026-10-26 10:00', '2026-10-28 00:00', '2026-10-26 10:00']), 'Confidence': 0.9, 'Detail': ''})
    minutes = daily_minutes(findings, ['2026-10-26', '2026-10-27'])
    assert minutes.set_index(['Detector', 'Date'])['FalseCallMinutes'].to_dict() == {
        (5, pd.Timestamp('2026-10-26')): 120.0, (5, pd.Timestamp('2026-10-27')): 1440.0,
        (6, pd.Timestamp('2026-10-26')): 0.0, (6, pd.Timestamp('2026-10-27')): 0.0}
    # Days stored before it was kept have none, and count as days without false calls.
    old = pd.DataFrame({'DeviceId': 'A', 'DetectorType': 'Vehicle', 'Detector': 5, 'Date': [pd.Timestamp('2026-10-20')], 'BadMinutes': 90.0,
                        'SuspectMinutes': 0.0})
    kept = update_minutes_history(old, minutes)
    assert len(false_call_days(kept, DETECTORS)) == 2 and len(false_call_days(old, DETECTORS)) == 0


def test_a_phase_closed_on_a_holiday_is_not_called_served_less():
    def words(day, got):
        hours = pd.date_range(f'{day} 08:00', periods=4, freq='h')
        return _served_words(6, pd.Series([got] * 4, index=hours), pd.DataFrame({'lo': 30.0, 'hi': 40.0}, index=hours))
    assert words('2026-12-22', 2) == 'Phase 6 was served less while closed: 8 greens in those 4 hours, usually 120-160'
    assert words('2026-12-22', 0) == 'Phase 6 stopped being served while closed: 0 greens in those 4 hours, usually 120-160'
    assert words('2026-12-25', 2) == words('2026-12-24', 2) == 'Phase 6 got 8 greens in those 4 hours'
    assert words('2026-12-25', 30) == 'Phase 6 kept being served while closed: 120 greens in those 4 hours, usually 120-160'


def test_walks_stopped_serving_is_said_only_of_no_walk_at_all():
    from atspm_report.detector_triage import impact_label
    row = lambda text: {'Tier': SERVICE_LOST, 'DetectorType': 'Ped', 'ImpactText': text}
    assert 'Walks stopped serving' in impact_label(row('Ph6: 0 walks against 4 normal over 72 h'))
    assert 'Fewer walks served' in impact_label(row('Ph6: 10 walks against 90 normal over 72 h'))
    assert 'Walks stopped serving' in impact_label(row('Ph6: pressed, no walk ever followed'))
