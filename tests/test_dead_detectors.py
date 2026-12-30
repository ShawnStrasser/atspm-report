import json

import pandas as pd

from atspm_report.dead_detectors import carried_dead_detectors, carry_tiers
from atspm_report.detector_triage import DATA_ONLY, OTHER_PHASES, RANK_COLUMNS, SERVICE_LOST

DAY = pd.Timestamp('2026-12-07')          # a Monday
LAST = pd.Timestamp('2026-11-29 02:15')   # the detectors' last count


def _has_data(devices, days):
    return pd.DataFrame([{'TimeStamp': day + pd.Timedelta(minutes=15 * k), 'DeviceId': device, 'Score': 1.0}
                         for device in devices for day in days for k in range(96)])


def _terminations(rows):
    """rows: (device, phase, day, measure, total per hour) -> 24 hourly bins of that day."""
    return pd.DataFrame([{'TimeStamp': day + pd.Timedelta(hours=h), 'DeviceId': device, 'Phase': phase,
                          'PerformanceMeasure': measure, 'Total': total}
                         for device, phase, day, measure, total in rows for h in range(24)])


def _case(phases_today, phases_normal, detectors, past_days_ago=3, judged=(), need_alert=True, daily=100.0):
    days = list(pd.date_range('2026-11-16', '2026-12-07'))
    normal_days = [d for d in days if d < LAST.normalize()]
    rows = [('dev-a', ph, d, m, n) for d in normal_days for ph, m, n in phases_normal]
    rows += [('dev-a', ph, DAY, m, n) for ph, m, n in phases_today]
    info = pd.DataFrame({'DeviceId': 'dev-a', 'Detector': [det for det, _ in detectors],
                         'Phase': [float(ph) for _, ph in detectors], 'Function': 'Presence', 'Lanes': 1.0})
    past = pd.DataFrame({'DeviceId': 'dev-a', 'DetectorType': 'Vehicle', 'Detector': [det for det, _ in detectors],
                         'Issue': 'fault', 'Date': DAY - pd.Timedelta(days=past_days_ago or 0)})
    status = pd.DataFrame({'DeviceId': 'dev-a', 'DetectorType': 'Vehicle', 'Detector': [2, *judged]})
    last = pd.DataFrame({'DeviceId': 'dev-a', 'Detector': [det for det, _ in detectors], 'LastCount': LAST,
                         'DailyCount': daily})
    if past_days_ago is None:
        past = None
    return carried_dead_detectors(past, status, info, _terminations(rows), _has_data(['dev-a'], days), last, DAY,
                                  need_alert=need_alert)


def test_phase_on_max_recall_is_carried_and_one_running_as_usual_is_not():
    # 01081 11/29-12/7: Ph1 (dets 1, 13 dead) maxed out every cycle; Ph6 (det 16 dead) kept gapping out.
    found = _case([(1, 'MaxOut', 70), (6, 'GapOut', 16), (6, 'MaxOut', 2)],
                  [(1, 'GapOut', 2), (6, 'GapOut', 40)], [(1, 1), (13, 1), (16, 6)])
    assert sorted(found['Detector']) == [1, 13]
    detail = found.set_index('Detector').loc[1, 'Detail']
    assert detail == 'no actuations'
    assert found.set_index('Detector').loc[1, 'ImpactText'] == 'Ph1 ran to its max or force off on 1,680 of 1,680 greens Mon 12/7 (usually 0%)'
    assert (found['Label'] == 'silent').all() and (found['Start'] == LAST).all() and (found['Tier'] == OTHER_PHASES).all()
    assert (found['End'] == pd.Timestamp('2026-12-08')).all()


def test_phase_no_longer_served_is_carried():
    found = _case([(4, 'GapOut', 0)], [(4, 'GapOut', 5)], [(9, 4)])
    assert list(found['Detector']) == [9]
    assert found['ImpactText'].iloc[0] == 'Ph4 got 0 greens Mon 12/7 (usually 120)'
    assert found['Tier'].iloc[0] == SERVICE_LOST


def test_carried_tier_replaces_the_triage_one_and_comes_first():
    carried = _case([(4, 'GapOut', 0)], [(4, 'GapOut', 5)], [(9, 4), (10, 4)])
    ranked = pd.DataFrame([{**dict.fromkeys(RANK_COLUMNS), 'DeviceId': 'dev-b', 'DetectorType': 'Vehicle', 'Detector': 1,
                            'Tier': OTHER_PHASES, 'ImpactText': 'x'},
                           {**dict.fromkeys(RANK_COLUMNS), 'DeviceId': 'dev-a', 'DetectorType': 'Vehicle', 'Detector': 9,
                            'Tier': DATA_ONLY, 'ImpactText': 'No effect on other phases over 72 h', 'Group': 1.0}])
    told = carry_tiers(ranked, carried)
    assert list(zip(told['DeviceId'], told['Detector'], told['Tier'])) == [
        ('dev-a', 9, SERVICE_LOST), ('dev-a', 10, SERVICE_LOST), ('dev-b', 1, OTHER_PHASES)]
    assert told.loc[0, 'Group'] == 1.0 and told.loc[0, 'HurtPhases'] == '4'
    assert told.loc[1, 'ImpactText'] == 'Ph4 got 0 greens Mon 12/7 (usually 120)'
    # its greens are charted
    assert json.loads(told.loc[1, 'ImpactLines']) == [{'text': told.loc[1, 'ImpactText'], 'chart': 'green', 'phases': [4]}]


def test_phase_already_on_recall_judged_detector_and_old_alert_are_not_carried():
    assert _case([(1, 'MaxOut', 70)], [(1, 'MaxOut', 70)], [(1, 1)]).empty            # recall before it died too
    assert _case([(1, 'MaxOut', 70)], [(1, 'GapOut', 2)], [(1, 1)], judged=(1,)).empty  # atspm-detector judged it
    assert _case([(1, 'MaxOut', 70)], [(1, 'GapOut', 2)], [(1, 1)], past_days_ago=9).empty  # no alert since its last count
    assert len(_case([(1, 'MaxOut', 70)], [(1, 'GapOut', 2)], [(1, 1)], past_days_ago=8)) == 1  # alerted the day it died


def test_a_detector_that_never_alerted_is_carried_only_without_need_alert():
    # 2B552 11/13: died between two reports' windows, so atspm-detector never judged it.
    case = ([(1, 'MaxOut', 70)], [(1, 'GapOut', 2)], [(1, 1)])
    assert _case(*case, past_days_ago=None).empty
    assert list(_case(*case, past_days_ago=None, need_alert=False)['Detector']) == [1]
    assert list(_case(*case, past_days_ago=9, need_alert=False)['Detector']) == [1]           # an alert of an earlier fault
    assert _case(*case, past_days_ago=None, need_alert=False, daily=19.0).empty               # hardly ever counted
    assert len(_case(*case, past_days_ago=3, need_alert=False, daily=19.0)) == 1              # alerted: as without it
    assert _case(*case, past_days_ago=None, need_alert=False, judged=(1,)).empty              # atspm-detector judged it
    assert _case([(1, 'GapOut', 2)], [(1, 'GapOut', 2)], [(1, 1)], past_days_ago=None, need_alert=False).empty


def test_a_detector_told_as_a_lane_closure_is_not_carried():
    # 01001, 2026-12-22: its lane closed, then each day's report called the quiet detectors dead.
    days = list(pd.date_range('2026-11-16', '2026-12-07'))
    rows = [('dev-a', 1, d, 'GapOut', 5) for d in days if d < LAST.normalize()] + [('dev-a', 1, DAY, 'GapOut', 0)]
    info = pd.DataFrame({'DeviceId': 'dev-a', 'Detector': [1], 'Phase': [1.0], 'Function': 'Presence', 'Lanes': 1.0})
    status = pd.DataFrame({'DeviceId': ['dev-a'], 'DetectorType': 'Vehicle', 'Detector': [2]})
    last = pd.DataFrame({'DeviceId': ['dev-a'], 'Detector': [1], 'LastCount': LAST, 'DailyCount': 100.0})

    def carried(issues, **kwargs):
        past = pd.DataFrame([{'DeviceId': 'dev-a', 'DetectorType': 'Vehicle', 'Detector': 1, 'Issue': issue, 'Date': pd.Timestamp(day)}
                             for issue, day in issues])
        return list(carried_dead_detectors(past, status, info, _terminations(rows), _has_data(['dev-a'], days), last, DAY, **kwargs)['Detector'])

    closed, fault, old = ('lane_closure', '2026-11-29'), ('fault', '2026-12-02'), ('lane_closure', '2026-11-20')
    assert carried([closed]) == carried([closed], need_alert=False) == []
    assert carried([closed, fault]) == []                                   # the fault row is what the closure left behind
    assert carried([closed, fault], skip_lane_closures=False) == [1]
    assert carried([fault]) == [1]                                          # a dead one stays
    assert carried([old, fault]) == [1]                                     # it counted for days after that closure


def test_a_holiday_is_not_compared_with_ordinary_weekdays():
    days = list(pd.date_range('2026-12-01', '2026-12-25'))
    day, died = pd.Timestamp('2026-12-25'), pd.Timestamp('2026-12-21 10:00')
    info = pd.DataFrame({'DeviceId': 'dev-a', 'Detector': [1], 'Phase': [1.0], 'Function': 'Presence', 'Lanes': 1.0})
    status = pd.DataFrame({'DeviceId': ['dev-a'], 'DetectorType': 'Vehicle', 'Detector': [2]})
    past = pd.DataFrame({'DeviceId': ['dev-a'], 'DetectorType': 'Vehicle', 'Detector': 1, 'Issue': 'fault', 'Date': pd.Timestamp('2026-12-22')})
    last = pd.DataFrame({'DeviceId': ['dev-a'], 'Detector': [1], 'LastCount': died, 'DailyCount': 100.0})

    def carried(today, **kwargs):
        rows = [('dev-a', 1, d, 'GapOut', 1 if d.dayofweek >= 5 else 10) for d in days if d < day] + [('dev-a', 1, day, 'GapOut', today)]
        return carried_dead_detectors(past, status, info, _terminations(rows), _has_data(['dev-a'], days), last, day, **kwargs)

    assert carried(1).empty                                                 # 24 greens, as on a weekend day
    assert len(carried(1, holidays_as_weekends=False)) == 1
    assert carried(0)['ImpactText'].iloc[0] == 'Ph1 got 0 greens Fri 12/25 (usually 24)'
