"""Faults with one cause told once: over an area, a region's advance zones, a whole signal (area_events)."""

import pandas as pd

from atspm_report.area_events import area_event_spans, area_events, area_lines, area_rows, fold_area_events, mark_signal_events
from atspm_report.atspm_detector_health import AREA_EVENT, listed_alerts, signal_wide_rows
from atspm_report.detector_triage import DATA_ONLY, OTHER_PHASES, SERVICE_LOST
from atspm_report.signal_focus import collect_problems
from atspm_report.table_generation import prepare_atspm_detector_health_table
from atspm_report.visualization import create_area_event_plot

DAY = pd.Timestamp('2026-12-27')
# A to C within a few miles of each other, D 60 miles off.
SIGNALS = pd.DataFrame({'DeviceId': list('ABCD'), 'Name': ['08001-First St', '08002-Second St', '08003-Third St', '06001-Far St'],
                        'Region': ['Region 3', 'Region 3', 'Region 4', 'Region 3'], 'Latitude': [42.30, 42.32, 42.35, 43.20], 'Longitude': -122.85})


def finding(device, detector, start, end, label='stuck on', confidence=0.9):
    return {'DeviceId': device, 'DetectorType': 'Vehicle', 'Detector': detector, 'Start': pd.Timestamp(f'2026-12-{start}'),
            'End': pd.Timestamp(f'2026-12-{end}'), 'Label': label, 'Confidence': confidence, 'Detail': 'x'}


def alerts_of(findings, tiers=None):
    """A fault alert per detector of the findings, as the health check and the triage give them."""
    rows = []
    for (device, detector), group in findings.groupby(['DeviceId', 'Detector']):
        tier = (tiers or {}).get((device, detector), DATA_ONLY)
        rows.append({'DeviceId': device, 'DetectorType': 'Vehicle', 'Detector': detector, 'Date': DAY, 'Issue': 'fault', 'Status': 'bad',
                     'Score': 0.1, 'Label': group['Label'].iloc[0], 'Reason': f'det {detector}: stuck on', 'Evidence': None,
                     'Periods': [{'start': str(a), 'end': str(b), 'what': what} for a, b, what in zip(group['Start'], group['End'], group['Label'])],
                     'Tier': tier, 'TriageRank': 0.0, 'TriagePhase': 2.0, 'ImpactText': f'{tier} {device}{detector}',
                     'ImpactLabel': f'{tier} {device}{detector}', 'Group': float('nan'), 'SignalWide': False, 'HurtPhases': '', 'ImpactLines': None,
                     'Kind': 'Stuck on'})
    alerts = pd.DataFrame(rows)
    # The triage ranks the faults that harm operations first.
    order = alerts['Tier'].map({SERVICE_LOST: 0, OTHER_PHASES: 1, DATA_ONLY: 2}).sort_values(kind='stable').index
    alerts.loc[order, 'TriageRank'] = [float(rank) for rank in range(len(alerts))]
    return alerts


def fog(devices='ABC', zones=(1, 2, 3)):
    return [finding(device, zone, '27 07:10', '27 09:40') for device in devices for zone in zones]


def test_fog_over_three_signals_is_one_line_and_other_faults_keep_their_row():
    findings = pd.DataFrame(fog() + fog('D') + [
        finding('A', 9, '27 07:10', '27 16:00'),                                        # went on for hours after
        finding('B', 9, '26 20:00', '27 09:30'),                                        # began the evening before
        finding('C', 9, '27 07:10', '27 09:30'), finding('C', 9, '27 10:00', '27 14:00', 'silent')])
    folded = fold_area_events(alerts_of(findings, {('B', 2): OTHER_PHASES}), findings, SIGNALS)
    area = folded[folded['Status'] == AREA_EVENT]
    assert sorted(area['DeviceId'] + area['Detector'].astype(str)) == ['A1', 'A2', 'A3', 'B1', 'B2', 'B3', 'C1', 'C2', 'C3']
    assert set(area['Issue']) == {AREA_EVENT}
    line = ('Sun 12/27 07:00 to 10:00: 12 detectors stuck on together at 3 signals in one area: 08001 (4), 08002 (4), 08003 (4). '
            'Harm to other phases at 08002.')
    assert area_lines(folded, SIGNALS) == area_lines(folded, SIGNALS, 'Region 4') == [line]
    assert area_lines(folded[folded['DeviceId'] != 'C'], SIGNALS, 'Region 4') == []
    rows, total = prepare_atspm_detector_health_table(folded, SIGNALS, ('bad', 'suspect'), 'All Regions', 0, 'What Is Wrong')
    assert total == 6 and set(rows['Signal']) == set(SIGNALS['Name'])                   # D's three, and the 9 of A, B and C


def test_a_detector_stuck_for_days_makes_no_area_event():
    old = [finding(device, zone, '25 00:00', '28 00:00') for device in 'AB' for zone in (1, 2, 3)]
    assert area_events(pd.DataFrame(old + fog('C')), SIGNALS) == []
    assert len(area_events(pd.DataFrame(fog()), SIGNALS)) == 1


def test_two_signals_two_zones_or_no_coordinates_are_no_area_event():
    assert area_events(pd.DataFrame(fog('AB') + fog('D')), SIGNALS) == []
    assert area_events(pd.DataFrame(fog(zones=(1, 2))), SIGNALS) == []
    findings = pd.DataFrame(fog())
    assert (fold_area_events(alerts_of(findings), findings, SIGNALS.drop(columns=['Latitude', 'Longitude']))['Issue'] == 'fault').all()


def test_a_phase_that_lost_its_service_keeps_its_row_in_an_area_event():
    findings = pd.DataFrame(fog())
    folded = fold_area_events(alerts_of(findings, {('A', 1): SERVICE_LOST}), findings, SIGNALS).set_index(['DeviceId', 'Detector'])
    assert folded.loc[('A', 1), 'Issue'] == 'fault' and folded.loc[('A', 2), 'Issue'] == AREA_EVENT


def test_an_area_event_is_information_in_signal_focus_and_always_filed():
    findings = pd.DataFrame(fog())
    folded = fold_area_events(alerts_of(findings), findings, SIGNALS)
    problems, information = collect_problems({'atspm_detector_health': folded}, {}, None, None)
    assert problems.empty and information['A'] == ['Det 1, 2, 3 at fault in the same hours as other signals in the area']
    assert len(listed_alerts(folded, SIGNALS, 1)) == 9


INFO = pd.DataFrame({'DeviceId': 'D', 'Detector': range(1, 9), 'Phase': [1.0, 1.0, 2.0, 2.0, 3.0, 3.0, 4.0, 4.0], 'Function': 'Presence'})


def test_five_detectors_on_three_phases_stuck_together_are_one_row():
    findings = pd.DataFrame(fog('D', (1, 2, 3, 4, 5)) + [finding('D', 6, '25 00:00', '28 00:00'), finding('D', 7, '27 15:00', '27 20:00', 'silent')])
    marked = mark_signal_events(alerts_of(findings, {('D', 4): OTHER_PHASES, ('D', 6): OTHER_PHASES}), findings, INFO)
    assert marked.loc[marked['SignalEvent'].notna(), 'Detector'].tolist() == [1, 2, 3, 4, 5]
    harm, total = prepare_atspm_detector_health_table(marked, SIGNALS, ('bad', 'suspect'), 'All Regions', 0, 'What Is Wrong', impact=True)
    assert total == 2 and sorted(harm['Det']) == ['Det 1, 2, 3, 4, 5', 'Det 6']
    assert harm.set_index('Det').loc['Det 1, 2, 3, 4, 5', 'Impact'] == 'Harm to other phases D4'
    data, total = prepare_atspm_detector_health_table(marked, SIGNALS, ('bad', 'suspect'), 'All Regions', 0, 'What Is Wrong', impact=False)
    assert total == 1 and data['Det'].tolist() == ['Det 7']


def test_five_detectors_on_two_phases_or_four_keep_their_rows():
    for info, zones in ((INFO.assign(Phase=[1.0, 1.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0]), (1, 2, 3, 4, 5)), (INFO, (1, 3, 5, 7))):
        findings = pd.DataFrame(fog('D', zones))
        marked = mark_signal_events(alerts_of(findings), findings, info)
        assert 'SignalEvent' not in marked or marked['SignalEvent'].isna().all()
        assert len(signal_wide_rows(marked)) == len(zones)


def test_each_area_event_line_has_a_chart_with_a_row_per_detector():
    findings = pd.DataFrame(fog() + [finding('A', 1, '27 09:50', '27 20:00'), finding('A', 9, '27 07:10', '27 09:40', 'silent')])
    charts = area_event_spans(findings, SIGNALS)
    assert [event for event, _ in area_rows(fold_area_events(alerts_of(pd.DataFrame(fog())), pd.DataFrame(fog()), SIGNALS), SIGNALS)] == list(charts)
    (event, spans), = charts.values()
    assert len(spans) == 10 and set(spans['Signal']) == {'08001', '08002', '08003'}
    assert spans['End'].max() == event['end'] + pd.Timedelta(hours=2)                    # cut at the chart's edge
    axes = create_area_event_plot(event, spans).axes[0]
    assert [label.get_text() for label in axes.get_yticklabels()] == ['Det 1', 'Det 2', 'Det 3'] * 3
    # Many detectors: thin rows, named by signal.
    many = fog(zones=range(1, 21))
    axes = create_area_event_plot(*next(iter(area_event_spans(pd.DataFrame(many), SIGNALS).values()))).axes[0]
    assert [label.get_text() for label in axes.get_yticklabels()] == ['08001', '08002', '08003'] and len(axes.patches) == 60
    assert area_event_spans(pd.DataFrame(fog('AB')), SIGNALS) == {}
