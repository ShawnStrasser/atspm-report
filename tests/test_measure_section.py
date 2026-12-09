"""Performance Measure Changes: every measure check in one section, and in Signal Focus beside a signal's other problems."""

import pandas as pd

from atspm_report import measure_checks as mc, measure_section as ms
from atspm_report.report_generation import _measure_sections
from atspm_report.signal_focus import MEASURES, build_signal_focus, rank_signals
from test_signal_focus import SIGNALS, health, problems_of

DAY = pd.Timestamp('2026-11-18')


def alert(device, phase, value, usual, text='What happened.', date=DAY):
    return {'DeviceId': device, 'Date': date, 'Phase': phase, 'Text': text, 'Hours': [], 'Value': value, 'Usual': usual}


def test_every_check_is_one_section_with_its_measure_and_values():
    alerts = {mc.DELAY_RISE: pd.DataFrame([alert('A', 4, 25.0, 10.0)]),
              mc.SPLIT_FAIL_TREND: pd.DataFrame([alert('B', 2, 0.30, 0.10)]),
              mc.PLATOON_TREND: pd.DataFrame([alert('A', 2, 0.80, 1.10)])}
    sections = _measure_sections(alerts, {}, SIGNALS, 'All Regions', 10, 10)
    assert len(sections) == 1
    title, rows, total, later, total_later = sections[0]
    assert title == 'Performance Measure Changes' and total == 3 and later.empty and total_later == 0
    assert rows[['Signal', 'Phase', 'Measure', 'Before', 'Now']].values.tolist() == [
        ['Alpha', 2, 'Platoon ratio', '1.10', '0.80'], ['Alpha', 4, 'Delay per vehicle', '10 s', '25 s'],
        ['Bravo', 2, 'Split failures', '10 %', '30 %']]
    assert set(rows['Change']) == {'Sudden rise', 'Rising trend', 'Falling trend'}
    # Held-back repeats go to its one Ongoing table, all checks together.
    _, rows, _, later, total_later = _measure_sections({}, alerts, SIGNALS, 'Region 1', 10, 10)[0]
    assert rows.empty and len(later) == 3 and total_later == 3


def test_focus_line_names_the_measure_phase_values_and_day():
    row = pd.Series(alert('A', 4, 25.0, 10.0))
    assert ms.focus_line(mc.DELAY_RISE, row) == 'Delay per vehicle on phase 4 rose from 10 s to 25 s on Wed 11/18'
    assert ms.focus_line(mc.SPLIT_FAIL_CHANGE, pd.Series(alert('A', 2, 0.3, 0.1))) == \
        'Split failures on phase 2 rose from 10 % to 30 % since Mon 11/9'  # the change day: the alert's date less _change_lag_days()


def test_measure_changes_alone_never_bring_a_signal_to_signal_focus():
    problems, _ = problems_of(**{mc.DELAY_RISE: [alert('A', 4, 25.0, 10.0)], mc.SPLIT_FAIL_TREND: [alert('A', 2, 0.3, 0.1)]})
    assert set(problems['Category']) == {MEASURES}
    assert rank_signals(problems, min_score=0.0, related_only=False).empty


def test_measure_changes_count_beside_a_fault_on_the_same_phase():
    # Det 6 is on phase 4 (INFO): a delay rise on phase 4 belongs with its fault, one on phase 8 does not.
    same, _ = problems_of(atspm_detector_health=[health('A', 6)], **{mc.DELAY_RISE: [alert('A', 4, 25.0, 10.0)]})
    other, _ = problems_of(atspm_detector_health=[health('A', 6)], **{mc.DELAY_RISE: [alert('A', 8, 25.0, 10.0)]})
    assert rank_signals(same, min_score=0.0)['DeviceId'].tolist() == ['A']
    assert rank_signals(other, min_score=0.0).empty
    focus = build_signal_focus(same, SIGNALS, min_score=0.0)['All Regions']
    told = {row['type']: [line['text'] for line in row['lines']] for row in focus.iloc[0]['Rows']}
    assert told[MEASURES] == ['Delay per vehicle on phase 4 rose from 10 s to 25 s on Wed 11/18']
