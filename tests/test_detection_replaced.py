"""atspm-detector's note that a signal's detection was replaced: one line, told once, never a fault."""

import pandas as pd
import pytest

from atspm_report import ReportGenerator
from atspm_report.atspm_detector_health import (ALERT_TYPE, DETECTION_REPLACED, build_atspm_detector_health_alerts, findings_frame,
                                                replaced_lines)
from atspm_report.signal_focus import collect_problems

TODAY = pd.Timestamp.today().normalize()
DAY = TODAY - pd.Timedelta(days=1)          # the report day
SIGNALS = pd.DataFrame({'DeviceId': ['dev-a', 'dev-b'], 'Name': ['08001-First & Main', '09001-Second St'], 'Region': ['Region 3', 'Region 4']})
INFO = pd.DataFrame({'DeviceId': 'dev-a', 'Detector': [3], 'phase': [2.0], 'function': ['Presence'], 'lanes': [1.0]})
AT = DAY + pd.Timedelta(hours=9, minutes=34)
LINE = f"08001-First & Main: Detection replaced at about 09:34 on {DAY:%a} {DAY.month}/{DAY.day}."


def note(device='dev-a', at=AT):
    return {'DeviceId': device, 'DetectorType': 'Vehicle', 'Detector': None, 'Start': at, 'End': TODAY, 'Label': 'detection replaced', 'Confidence': None,
            'Detail': f'detection replaced at about {at:%Y-%m-%d %H:%M}: 12 detector numbers not used before started counting that day'}


def silent(device='dev-a', detector=3):
    return {'DeviceId': device, 'DetectorType': 'Vehicle', 'Detector': detector, 'Start': DAY, 'End': TODAY, 'Label': 'silent', 'Confidence': 0.9,
            'Detail': 'no actuations'}


def test_the_note_is_one_alert_of_the_signal_and_no_detector_s_finding():
    findings = pd.DataFrame([note(), silent()])
    assert findings_frame(findings)['Detector'].tolist() == [3]
    alerts, minutes = build_atspm_detector_health_alerts(findings, report_date=DAY, info=INFO)
    assert alerts[['Detector', 'Issue', 'Status']].values.tolist() == [[3, 'fault', 'bad'], [0, DETECTION_REPLACED, DETECTION_REPLACED]]
    assert minutes['Detector'].unique().tolist() == [3]
    assert replaced_lines(alerts, SIGNALS) == replaced_lines(alerts, SIGNALS, 'Region 3') == [LINE]
    assert replaced_lines(alerts, SIGNALS, 'Region 4') == replaced_lines(alerts[:1], SIGNALS) == []


def test_the_note_alone_and_no_findings_at_all():
    alerts, minutes = build_atspm_detector_health_alerts(pd.DataFrame([note()]), report_date=DAY)
    assert alerts['Issue'].tolist() == [DETECTION_REPLACED] and minutes.empty
    alerts, _ = build_atspm_detector_health_alerts(pd.DataFrame([silent()]), report_date=DAY)
    assert alerts['Issue'].tolist() == ['fault']
    assert build_atspm_detector_health_alerts(pd.DataFrame(), report_date=DAY)[0].empty


def test_the_report_tells_it_once(monkeypatch):
    from atspm_report import report_generation
    # isinstance(item, Paragraph) in the report needs the class itself: read the texts at its constructor.
    texts, init = [], report_generation.Paragraph.__init__

    def said(self, text, *args, **kwargs):
        texts.append(str(text))
        init(self, text, *args, **kwargs)
    monkeypatch.setattr(report_generation.Paragraph, '__init__', said)

    def report(findings, past=None):
        texts.clear()
        result = ReportGenerator({'verbosity': 0, 'signal_focus_signals': 0}).generate(
            signals=SIGNALS, atspm_detector_findings=findings, atspm_detector_config=INFO, past_alerts=past or {})
        return result, list(texts)

    first, said_first = report(pd.DataFrame([note()]))
    line = LINE.replace('&', '&amp;')
    assert set(first['reports']) == {'All Regions', 'Region 3'} and said_first.count(line) == 2
    assert not any('Det 0' in text or 'det 0' in text or 'nan' in text for text in said_first)
    history = first['updated_past_alerts'][ALERT_TYPE]
    assert history[['Detector', 'Issue']].values.tolist() == [[0, DETECTION_REPLACED]]

    again, said_again = report(pd.DataFrame([note()]), first['updated_past_alerts'])
    assert line not in said_again and again['alerts'][ALERT_TYPE].empty


def test_signal_focus_lists_it_as_information_only_when_new():
    alerts, _ = build_atspm_detector_health_alerts(pd.DataFrame([note(), silent('dev-b')]), report_date=DAY)
    problems, information = collect_problems({ALERT_TYPE: alerts})
    assert information == {'dev-a': [LINE.split(': ')[1].rstrip('.')]}
    assert problems['DeviceId'].tolist() == ['dev-b']
    assert collect_problems({}, {ALERT_TYPE: alerts})[1] == {}


def test_the_power_bi_issue_names_no_detector():
    issues = pytest.importorskip('odot_power_bi_issues')   # ODOT's own script, not in the package
    alerts, _ = build_atspm_detector_health_alerts(pd.DataFrame([note(), silent()]), report_date=DAY, info=INFO)
    rows = issues.health_rows(alerts, issues.NEW, DAY, INFO).set_index('IssueType')
    row = rows.loc['Detection replaced']
    assert pd.isna(row['Detector']) and pd.isna(row['DetectorKey']) and pd.isna(row['Phase']) and row['Item'] == 'Detection'
    assert row['Details'] == LINE.split(': ')[1] and row['SeverityText'] == 'Detection replaced' and pd.isna(row['Severity'])
    assert rows.loc['Silent', 'Detector'] == 3 and rows.loc['Silent', 'DetectorKey'] > 0


def test_the_issue_export_matches_the_printed_line():
    issues = pytest.importorskip('odot_power_bi_issues')
    generator = ReportGenerator({'verbosity': 0})
    findings, past = pd.DataFrame([note(), silent()]), {}
    for in_email, standing in ((True, 'New'), (False, 'Repeat')):    # the next run holds it back
        result = generator.generate(signals=SIGNALS, atspm_detector_findings=findings, atspm_detector_config=INFO, past_alerts=past)
        past = result['updated_past_alerts']
        rows = issues.build_issue_tables(result, generator, SIGNALS, DAY, True, detector_config=INFO)['issues'].set_index('IssueType')
        assert rows.loc['Detection replaced', ['InEmail', 'Standing', 'Region']].tolist() == [in_email, standing, 'Region 3']
        assert pd.isna(rows.loc['Detection replaced', 'Detector']) and rows.loc['Silent', 'Detector'] == 3
