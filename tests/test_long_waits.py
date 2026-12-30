"""Long waits (measure_checks.long_wait_alerts): 3 or more at a signal in a day, all phases together."""
import duckdb
import pandas as pd

from atspm_report import measure_section
from atspm_report.measure_checks import LONG_WAIT, MEASURE_ALERT_TYPES, long_wait_alerts

DAY = pd.Timestamp('2026-12-17')


def waits(rows):
    """rows: (device, phase, 'HH:MM' on DAY or a Timestamp, long waits in the bin)."""
    return pd.DataFrame([{'TimeStamp': at if isinstance(at, pd.Timestamp) else pd.Timestamp(f"2026-12-17 {at}"),
                          'DeviceId': device, 'Phase': phase, 'AvgPhaseWait': 30.0, 'MaxPhaseWait': 250.0,
                          'TotalSkips': 0, 'TotalLongWaits': n} for device, phase, at, n in rows])


def test_three_long_waits_at_a_signal_in_a_day_alert_on_each_phase_that_had_one():
    alerts = long_wait_alerts(waits([(1, 5, '15:15', 2), (1, 1, '06:00', 1), (2, 4, '08:00', 2), (2, 4, '09:00', 0)]), DAY)
    assert alerts[['DeviceId', 'Phase', 'Value']].values.tolist() == [['1', 1, 1.0], ['1', 5, 2.0]]
    assert alerts.iloc[1]['Text'] == 'Phase 5 waited over 1.5 times the cycle length 2 times (3 at the signal that day).'


def test_fewer_than_three_in_a_day_or_on_days_not_judged_do_not_alert():
    earlier = pd.Timestamp('2026-12-15 10:00')
    assert long_wait_alerts(waits([(1, 5, '15:15', 2), (1, 5, earlier, 5)]), DAY).empty
    # a Monday run judges the days the last report did not cover
    assert long_wait_alerts(waits([(1, 5, earlier, 5)]), DAY, check_days=3)['Phase'].tolist() == [5]


def test_stored_rows_from_before_long_waits_and_atspm_without_them_are_quiet():
    assert long_wait_alerts(waits([(1, 5, '15:15', None)] * 4), DAY).empty
    assert long_wait_alerts(waits([(1, 5, '15:15', 4)]).drop(columns='TotalLongWaits'), DAY).empty


def test_a_long_wait_alert_reads_as_a_line_and_a_table_row():
    assert LONG_WAIT in MEASURE_ALERT_TYPES
    row = long_wait_alerts(waits([(1, 5, '15:15', 3)]), DAY).iloc[0]
    assert measure_section.focus_line(LONG_WAIT, row) == 'Phase 5 waited over 1.5 times the cycle length 3 times on Thu 12/17'
    table = measure_section.combined({LONG_WAIT: long_wait_alerts(waits([(1, 5, '15:15', 3)]), DAY)})
    assert table[['Measure', 'Change', 'Before', 'Now']].values.tolist() == [['Phase wait', 'Long waits', '', '3 over 2 cycles']]


def test_connection_mode_reads_long_waits_and_none_from_a_table_made_before_them():
    from atspm_report import connection
    signals = pd.DataFrame({'DeviceId': ['1'], 'Name': ['A'], 'Region': ['R']})
    for frame, expected in ((waits([(1, 5, '15:15', 3)]), [3]), (waits([(1, 5, '15:15', 3)]).drop(columns='TotalLongWaits'), [None])):
        con = duckdb.connect()
        con.execute('CREATE TABLE phase_wait AS SELECT * FROM frame')
        read = connection.load_inputs(con, DAY.date(), signals=signals)['phase_wait']
        assert [None if pd.isna(v) else int(v) for v in read['TotalLongWaits']] == expected


def test_a_report_with_the_check_on_tells_long_waits_with_the_performance_measures():
    from pathlib import Path
    from atspm_report import ReportGenerator
    from atspm_report.signal_focus import MEASURES
    data = Path(__file__).parent / 'data'
    signals = pd.read_parquet(data / 'signals.parquet')
    has_data = pd.read_parquet(data / 'has_data.parquet')
    device = str(signals['DeviceId'].iloc[0])
    day = pd.to_datetime(has_data['TimeStamp']).max().normalize()
    long_waits = waits([(device, 5, day + pd.Timedelta(hours=15), 2), (device, 1, day + pd.Timedelta(hours=6), 1)])
    inputs = {'signals': signals, 'terminations': pd.read_parquet(data / 'terminations.parquet'), 'has_data': has_data,
              'phase_wait': long_waits, 'report_date': day.date()}
    config = {'figures_per_device': 1, 'verbosity': 0}
    assert ReportGenerator(config).generate(**inputs)['alerts'][LONG_WAIT].empty
    result = ReportGenerator({**config, 'long_wait_check_enabled': True}).generate(**inputs)
    assert result['alerts'][LONG_WAIT]['Phase'].tolist() == [1, 5]
    problems = result['signal_problems']
    lines = [line for row in problems[problems['Category'] == MEASURES].itertuples() for line in row.Lines]
    assert any('Phase 5 waited over 1.5 times the cycle length 2 times' in str(line) for line in lines)
