"""Connection mode: inputs read from atspm's tables on a DuckDB connection, the state and the problems kept in the
report's own tables, and an analytics run that leaves the state alone."""
import os
import sys
from pathlib import Path

import duckdb
import matplotlib
import pandas as pd

matplotlib.use('Agg')
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))

from atspm_report import ReportGenerator, connection  # noqa: E402
from atspm_report.phase_skip_processing import process_phase_wait_data  # noqa: E402

DATA = Path(__file__).parent / 'data'
CONFIG = {'historical_window_days': 21, 'alert_flagging_days': 7, 'figures_per_device': 1, 'verbosity': 0}


def _database():
    con = duckdb.connect()
    frames = {
        'terminations': pd.read_parquet(DATA / 'terminations.parquet'),
        'has_data': pd.read_parquet(DATA / 'has_data.parquet'),
        'actuations': pd.read_parquet(DATA / 'detector_counts.parquet'),
        'ped': pd.read_parquet(DATA / 'full_ped.parquet'),
    }
    for name, frame in frames.items():
        con.register('f', frame)
        con.execute(f'CREATE TABLE "{name}" AS SELECT * FROM f')
        con.unregister('f')
    signals = pd.read_parquet(DATA / 'signals.parquet')
    latest = pd.to_datetime(frames['has_data']['TimeStamp']).max().normalize()
    return con, signals, latest, frames


def test_the_inputs_are_read_from_atspms_tables():
    con, signals, latest, frames = _database()
    report_day = latest - pd.Timedelta(days=1)
    inputs = connection.load_inputs(con, report_day, signals=signals, config=CONFIG)
    assert set(inputs) >= {'signals', 'terminations', 'has_data', 'pedestrian', 'expected_data_end'}
    assert pd.to_datetime(inputs['has_data']['TimeStamp']).max() < latest       # cut at the report day's end
    # missing tables (no phase_wait, no timeline, ...) are left out, not errors
    assert 'phase_wait' not in inputs and 'timeline' not in inputs
    # with as_of, today's rows come too (only for the Today column)
    with_today = connection.load_inputs(con, report_day, signals=signals, config=CONFIG, as_of=latest + pd.Timedelta(hours=6))
    assert pd.to_datetime(with_today['has_data']['TimeStamp']).max() >= latest


def test_phase_skip_cycles_without_measured_timing_columns():
    with duckdb.connect() as con:
        con.execute("""CREATE TABLE coordination_agg AS
                       SELECT TIMESTAMP '2026-12-01 08:00' AS TimeStamp,
                              'A' AS DeviceId, 1 AS Pattern, 90 AS CycleLength""")
        signals = pd.DataFrame({'DeviceId': ['A'], 'Name': ['A'], 'Region': ['test']})
        inputs = connection.load_inputs(con, pd.Timestamp('2026-12-01'), signals=signals, config=CONFIG)
        assert inputs['coordination_agg']['ActualCycleLength'].tolist() == [90]


def test_phase_skip_cycles_prefer_measured_then_programmed_and_leave_free_bins_blank():
    stamps = pd.date_range('2026-12-01 08:00', periods=4, freq='15min')
    waits = pd.DataFrame({'TimeStamp': stamps, 'DeviceId': 'A', 'Phase': 2, 'AvgPhaseWait': 10.0,
                          'MaxPhaseWait': 60.0, 'TotalSkips': 1})
    programmed = pd.DataFrame({'TimeStamp': stamps, 'DeviceId': 'A', 'CycleLength': [90, 95, 100, 0]})
    _, _, cycles = process_phase_wait_data(waits, programmed)
    assert cycles['CycleLength'].iloc[:3].tolist() == [90, 95, 100]
    assert pd.isna(cycles['CycleLength'].iloc[3])

    measured = programmed.assign(ActualCycleLength=[88, 0, None, 88])
    _, _, cycles = process_phase_wait_data(waits, duckdb.from_df(measured))
    assert cycles['CycleLength'].iloc[:3].tolist() == [88, 95, 100]
    assert pd.isna(cycles['CycleLength'].iloc[3])
    assert cycles['IsAssumed'].tolist() == [False, True, True, True]


def test_a_report_run_saves_its_state_and_an_analytics_run_does_not():
    con, signals, latest, frames = _database()
    report_day = (latest - pd.Timedelta(days=1)).date()
    analytics = connection.run(con, report_day, signals=signals, config=CONFIG, as_of=latest + pd.Timedelta(hours=6),
                               analytics_only=True)
    assert analytics['reports'] == {}
    assert not con.execute("SELECT count(*) FROM duckdb_tables() WHERE schema_name = 'atspm_report' "
                           "AND table_name LIKE 'past_alerts_%'").fetchone()[0]
    problems = con.execute("SELECT Mode, ReportDate, Today FROM atspm_report.signal_problems").df()
    assert set(problems['Mode']) <= {'analytics'}

    report = connection.run(con, report_day, signals=signals, config=CONFIG)
    saved = con.execute("SELECT table_name FROM duckdb_tables() WHERE schema_name = 'atspm_report'").df()['table_name']
    filed = {t for t in saved if t.startswith('past_alerts_')}
    assert filed == {f"past_alerts_{a}" for a, frame in report['updated_past_alerts'].items() if not frame.empty}
    assert set(con.execute("SELECT Mode FROM atspm_report.signal_problems").df()['Mode']) <= {'report'}
    # the same as generate() on the same frames
    direct = ReportGenerator(CONFIG).generate(**connection.load_inputs(con, report_day, signals=signals, config=CONFIG),
                                              report_date=report_day)
    for alert_type, frame in direct['alerts'].items():
        assert len(report['alerts'][alert_type]) == len(frame), alert_type

    # an analytics run after it changes none of the saved state
    before = {t: con.execute(f'SELECT * FROM atspm_report."{t}"').df() for t in filed}
    connection.run(con, report_day, signals=signals, config=CONFIG, as_of=latest + pd.Timedelta(hours=6), analytics_only=True)
    for table, frame in before.items():
        pd.testing.assert_frame_equal(con.execute(f'SELECT * FROM atspm_report."{table}"').df(), frame)
    # state round trip: the next report reads what the last one saved
    state = connection.load_state(con)
    assert {k for k, v in state['past_alerts'].items() if not v.empty} == {t[len('past_alerts_'):] for t in filed}


def test_split_failures_are_read_with_their_green_time():
    # Timing Insights needs Green_Time: without it a report with timing_insights_enabled failed whole (2026-12-09)
    con, signals, latest, frames = _database()
    report_day = latest - pd.Timedelta(days=1)
    con.execute("""CREATE TABLE split_failures AS SELECT ?::TIMESTAMP AS TimeStamp, 1 AS DeviceId, 2 AS Phase,
                   1 AS Split_Failure, 10 AS Cycles, 32.5 AS Green_Time, 0.9 AS Green_Occupancy, 0.8 AS Red_Occupancy""",
                [report_day + pd.Timedelta(hours=8)])
    inputs = connection.load_inputs(con, report_day, signals=signals, config=CONFIG)
    rows = inputs['split_failures'].df()
    assert 'Green_Time' in rows.columns and rows['Green_Time'].tolist() == [32.5]


def _dead_detector_database():
    """Signal 7, 11/1-12/7: detector 5 (phase 2) counts until 12/1 02:15 and then nothing; from then phase 2 runs to its
    max every cycle (it gapped out before). Detector 6 (phase 4) counts throughout. atspm-detector's whole-day checks at
    12/3 (detector 5 silent since 12/1: a finding) and at 12/8 (detector 5 not judged: no events in its window)."""
    con = duckdb.connect()
    last = pd.Timestamp('2026-12-01 02:15')
    bins = pd.date_range('2026-11-01', '2026-12-08', freq='15min', inclusive='left')
    has_data = pd.DataFrame({'TimeStamp': bins, 'DeviceId': 7})
    dead = bins >= last
    terminations = pd.concat([
        pd.DataFrame({'TimeStamp': bins, 'DeviceId': 7, 'Phase': 2, 'PerformanceMeasure': 'GapOut', 'Total': (~dead) * 3}),
        pd.DataFrame({'TimeStamp': bins, 'DeviceId': 7, 'Phase': 2, 'PerformanceMeasure': 'MaxOut', 'Total': dead * 3}),
        pd.DataFrame({'TimeStamp': bins, 'DeviceId': 7, 'Phase': 4, 'PerformanceMeasure': 'GapOut', 'Total': 3})])
    actuations = pd.concat([pd.DataFrame({'TimeStamp': bins[~dead], 'DeviceId': 7, 'Detector': 5, 'Total': 10}),
                            pd.DataFrame({'TimeStamp': bins, 'DeviceId': 7, 'Detector': 6, 'Total': 10})])
    findings = pd.DataFrame([
        {'TimeStamp': pd.Timestamp('2026-12-03'), 'DeviceId': 7, 'DetectorType': 'Vehicle', 'Detector': 5, 'Start': last,
         'End': pd.Timestamp('2026-12-03'), 'Label': 'silent', 'Confidence': 1.0, 'Detail': 'no actuations'},
        {'TimeStamp': pd.Timestamp('2026-12-08'), 'DeviceId': 7, 'DetectorType': 'Vehicle', 'Detector': None, 'Start': None,
         'End': None, 'Label': None, 'Confidence': None, 'Detail': None}])
    findings['Detector'] = findings['Detector'].astype('Int64')
    for name, frame in {'has_data': has_data, 'terminations': terminations, 'actuations': actuations,
                        'detector_health_findings': findings}.items():
        con.register('f', frame)
        con.execute(f'CREATE TABLE "{name}" AS SELECT * FROM f')
        con.unregister('f')
    signals = pd.DataFrame({'DeviceId': [7], 'Name': ['Main & 1st'], 'Region': ['North']})
    detectors = pd.DataFrame({'DeviceId': [7, 7], 'Detector': [5, 6], 'phase': [2, 4], 'function': ['Presence', 'Presence'],
                              'lanes': [1, 1]})
    return con, signals, detectors


def test_a_dead_detector_whose_phase_runs_to_its_max_keeps_alerting():
    # user, 2026-12-10: a detector that died stays a fault while its phase is on max recall, also after atspm-detector
    # stops judging it (no events in its 3-day window)
    con, signals, detectors = _dead_detector_database()
    config = {**CONFIG, 'carry_dead_detectors': True, 'hide_resolved_faults': True}
    first = connection.run(con, pd.Timestamp('2026-12-02').date(), signals=signals, config=config, detector_config=detectors)
    alerted = first['alerts']['atspm_detector_health']
    assert list(alerted.loc[alerted['Issue'] == 'fault', 'Detector']) == [5]

    inputs = connection.load_inputs(con, pd.Timestamp('2026-12-07').date(), signals=signals, config=config,
                                    detector_config=detectors)
    judged = inputs['atspm_detector_status']
    assert list(zip(judged['DetectorType'], judged['Detector'])) == [('Vehicle', 6)]      # detector 5 had no events
    dead = inputs['dead_detector_inputs']
    assert list(dead['last_counts']['Detector']) == [5]
    assert dead['last_counts']['LastCount'].iloc[0] == pd.Timestamp('2026-12-01 02:15')
    assert pd.to_datetime(dead['terminations']['TimeStamp']).min() <= pd.Timestamp('2026-11-17')   # 14 days before it died
    assert set(dead['terminations']['Phase']) == {2}                                           # only its phase

    def detector_lines(run_config):
        connection.run(con, pd.Timestamp('2026-12-07').date(), signals=signals, config=run_config, detector_config=detectors,
                       save=False)
        rows = con.execute("SELECT Lines FROM atspm_report.signal_problems WHERE ReportDate = '2026-12-07' "
                           "AND Category = 'Detectors'").df()
        return ' '.join(rows['Lines'])

    # filed on 12/2, so told as ongoing: its silence runs from its last count to the end of the data
    assert 'Ongoing since 12/2: Det 5 silent (166 h, Tue 12/1 02:15 to Tue 12/8 00:00)' in detector_lines(config)
    # without the switch it is not carried (and the inputs for it are not read)
    plain = {**config, 'carry_dead_detectors': False}
    assert 'dead_detector_inputs' not in connection.load_inputs(con, pd.Timestamp('2026-12-07').date(), signals=signals,
                                                                config=plain, detector_config=detectors)
    assert 'Det 5' not in detector_lines(plain)


def test_measure_tables_read_the_columns_they_have():
    """A measure table without an optional column (approach_delay without the queue model's Queue_Delay_Seconds) is still
    read; a missing table is left out."""
    con, signals, latest, frames = _database()
    con.execute('CREATE TABLE approach_delay (TimeStamp TIMESTAMP, DeviceId VARCHAR, Phase INTEGER, Delay_Seconds DOUBLE, '
                'Queued_Delay_Seconds DOUBLE)')
    inputs = connection.load_inputs(con, latest - pd.Timedelta(days=1), signals=signals, config=CONFIG)
    assert inputs['approach_delay'].columns == ['TimeStamp', 'DeviceId', 'Phase', 'Delay_Seconds', 'Queued_Delay_Seconds']
    assert 'split_failures' not in inputs


def test_a_dead_detector_that_never_alerted_is_carried_with_carry_unalerted_dead_detectors():
    # 2B552, 11/13: died between two reports' windows, so atspm-detector never judged it and it never alerted
    con, signals, detectors = _dead_detector_database()
    con.execute("DELETE FROM detector_health_findings WHERE TimeStamp < '2026-12-08'")

    def detector_lines(run_config):
        connection.run(con, pd.Timestamp('2026-12-07').date(), signals=signals, config=run_config, detector_config=detectors,
                       save=False)
        rows = con.execute("SELECT Lines FROM atspm_report.signal_problems WHERE ReportDate = '2026-12-07' "
                           "AND Category = 'Detectors'").df()
        return ' '.join(rows['Lines'])

    config = {**CONFIG, 'carry_dead_detectors': True, 'hide_resolved_faults': True}
    assert 'Det 5' not in detector_lines({**config, 'carry_unalerted_dead_detectors': False})
    assert 'Det 5 silent' in detector_lines({**config, 'carry_unalerted_dead_detectors': True})


def test_a_replaced_detection_is_read_without_a_detector():
    con, signals, detectors = _dead_detector_database()
    con.execute("""UPDATE detector_health_findings SET DetectorType = 'Vehicle', "Start" = '2026-12-07 09:34', "End" = '2026-12-08',
                   Label = 'detection replaced', Detail = 'detection replaced at about 2026-12-07 09:34' WHERE TimeStamp = '2026-12-08'""")
    result = connection.run(con, pd.Timestamp('2026-12-07').date(), signals=signals, config=CONFIG, detector_config=detectors)
    alerts = result['alerts']['atspm_detector_health']
    assert alerts['Issue'].tolist() == ['detection_replaced']
    assert alerts['Reason'].tolist() == ['Detection replaced at about 09:34 on Mon 12/7']
