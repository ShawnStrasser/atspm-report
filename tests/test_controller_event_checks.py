"""Checks on controller events (controller_event_checks): manual control, interval advance, stop time, power failures,
preempt max presence and TSP, from synthetic raw events."""
import json
import os
import sys

import duckdb
import matplotlib
import pandas as pd

matplotlib.use('Agg')
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))

from atspm_report import ReportGenerator, connection  # noqa: E402
from atspm_report import controller_event_checks as checks  # noqa: E402

DAY = pd.Timestamp('2026-11-23')
ALL_ON = {switch: True for switch in checks.CHECKS}


def _at(hours, minutes=0, seconds=0.0):
    return hours * 3600 + minutes * 60 + seconds


def _events(device, rows):
    rows = sorted(rows)
    return pd.DataFrame({'DeviceId': device, 'TimeStamp': DAY + pd.to_timedelta([r[0] for r in rows], unit='s'),
                         'EventId': [r[1] for r in rows], 'Parameter': [r[2] for r in rows]})


def _scenario():
    frames = [
        # manual control 07:00-07:25 with 3 advances; 2 advances at 14:00 with it off; a midnight re-log of off
        _events('m', [(0.3, 178, 0), (_at(7), 178, 1), (_at(7, 1), 179, 1), (_at(7, 1, 1), 179, 0), (_at(7, 2), 179, 1),
                      (_at(7, 3), 179, 1), (_at(7, 25), 178, 0), (_at(14), 179, 1), (_at(14, 5), 179, 1)]),
        # a lone off (a status re-log, or the end of a period the day before told) is not taken as on
        _events('m2', [(0.3, 178, 0), (0.3, 180, 0)]),
        # stop time 10:00-10:03 with nothing to explain it
        _events('s1', [(_at(10), 180, 1), (_at(10, 3), 180, 0)]),
        # stop time during a preempt, and during an MMU flash: expected
        _events('s2', [(_at(9, 59, 50), 102, 1), (_at(10), 180, 1), (_at(10, 1), 104, 1), (_at(10, 2), 180, 0),
                       (_at(11, 59, 59), 173, 6), (_at(12), 180, 1), (_at(12, 5), 180, 0), (_at(12, 6), 173, 2)]),
        # stop time on since the evening before (read as the lead-in) and still on at the end of the data
        _events('s3', [(-_at(1), 180, 1), (_at(0, 0, 0.5), 180, 1)]),
        # two power failures, 5 s and 12 min; one 5 s failure at p1 is the restart the startup flash alarm tells
        _events('p', [(_at(2), 182, 0), (_at(2, 0, 5), 184, 0), (_at(3), 182, 0), (_at(3, 12), 184, 0)]),
        _events('p1', [(_at(2), 182, 0), (_at(2, 0, 5), 184, 0)]),
        # one failure with nothing logged after it
        _events('p2', [(_at(23), 182, 0)]),
        # preempt 2 held 14 minutes, timed out at max presence after 2
        _events('x', [(_at(8), 102, 2), (_at(8, 2), 110, 2), (_at(8, 14), 104, 2), (_at(9), 102, 1), (_at(9, 1), 104, 1)]),
    ]
    # TSP: at t, number 1 checks in 12 times and never gets priority while number 2 does; t0 has number 1 only
    t, t0 = [], []
    for k in range(12):
        s = _at(6 + k)
        t += [(s, 112, 1), (s + 60, 115, 1), (s + 600, 112, 2), (s + 610, 114, 2), (s + 660, 115, 2)]
        t0 += [(s, 112, 1), (s + 60, 115, 1)]
    frames += [_events('t', t), _events('t0', t0)]
    # o: 6 of 10 check-ins with no check-out; o0 never checks out on any number
    o = [(_at(6 + k), 112, 1) for k in range(10)] + [(_at(6 + k, 1), 115, 1) for k in range(4)]
    frames += [_events('o', o), _events('o0', [(_at(6 + k), 112, 1) for k in range(10)])]
    return pd.concat(frames, ignore_index=True)


def test_every_check_is_off_by_default():
    config = ReportGenerator({}).config
    assert all(config[switch] is False for switch in checks.CHECKS)
    assert checks.event_ids(config) == ()


def test_each_check_tells_what_happened_when_and_how_long():
    found = checks.event_findings(_scenario(), DAY, ALL_ON)
    text = {(row.DeviceId, row.Check): row.Text for row in found.itertuples()}
    assert text == {
        ('m', checks.MANUAL_CONTROL): 'Manual control on at 11/23 07:00 for 25 minutes, interval advance 3 times.',
        ('m', checks.INTERVAL_ADVANCE): 'Interval advance twice from 11/23 14:00 to 11/23 14:05 with manual control off.',
        ('s1', checks.STOP_TIME): 'Stop time on at 11/23 10:00 for 3 minutes, not during a preempt or flash.',
        ('s3', checks.STOP_TIME): 'Stop time on at 11/22 23:00 for 25.0 hours, still on at the end of the data, not during a preempt or flash.',
        ('p', checks.POWER_FAILURE): 'Power failed twice from 11/23 02:00, longest 12 minutes.',
        ('p2', checks.POWER_FAILURE): 'Power failed at 11/23 23:00; no power restored logged after it.',
        ('x', checks.PREEMPT_MAX_PRESENCE): 'Preempt 2 call timed out at its max presence time at 11/23 08:02 (longest call 14 minutes).',
        ('t', checks.TSP_NOT_GRANTED): 'TSP 1: none of 12 check-ins got priority from 11/23 06:00 to 11/23 17:00, while other TSP numbers here did.',
        ('o', checks.TSP_NO_CHECK_OUT): 'TSP 1: 6 of 10 check-ins had no check-out within 10 minutes, first at 11/23 10:00.',
    }
    assert set(found['Grade']) == {'review'}


def test_a_check_reads_only_its_own_events_and_never_detector_faults():
    assert checks.event_ids({'power_failure_check_enabled': True}) == (182, 184)
    every = set(checks.event_ids(ALL_ON))
    assert not every & {83, 84, 85, 86, 87, 88, 91}
    only_power = checks.event_findings(_scenario(), DAY, {'power_failure_check_enabled': True})
    assert set(only_power['Check']) == {checks.POWER_FAILURE}


def test_findings_go_to_signal_problems_and_connection_mode_reads_only_the_ids_needed():
    events = _scenario()
    # a controller detector fault event in the table, never read
    events = pd.concat([events, _events('m', [(_at(5), 87, 3)])], ignore_index=True)
    con = duckdb.connect()
    con.register('f', events)
    con.execute('CREATE TABLE HiResEvents AS SELECT * FROM f')
    devices = sorted(events['DeviceId'].unique())
    signals = pd.DataFrame({'DeviceId': devices, 'Name': devices, 'Region': 'R'})
    off = {'verbosity': 0, 'flash_verification_enabled': False, 'coordination_holding_enabled': False}
    assert 'controller_events' not in connection.load_inputs(con, DAY.date(), signals=signals, config=off)
    config = {**off, 'stop_time_check_enabled': True}
    read = connection.load_inputs(con, DAY.date(), signals=signals, config=config)['controller_events']
    assert set(read.df()['EventId']) <= set(checks.CHECKS['stop_time_check_enabled'][1])
    assert pd.Timestamp(read.df()['TimeStamp'].min()) < DAY      # the lead-in day
    result = connection.run(con, DAY.date(), signals=signals, config={**off, **ALL_ON}, analytics_only=True)
    assert set(result['controller_event_findings']['DeviceId']) == {'m', 's1', 's3', 'p', 'p2', 'x', 't', 'o'}
    table = con.execute('SELECT DeviceId, Category, Lines, LastDay FROM atspm_report.signal_problems ORDER BY 1').df()
    assert (pd.to_datetime(table['LastDay']) == DAY).all()      # a period still on counts on the report day
    assert set(table['Category']) == {checks.CATEGORY}
    lines = json.loads(table.set_index('DeviceId').loc['m', 'Lines'])
    assert [line['grade'] for line in lines] == ['review', 'review']
    assert lines[0]['text'].startswith('Manual control on at 11/23 07:00')


def test_a_run_on_today_so_far_keeps_the_controller_events():
    events = _scenario()
    signals = pd.DataFrame({'DeviceId': ['m', 's1'], 'Name': ['M', 'S1'], 'Region': 'R'})
    config = {'verbosity': 0, 'flash_verification_enabled': False, 'coordination_holding_enabled': False,
              'manual_control_check_enabled': True, 'stop_time_check_enabled': True}
    result = ReportGenerator(config).generate(signals=signals, controller_events=events[events['DeviceId'].isin(['m', 's1'])],
                                              report_date=DAY.date(), as_of=DAY + pd.Timedelta(hours=18), analytics_only=True)
    problems = result['signal_problems']
    assert set(problems['DeviceId']) == {'m', 's1'} and set(problems['Category']) == {checks.CATEGORY}
    assert set(result['controller_event_findings']['Check']) == {checks.MANUAL_CONTROL, checks.STOP_TIME}


def test_a_period_still_on_at_as_of_ends_there():
    events = _events('m', [(_at(17), 178, 1), (_at(17, 10), 179, 1)])
    signals = pd.DataFrame({'DeviceId': ['m'], 'Name': ['M'], 'Region': 'R'})
    config = {'verbosity': 0, 'flash_verification_enabled': False, 'coordination_holding_enabled': False,
              'manual_control_check_enabled': True}
    result = ReportGenerator(config).generate(signals=signals, controller_events=events, report_date=DAY.date(),
                                              as_of=DAY + pd.Timedelta(hours=18), analytics_only=True)
    assert list(result['controller_event_findings']['Text']) == [
        'Manual control on at 11/23 17:00 for 60 minutes, still on at the end of the data, interval advance once.']
