"""Controller alarms: what counts as one alarm, the time in flash, and a power outage of the area as one row."""

import pandas as pd

from atspm_report import ReportGenerator
from atspm_report.alarm_processing import (
    build_alarm_alerts, power_outages, summarize_daily_alarms, update_alarm_history, with_flash_time, without_outage_start_ups)
from atspm_report.table_generation import prepare_alarms_table

DAY = pd.Timestamp('2026-12-22')
NEXT = DAY + pd.Timedelta(days=1)
MANUAL, STARTUP, FAULT = 'Flash - Local Manual', 'Flash - Startup', 'Cycle Fault'
SIGNALS = pd.DataFrame({'DeviceId': ['a', 'b', 'c', 'd', 'e'], 'Name': ['01001-A St', '01002-B St', '01003-C St', '01004-D St', '02001-E St'],
                        'Region': ['Region 1'] * 4 + ['Region 2']})


def timeline(*rows):
    """(device, event class, start, seconds or None for one still on)."""
    out = []
    for device, event, start, seconds in rows:
        start = pd.Timestamp(start)
        out.append((device, event, start, start + pd.Timedelta(seconds=60 if seconds is None else seconds), 0 if seconds is None else None))
    return pd.DataFrame(out, columns=['DeviceId', 'EventClass', 'StartTime', 'EndTime', 'EventValue'])


def alarms(table, day=DAY, reported=None):
    """The day's alarm rows as the report makes them."""
    daily = summarize_daily_alarms(table, 10, 5, until=day + pd.Timedelta(days=1), reported=reported)
    return with_flash_time(build_alarm_alerts(update_alarm_history(daily, pd.DataFrame(), verbosity=0), report_date=day), daily)


def test_a_short_manual_flash_goes_and_a_longer_one_or_another_flash_stays():
    found = alarms(timeline(('a', MANUAL, '2026-12-22 09:00', 9.9), ('b', MANUAL, '2026-12-22 09:00', 10),
                            ('c', 'Flash - MMU', '2026-12-22 09:00', 2)))
    assert sorted(zip(found['DeviceId'], found['AlarmType'])) == [('b', MANUAL), ('c', 'Flash - MMU')]
    # one that is still on has no length yet, whatever its provisional row says
    assert alarms(timeline(('a', MANUAL, '2026-12-22 23:59:55', None)))['StillInFlash'].tolist() == [True]


def test_a_day_with_only_short_flashes_loses_its_stored_rows():
    stored = pd.DataFrame({'DeviceId': ['a'], 'AlarmType': [MANUAL], 'Date': [DAY], 'Count': [2], 'LatestAlarm': [DAY]})
    daily = summarize_daily_alarms(timeline(('a', MANUAL, '2026-12-22 09:00', 1)), 10, 5)
    assert len(update_alarm_history(daily, stored, verbosity=0)) == 1
    assert update_alarm_history(daily, stored, verbosity=0, recomputed=[DAY]).empty


def test_cycle_fault_records_within_five_seconds_are_one():
    table = timeline(('a', FAULT, '2026-12-22 05:06:46.7', 0.2), ('a', FAULT, '2026-12-22 05:06:46.9', 40),
                     ('a', FAULT, '2026-12-22 06:00', 1))
    assert alarms(table)['DayCount'].tolist() == [2]
    assert summarize_daily_alarms(table)['Count'].tolist() == [3]


def test_flash_time_over_midnight_and_a_flash_logged_again_at_midnight():
    # In flash from 20:10 to 08:10, logged again at midnight: one flash, 3 h 50 min of it on the first day.
    table = timeline(('a', MANUAL, '2026-12-22 20:10', 13800), ('a', MANUAL, '2026-12-23 00:00', 8 * 3600 + 600))
    first, second = alarms(table).iloc[0], alarms(table, NEXT).iloc[0]
    assert (first['DayCount'], first['FlashSeconds'], first['StillInFlash']) == (1, 13800, True)
    assert (second['DayCount'], second['FlashSeconds'], second['StillInFlash']) == (1, 8 * 3600 + 600, False)
    assert second['LatestAlarm'] == pd.Timestamp('2026-12-22 20:10')


def test_a_flash_that_never_ended_is_carried_only_while_the_signal_reports():
    table = timeline(('a', MANUAL, '2026-12-22 20:00', None))
    assert alarms(table, NEXT, reported=pd.DataFrame({'DeviceId': ['a'], 'Date': [NEXT]}))['FlashSeconds'].tolist() == [86400]
    assert alarms(table, NEXT, reported=pd.DataFrame({'DeviceId': ['a'], 'Date': [DAY]})).empty


def test_the_table_ranks_by_time_in_flash_before_the_six_week_total():
    many = [('b', STARTUP, f'2026-12-{day} 03:00', 1) for day in range(10, 23)]
    found = alarms(timeline(('a', MANUAL, '2026-12-22 20:10', None), ('c', MANUAL, '2026-12-22 12:21', 1489), *many))
    table, total = prepare_alarms_table(found, SIGNALS, max_rows=10, max_signals=2)
    assert table['Signal'].tolist() == ['01001-A St', '01003-C St'] and total == 3
    assert table['In Flash That Day'].tolist() == ['3 h 50 min, still in flash', '25 min']
    assert table['Most Recent'].tolist() == ['12/22 20:10', '12/22 12:21']


def test_a_flash_the_signal_kept_cycling_through_has_no_time_in_flash():
    daily = summarize_daily_alarms(timeline(('a', 'Flash - MMU', '2026-12-22 09:00', 3600)), 10, 5)
    found = build_alarm_alerts(update_alarm_history(daily, pd.DataFrame(), verbosity=0), report_date=DAY).assign(KeptCycling=True)
    assert with_flash_time(found, daily)['FlashSeconds'].isna().all()


STARTS = timeline(('a', STARTUP, '2026-12-22 16:40:20', 1), ('b', STARTUP, '2026-12-22 16:40:22', 1), ('c', STARTUP, '2026-12-22 16:40:25', 1),
                  ('d', STARTUP, '2026-12-22 18:00', 1), ('e', STARTUP, '2026-12-22 16:40:21', 1))


def test_signals_of_a_region_starting_up_together_are_one_power_outage():
    outages, starts = power_outages(STARTS, None, SIGNALS, DAY)
    assert outages[['Region', 'Signals']].values.tolist() == [['Region 1', ['01001-A St', '01002-B St', '01003-C St']]]
    left = without_outage_start_ups(alarms(STARTS), starts)
    assert sorted(left['DeviceId']) == ['d', 'e']           # one alone, and the only one of its region
    table, total = prepare_alarms_table(left, SIGNALS, outages=outages, max_rows=1)
    assert table[['Signal', 'Alarm', 'Most Recent']].iloc[0].tolist() == [
        '01001-A St\n01002-B St\n01003-C St', 'Power outage in the area', '12/22 16:40']
    assert total == 3 and len(table) == 2                   # over and above the row limit
    assert prepare_alarms_table(left, SIGNALS, region='Region 2', outages=outages)[0]['Alarm'].tolist() == [STARTUP]


def test_two_signals_or_six_seconds_are_no_power_outage():
    assert power_outages(STARTS[STARTS['DeviceId'] != 'b'], None, SIGNALS, DAY)[0].empty
    late = STARTS.assign(StartTime=STARTS['StartTime'].where(STARTS['DeviceId'] != 'c', pd.Timestamp('2026-12-22 16:40:26')))
    assert power_outages(late, None, SIGNALS, DAY)[0].empty
    assert power_outages(STARTS, None, SIGNALS, DAY, min_signals=0)[0].empty


def test_power_restored_events_tell_a_start_up_without_a_startup_flash():
    events = pd.DataFrame({'DeviceId': ['b', 'c'], 'TimeStamp': pd.to_datetime(['2026-12-22 16:40:20', '2026-12-22 16:40:21']),
                           'EventId': 184, 'Parameter': 0})
    outages, _ = power_outages(STARTS[STARTS['DeviceId'] == 'a'], events, SIGNALS, DAY)
    assert outages['DeviceIds'].tolist() == [['a', 'b', 'c']]


def test_a_startup_flash_that_went_on_or_came_again_stays_at_its_signal():
    long = timeline(('a', STARTUP, '2026-12-22 16:40:20', 600), ('b', STARTUP, '2026-12-22 16:40:22', 1), ('c', STARTUP, '2026-12-22 16:40:23', 1),
                    ('c', STARTUP, '2026-12-22 20:00', 1))
    _, starts = power_outages(long, None, SIGNALS, DAY)
    assert sorted(without_outage_start_ups(alarms(long), starts)['DeviceId']) == ['a', 'c']


def test_the_report_with_and_without_the_rules():
    table = pd.concat([STARTS, timeline(('d', MANUAL, '2026-12-22 09:00', 2))], ignore_index=True).assign(
        IsValid=True, Duration=1.0)
    config = {'verbosity': 0, 'signal_focus_signals': 0}
    result = ReportGenerator(config).generate(signals=SIGNALS, timeline=table)
    assert sorted(result['alarms']['DeviceId']) == ['d', 'e'] and len(result['power_outages']) == 1
    assert set(result['reports']) >= {'All Regions', 'Region 1'}
    off = ReportGenerator({**config, 'manual_flash_min_seconds': 0, 'cycle_fault_gap_seconds': 0, 'power_outage_signals': 0,
                           'alarm_flash_time_enabled': False}).generate(signals=SIGNALS, timeline=table)
    assert len(off['alarms']) == 6 and off['power_outages'].empty and 'FlashSeconds' not in off['alarms'].columns
