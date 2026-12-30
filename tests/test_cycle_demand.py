"""Cycle Longer than Demand: signals running together on a long cycle that even the busiest of them does not need."""

import json

import pandas as pd

from atspm_report import cycle_demand as cd
from atspm_report import timing_insights as ti

REPORT_DAY = pd.Timestamp('2026-11-20')     # a Friday; its six weekdays run back to 11-13
DAYS = ti.judged_days(REPORT_DAY)
A, B = 'dev-a', 'dev-b'
SIGNALS = pd.DataFrame({'DeviceId': [A, B], 'Name': ['01001-Main at First', '01002-Main at Second'],
                        'Region': ['Region 1', 'Region 1']})
PAIRS = pd.DataFrame({'DeviceId': [A], 'NextDeviceId': [B], 'Miles': [0.3], 'Bins': [2000], 'Match': [0.9],
                      'Kind': ['learned']})
DETECTORS = pd.DataFrame({'DeviceId': [A, A, B, B], 'Detector': [2, 6, 2, 6], 'Phase': [2.0, 6.0, 2.0, 6.0],
                          'Function': 'Advance', 'Lanes': 2.0})
PHASES = (2, 4, 6, 8)


def light(device, day, phase, hour):
    """A 120 s cycle, the side streets gapping out every cycle on 15 s of green, 300 vehicles an hour a lane on the
    main street, no split failures."""
    return dict(cl=120, side_green=15.0, sf=0, veh_lane=300)


def tables(rule=light, days=DAYS, devices=(A, B)):
    sf, term, coord, counts = [], [], [], []
    for device in devices:
        for day in days:
            for hour in range(24):
                for quarter in range(4):
                    ts = day + pd.Timedelta(hours=hour, minutes=15 * quarter)
                    b = rule(device, day, hour, None)
                    cycles = 900 // b['cl'] + (1 if quarter % 2 and 900 % b['cl'] else 0)
                    coord.append((ts, device, 1, b['cl']))
                    for phase in PHASES:
                        b = rule(device, day, phase, hour)
                        main = phase in (2, 6)
                        term.append((ts, device, phase, 'ForceOff' if main else 'GapOut', cycles))
                        sf.append((ts, device, phase, b['cl'] - 2 * b['side_green'] - 20 if main else b['side_green'],
                                   0.3, b['sf'] if not main else 0, cycles))
                        if main:
                            counts.append((ts, device, phase, b['veh_lane'] * 2 / 4))
    return dict(
        split_failures=pd.DataFrame(sf, columns=['TimeStamp', 'DeviceId', 'Phase', 'Green_Time', 'Green_Occupancy',
                                                 'Split_Failure', 'Cycles']),
        terminations=pd.DataFrame(term, columns=['TimeStamp', 'DeviceId', 'Phase', 'PerformanceMeasure', 'Total']),
        coordination_agg=pd.DataFrame(coord, columns=['TimeStamp', 'DeviceId', 'Pattern', 'CycleLength']),
        actuations=pd.DataFrame(counts, columns=['TimeStamp', 'DeviceId', 'Detector', 'Total']))


def run(rule=light, days=DAYS, **kw):
    args = dict(tables(rule, days), report_day=REPORT_DAY, signals=SIGNALS, detectors=DETECTORS, pairs=PAIRS)
    args.update(kw)
    return cd.build_cycle_alerts(**args)


def test_light_corridor_on_a_long_cycle_is_listed():
    alerts = run()
    assert len(alerts) == 1
    row = alerts.iloc[0]
    assert list(alerts.columns) == ti.ALERT_COLUMNS
    assert row['Check'] == cd.CHECK and row['Phase'] == 0 and row['DaysSeen'] == 6 and row['DaysJudged'] == 6
    assert row['DeviceId'] in (A, B)
    other = '01002' if row['DeviceId'] == A else '01001'
    assert row['Detail'].startswith(f"Runs a 120 s cycle with {other} for 17.0 hours a day on 6 of 6 weekdays; "
                                    "the busiest of them needs no more than about ")
    needed = float(row['Detail'].split('about ')[1].split(' s')[0])
    assert 20 <= needed <= 0.75 * 120
    assert row['Detail'].endswith('side streets end their greens early and no phase fails to clear its queue.')
    data = json.loads(row['ChartData'])
    assert data['hours'] == list(range(5, 22)) and data['cycle'][0] == 120.0
    assert sum(m['busiest'] for m in data['members']) == 1 and all(data['listed'])


def busy_b(device, day, phase, hour):
    b = light(device, day, phase, hour)
    if device == B:
        b['veh_lane'] = 1500        # needs the whole cycle and more
    return b


def test_member_needing_the_full_cycle_is_not_listed():
    assert run(busy_b).empty


def failing_side(device, day, phase, hour):
    b = light(device, day, phase, hour)
    if device == A:
        b['sf'] = 1                 # one failed cycle a bin: about 13 % of its cycles
    return b


def test_phase_failing_ten_percent_of_cycles_is_not_listed():
    assert run(failing_side).empty


def long_on_two_days(device, day, phase, hour):
    b = light(device, day, phase, hour)
    if day not in DAYS[:2]:
        b['cl'] = 80                # under the long-cycle limit on the other days
    return b


def test_long_cycle_on_fewer_than_three_days_is_not_listed():
    assert run(long_on_two_days).empty


def test_absent_inputs_give_an_empty_frame():
    t = tables()
    base = dict(t, report_day=REPORT_DAY, signals=SIGNALS, detectors=DETECTORS, pairs=PAIRS)
    for missing in ('split_failures', 'terminations', 'coordination_agg', 'actuations'):
        out = cd.build_cycle_alerts(**{**base, missing: None})
        assert out.empty and list(out.columns) == ti.ALERT_COLUMNS
    assert cd.build_cycle_alerts(**{**base, 'report_day': None}).empty
    assert cd.build_cycle_alerts(**{**base, 'detectors': None}).empty
    assert cd.build_cycle_alerts(**{**base, 'pairs': pd.DataFrame()}).empty
    assert cd.build_cycle_alerts(**{**base, 'pairs': PAIRS.assign(Kind='part time')}).empty


def test_corridor_column_gives_the_groups():
    """The signals table's corridor column (the Coordination Plans check's corridors) is used before any pairs."""
    same = SIGNALS.assign(corridor=['Main #1', 'Main #1'])
    assert len(run(signals=same, pairs=None)) == 1
    assert run(signals=SIGNALS.assign(corridor=['Main #1', 'Main #2']), pairs=None).empty


def test_a_busy_signal_nearby_on_the_same_cycle_joins_the_corridor():
    """Never judged in isolation: C, 0.6 mi on in no corridor but running the same 120 s cycle, needs the whole cycle,
    so the corridor is not listed; on another cycle it does not join."""
    C = 'dev-c'
    signals = pd.DataFrame({'DeviceId': [A, B, C], 'Name': ['01001-Main at First', '01002-Main at Second', '01003-Main at Third'],
                            'Region': 'Region 1', 'Latitude': [45.0, 45.0, 45.0], 'Longitude': [-123.0, -122.994, -122.982],
                            'corridor': ['Main #1', 'Main #1', None]})
    detectors = pd.concat([DETECTORS, DETECTORS[DETECTORS['DeviceId'] == A].assign(DeviceId=C)], ignore_index=True)

    def busy_c(cl):
        def rule(device, day, phase, hour):
            b = light(device, day, phase, hour)
            if device == C:
                b.update(veh_lane=1500, cl=cl)
            return b
        return rule
    assert run(signals=signals, detectors=detectors, pairs=None, **tables(busy_c(120), devices=(A, B, C))).empty
    assert len(run(signals=signals, detectors=detectors, pairs=None, **tables(busy_c(80), devices=(A, B, C)))) == 1


def test_faulted_advance_zone_leaves_the_hours_unjudged():
    faults = pd.DataFrame({'DeviceId': [A], 'Phase': [2], 'Zone': ['advance'],
                           's': pd.to_datetime([DAYS[-1]]).astype('datetime64[us]'),
                           'e': pd.to_datetime([DAYS[0] + pd.Timedelta(days=1)]).astype('datetime64[us]')})
    assert run(faults=faults).empty


def _events(phases):
    times = pd.date_range(REPORT_DAY, periods=50, freq='15min')
    return pd.DataFrame([(d, t, 152, p) for d in (A, B) for p in phases for t in times],
                        columns=['DeviceId', 'TimeStamp', 'EventId', 'Parameter'])


def test_events_name_the_coordinated_phases():
    """With 4 and 8 coordinated by event 152, phases 2 and 6 are side streets and the main-street volume is not theirs."""
    assert run(timings=cd.event_timings(None, _events((4, 8)), REPORT_DAY)).empty
    assert len(run(timings=cd.event_timings(None, _events((2, 6)), REPORT_DAY))) == 1


def test_timings_come_from_the_days_events():
    """Median yellow plus red, a low quantile of walk plus ped clearance (a walk can rest), invalid rows left out."""
    rows = [(A, 'Yellow', 2, 4.0, True), (A, 'Yellow', 2, 4.0, True), (A, 'Yellow', 2, 0.4, False), (A, 'Red', 2, 1.5, True),
            (A, 'Yellow', 12, 3.0, True), (A, 'Red', 4, 1.0, True)]
    rows += [(A, 'Ped Service', 2, length, True) for length in [30.0] * 5 + [90.0] * 5]
    day = pd.DataFrame(rows, columns=['DeviceId', 'EventClass', 'EventValue', 'Duration', 'IsValid'])
    found = cd.event_timings(day, _events((2,)), REPORT_DAY).set_index(['DeviceId', 'Phase'])
    assert found.loc[(A, 2), 'Clearance'] == 5.5 and found.loc[(A, 2), 'Ped'] == 30.0 and found.loc[(A, 2), 'Coordinated']
    assert pd.isna(found.loc[(A, 4), 'Clearance']) and (A, 12) not in found.index      # a red without a yellow tells nothing
    assert cd.event_timings(None).empty


def test_chart_draws():
    alert = run().iloc[0]
    figure = cd.cycle_chart(alert, '01001-Main at First')
    assert figure.report_own_proportions
    assert cd.chart_height_inches(alert) >= cd.chart_height_inches() > 0


def test_a_pedestrian_raises_the_need_only_in_the_hours_it_was_served():
    """Walk and ped clearance count in the hours a pedestrian was served, not in every hour of the window (one ped call
    once put the full walk on a phase in every hour)."""
    stamps = [d + pd.Timedelta(hours=10) for d in DAYS]
    ped = pd.DataFrame({'TimeStamp': stamps, 'DeviceId': A, 'Phase': 4, 'PedServices': 1.0})
    base, walked = (json.loads(run(**kw).iloc[0]['ChartData']) for kw in ({}, {'pedestrian': ped}))
    need = lambda data: next(m['need'] for m in data['members'] if m['signal'] == '01001')
    at = base['hours'].index(10)
    assert need(walked)[at] > need(base)[at]
    assert [v for k, v in enumerate(need(walked)) if k != at] == [v for k, v in enumerate(need(base)) if k != at]


def test_report_runs_with_the_cycle_and_night_switches_on(monkeypatch):
    """Both new Timing Insights tables wired into generate(): a corridor listed here reaches the report's PDF tables."""
    from atspm_report import ReportGenerator
    listed = run()
    monkeypatch.setattr(cd, 'build_cycle_alerts', lambda *a, **kw: listed)
    inputs = tables()
    stamps = inputs['split_failures']['TimeStamp'].drop_duplicates()
    inputs['has_data'] = pd.DataFrame({'TimeStamp': stamps, 'DeviceId': A})
    start = REPORT_DAY + pd.Timedelta(hours=12)
    inputs['timeline'] = pd.DataFrame({'DeviceId': [A], 'StartTime': [start], 'EndTime': [start + pd.Timedelta(seconds=5)],
                                       'Duration': [5.0], 'IsValid': [True], 'EventClass': ['Pattern Change'], 'EventValue': [1.0]})
    config = {'verbosity': 0, ti.CONFIG_SWITCH: True, ti.NIGHT_CONFIG: True, cd.CONFIG_SWITCH: True,
              'include_ongoing_issues': True, 'signal_focus_signals': 0}
    out = ReportGenerator(config).generate(signals=SIGNALS, **inputs)
    insights = out['alerts'][ti.ALERT_TYPE]
    assert (insights['Check'] == cd.CHECK).sum() == 1
    assert out['reports']


def test_on_by_default_and_runs_without_timing_insights_in_a_full_report():
    """Its own switch, on by default: generate() with timing_insights_enabled off lists the corridor."""
    from atspm_report import ReportGenerator
    inputs = tables()
    stamps = inputs['split_failures']['TimeStamp'].drop_duplicates()
    inputs['has_data'] = pd.concat([pd.DataFrame({'TimeStamp': stamps, 'DeviceId': d}) for d in (A, B)], ignore_index=True)
    config = {'verbosity': 0, 'signal_focus_signals': 0}
    assert ReportGenerator(config).config[cd.CONFIG_SWITCH] is True
    assert ReportGenerator(config).config[ti.CONFIG_SWITCH] is False
    detectors = DETECTORS.rename(columns={'Phase': 'phase', 'Function': 'function', 'Lanes': 'lanes'})
    out = ReportGenerator(config).generate(signals=SIGNALS.assign(corridor='Main St'), report_date=REPORT_DAY,
                                           atspm_detector_config=detectors, **inputs)
    insights = out['alerts'][ti.ALERT_TYPE]
    assert len(insights[insights['Check'] == cd.CHECK]) == 1          # one row per corridor
    assert out['reports']


def test_default_config_without_its_tables_runs_quietly():
    """On by default, so a report without coordination_agg, split_failures or actuations must still run."""
    from atspm_report import ReportGenerator
    t = tables()
    stamps = t['terminations']['TimeStamp'].drop_duplicates()
    has_data = pd.DataFrame({'TimeStamp': stamps, 'DeviceId': A})
    out = ReportGenerator({'verbosity': 0, 'signal_focus_signals': 0}).generate(
        signals=SIGNALS, report_date=REPORT_DAY, terminations=t['terminations'], has_data=has_data)
    assert out['alerts'][ti.ALERT_TYPE].empty


def test_default_config_in_connection_mode_runs_quietly():
    """The same through connection mode, on a database holding only terminations and has_data."""
    import duckdb
    from atspm_report import connection
    t = tables()
    con = duckdb.connect()
    for name, frame in (('terminations', t['terminations']),
                        ('has_data', t['terminations'][['TimeStamp', 'DeviceId']].drop_duplicates())):
        con.register('f', frame)
        con.execute(f'CREATE TABLE "{name}" AS SELECT * FROM f')
        con.unregister('f')
    result = connection.run(con, REPORT_DAY.date(), signals=SIGNALS, config={'verbosity': 0, 'signal_focus_signals': 0},
                            analytics_only=True)
    assert result['alerts'][ti.ALERT_TYPE].empty


def test_a_corridor_with_a_signal_at_capacity_is_not_told():
    """The busiest signal sets the cycle: a corridor with one of its signals at Max Capacity is never Cycle Too High."""
    assert len(run(at_capacity={'elsewhere'})) == 1
    assert run(at_capacity={B}).empty
