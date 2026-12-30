"""Timing Insights: green use by phase from the 15-minute tables, judged over the last six weekdays."""

import json

import pandas as pd
import pytest

from atspm_report import timing_insights as ti

DEVICE = 'dev-1'
REPORT_DAY = pd.Timestamp('2026-11-20')     # a Friday; its six weekdays run back to 11-13 (11-11 is Veterans Day)
DAYS = ti.judged_days(REPORT_DAY)
PHASES = (2, 4, 6, 8)


def light(day, phase, hour):
    """A phase gapping out every cycle with light traffic: 6 cycles a bin, occupancy 20 %, no split failures, free."""
    return dict(gap=6, mx=0, fo=0, sf=0, cycles=6, gor=0.2, green=20.0, ped=0, cl=0, veh=10)


def tables(rule=light, phases=PHASES, days=DAYS):
    sf, term, ped, coord, counts = [], [], [], [], []
    for day in days:
        for hour in range(24):
            for quarter in range(4):
                ts = day + pd.Timedelta(hours=hour, minutes=15 * quarter)
                cl = 0
                for phase in phases:
                    b = rule(day, phase, hour)
                    cl = b['cl']
                    for measure, key in (('GapOut', 'gap'), ('MaxOut', 'mx'), ('ForceOff', 'fo')):
                        if b[key]:
                            term.append((ts, DEVICE, phase, measure, b[key]))
                    sf.append((ts, DEVICE, phase, b['green'], b['gor'], 0.1, b['sf'], b['cycles'], b['gap'], b.get('failed', min(b['sf'], b['gap']))))
                    ped.append((ts, DEVICE, phase, b['ped']))
                    counts.append((ts, DEVICE, 10 + phase, b['veh']))
                coord.append((ts, DEVICE, cl))
    return dict(
        split_failures=pd.DataFrame(sf, columns=['TimeStamp', 'DeviceId', 'Phase', 'Green_Time', 'Green_Occupancy',
                                                 'Red_Occupancy', 'Split_Failure', 'Cycles', 'Gap_Outs', 'Gap_Out_Failures']),
        terminations=pd.DataFrame(term, columns=['TimeStamp', 'DeviceId', 'Phase', 'PerformanceMeasure', 'Total']),
        pedestrian=pd.DataFrame(ped, columns=['TimeStamp', 'DeviceId', 'Phase', 'PedServices']),
        coordination_agg=pd.DataFrame(coord, columns=['TimeStamp', 'DeviceId', 'CycleLength']),
        actuations=pd.DataFrame(counts, columns=['TimeStamp', 'DeviceId', 'Detector', 'Total']))


SIGNALS = pd.DataFrame({'DeviceId': [DEVICE], 'Name': ['01001-Main at First'], 'Region': ['Region 1']})
DETECTORS = pd.DataFrame({'DeviceId': DEVICE, 'Detector': [10 + p for p in PHASES], 'Phase': list(PHASES),
                          'Function': 'Count', 'Lanes': 1.0})


def run(rule=light, faults=None, night=False, capacity_cycle=False, **kw):
    checks = ti.GREEN_USE_CHECKS + ((ti.NIGHT_MAXOUT,) if night else ())
    return ti.build_insight_alerts(report_day=REPORT_DAY, signals=SIGNALS, detectors=DETECTORS, faults=faults, checks=checks,
                                   capacity_cycle=capacity_cycle, **tables(rule, **kw))


def found(alerts, check):
    return sorted(alerts.loc[alerts['Check'] == check, 'Phase'].astype(int))


def test_judged_days_are_weekdays_without_holidays():
    days = ti.judged_days('2026-11-15')     # a Sunday
    assert [d.strftime('%m-%d') for d in days] == ['11-13', '11-12', '11-10', '11-09', '11-06', '11-05']


def test_light_traffic_alerts_nothing():
    assert run().empty


def recall_4(day, phase, hour):
    b = light(day, phase, hour)
    if phase == 4:
        b.update(gap=0, mx=6)          # runs to its max every cycle with light traffic
    return b


def test_max_recall_with_light_traffic():
    alerts = run(recall_4)
    assert found(alerts, ti.MAX_RECALL) == [4]
    row = alerts[alerts['Check'] == ti.MAX_RECALL].iloc[0]
    assert row['DaysSeen'] == 6 and row['Severity'] == pytest.approx(12.0)
    assert found(alerts, ti.MAXOUT_LOW) == []       # on recall is its own table


def test_coordinated_phase_is_not_max_recall():
    def held(day, phase, hour):
        b = light(day, phase, hour)
        b['cl'] = 100
        if phase in (2, 6):
            b.update(gap=0, fo=6)      # coordinated: held to the force-off
        return b
    alerts = run(held)
    assert found(alerts, ti.MAX_RECALL) == [] and found(alerts, ti.MAXOUT_LOW) == []


def test_max_out_low_demand():
    def long_4(day, phase, hour):
        b = light(day, phase, hour)
        if phase == 4:
            b.update(gap=2, mx=4)      # runs to its limit on two thirds of greens, little traffic
        return b
    assert found(run(long_4), ti.MAXOUT_LOW) == [4]


def test_barrier_partner_busy_is_not_low_demand():
    def long_4_busy_8(day, phase, hour):
        b = light(day, phase, hour)
        if phase == 4:
            b.update(gap=2, mx=4)
        if phase == 8:
            b.update(gor=0.7, sf=2)    # the partner is busy: phase 4 is held at the barrier
        return b
    assert found(run(long_4_busy_8), ti.MAXOUT_LOW) == []


def test_needs_more_green_names_donors_across_the_barrier():
    def short_side(day, phase, hour):
        b = light(day, phase, hour)
        if phase in (4, 8):
            b.update(gap=2, mx=4, sf=2, gor=0.9)      # short of green; 2 and 6 have time to spare
        return b
    alerts = run(short_side)
    assert found(alerts, ti.NEEDS_GREEN) == [4, 8]
    assert set(alerts.loc[alerts['Check'] == ti.NEEDS_GREEN, 'Donors']) == {'Ph 2 and 6'}
    assert found(alerts, ti.CAPACITY) == []


def test_max_capacity_is_one_row_per_signal():
    def all_short(day, phase, hour):
        b = light(day, phase, hour)
        b.update(gap=2, mx=4, sf=2, gor=0.9)
        return b
    alerts = run(all_short)
    cap = alerts[alerts['Check'] == ti.CAPACITY]
    assert len(cap) == 1 and int(cap['Phase'].iloc[0]) == 0
    assert 'Phases 2, 4, 6 and 8' in cap['Detail'].iloc[0]
    assert '12.0 hours a day' in cap['Detail'].iloc[0]


def test_premature_gap_out_from_bins():
    def failing_4(day, phase, hour):
        b = light(day, phase, hour)
        if phase == 4:
            b.update(sf=1)             # one gap-out in six leaves a queue
        return b
    alerts = run(failing_4)
    assert found(alerts, ti.PREMATURE) == [4]
    row = alerts[alerts['Check'] == ti.PREMATURE].iloc[0]
    assert '17 % of its gap-outs' in row['Detail']
    data = json.loads(row['ChartData'])
    assert data['phases']['4']['sfgo'][0] == pytest.approx(100 / 6, abs=0.1)


def test_premature_is_never_estimated_and_waits_for_the_count_on_every_judged_day():
    def mixed_4(day, phase, hour, failed=0):
        b = light(day, phase, hour)
        if phase == 4:
            b.update(gap=3, mx=3, sf=2, failed=failed)      # two failures a bin, none of them a gap-out
        return b
    assert found(run(mixed_4), ti.PREMATURE) == []
    data = tables(lambda *a: mixed_4(*a, failed=2))
    judge = lambda sf: found(ti.build_insight_alerts(report_day=REPORT_DAY, signals=SIGNALS, detectors=DETECTORS,
                                                     **{**data, 'split_failures': sf}), ti.PREMATURE)
    sf = data['split_failures']
    assert judge(sf) == [4]
    counted = ['Gap_Outs', 'Gap_Out_Failures']
    assert judge(sf.assign(**{k: sf[k].where(sf['TimeStamp'].dt.normalize() != DAYS[-1]) for k in counted})) == []   # one day without
    assert judge(sf.drop(columns=counted)) == []


def test_faulted_hours_are_left_out():
    faults = pd.DataFrame({'DeviceId': [DEVICE], 'Phase': [4], 'Zone': ['stop bar'],
                           's': [DAYS[-1]], 'e': [DAYS[0] + pd.Timedelta(days=1)]})
    faults = faults.astype({'s': 'datetime64[us]', 'e': 'datetime64[us]'})
    assert found(run(recall_4, faults=faults), ti.MAX_RECALL) == []


def blocked_4(day, phase, hour):
    """Phase 4: free-flowing at night (about 36 vehicles a bin of the 45 the green can carry), 8-11 h occupied with
    split failures but only 9 vehicles a bin, 11-15 h occupied and flowing."""
    b = light(day, phase, hour)
    if phase == 4:
        b.update(veh=36, gor=0.3)
        if 8 <= hour < 11:
            b.update(gor=0.9, sf=3, veh=9)
        elif 11 <= hour < 15:
            b.update(gor=0.9, veh=36)
    return b


def test_downstream_bottleneck():
    alerts = run(blocked_4)
    assert found(alerts, ti.BOTTLENECK) == [4]
    data = json.loads(alerts.loc[alerts['Check'] == ti.BOTTLENECK, 'ChartData'].iloc[0])
    assert sum(1 for p in data['points'] if p[2]) == 6 * 12


def test_bottleneck_signal_is_not_max_capacity():
    def all_short_4_blocked(day, phase, hour):
        b = blocked_4(day, phase, hour)
        if 7 <= hour < 19:
            b.update(gap=2, mx=4, sf=max(b['sf'], 2), gor=max(b['gor'], 0.9))
        return b
    alerts = run(all_short_4_blocked)
    assert found(alerts, ti.BOTTLENECK) == [4]
    assert found(alerts, ti.CAPACITY) == []


def test_without_tables_nothing():
    assert ti.build_insight_alerts(None, None, REPORT_DAY).empty


def test_listed_alerts_keep_the_worst_rows_per_check():
    alerts = pd.DataFrame({'DeviceId': [DEVICE] * 3, 'Phase': [2, 4, 6], 'Check': ti.PREMATURE,
                           'Severity': [5.0, 9.0, 1.0], 'Rank': 0})
    assert sorted(ti.listed_alerts(alerts, SIGNALS, 2)['Phase']) == [2, 4]


def test_suppression_files_only_listed_rows_and_never_shows_repeats_as_ongoing():
    from atspm_report import ReportGenerator

    def failing(day, phase, hour):
        b = light(day, phase, hour)
        b['sf'] = {2: 1, 4: 2, 6: 3}.get(phase, 0)     # phase 6 worst, then 4, then 2
        return b
    inputs = tables(failing)
    inputs.pop('actuations')
    stamps = inputs['split_failures']['TimeStamp'].drop_duplicates()
    inputs['has_data'] = pd.DataFrame({'TimeStamp': stamps, 'DeviceId': DEVICE})
    start = REPORT_DAY + pd.Timedelta(hours=12)      # the timeline's latest day is the report day
    inputs['timeline'] = pd.DataFrame({'DeviceId': [DEVICE], 'StartTime': [start], 'EndTime': [start + pd.Timedelta(seconds=5)],
                                       'Duration': [5.0], 'IsValid': [True], 'EventClass': ['Pattern Change'],
                                       'EventValue': [1.0]})
    config = {'verbosity': 0, ti.CONFIG_SWITCH: True, ti.ROWS_CONFIG: 1, 'include_ongoing_issues': True,
              'signal_focus_signals': 0}
    first = ReportGenerator(config).generate(signals=SIGNALS, **inputs)
    premature = lambda frame: sorted(frame.loc[frame['Check'] == ti.PREMATURE, 'Phase'].astype(int))
    assert premature(first['alerts'][ti.ALERT_TYPE]) == [6]
    assert premature(first['updated_past_alerts'][ti.ALERT_TYPE]) == [6]          # 4 and 2 not filed: come up later
    second = ReportGenerator(config).generate(signals=SIGNALS, past_alerts=first['updated_past_alerts'], **inputs)
    assert premature(second['alerts'][ti.ALERT_TYPE]) == [4]
    assert second['ongoing_alerts'][ti.ALERT_TYPE].empty             # Timing Insights are never Ongoing Issues
    assert premature(second['updated_past_alerts'][ti.ALERT_TYPE]) == [4, 6]
    assert first['reports']


def test_max_capacity_tells_a_short_cycle_only_with_its_switch():
    """A coordinated signal at capacity on a cycle under 140 s is told its cycle; at 140 s or running free it is not."""
    def all_short(cl):
        def rule(day, phase, hour):
            b = light(day, phase, hour)
            b.update(gap=2, mx=4, sf=2, gor=0.9, cl=cl)
            return b
        return rule
    detail = lambda alerts: alerts.loc[alerts['Check'] == ti.CAPACITY, 'Detail'].iloc[0]
    assert detail(run(all_short(100))).endswith('weekdays.')
    assert detail(run(all_short(100), capacity_cycle=True)).endswith('Its cycle then is 100 s, under 140 s.')
    assert detail(run(all_short(140), capacity_cycle=True)).endswith('weekdays.')
    assert detail(run(all_short(0), capacity_cycle=True)).endswith('weekdays.')


def test_table_and_charts():
    alerts = pd.concat([run(recall_4), run(blocked_4)], ignore_index=True)
    rows, total = ti.prepare_insight_table(alerts, SIGNALS, 'Region 1', 5, ti.MAX_RECALL)
    assert total == 1 and list(rows.columns) == ['Signal', 'Phase', 'Details']
    figures = ti.create_insight_plots(alerts, SIGNALS, 5)
    checks = {check for _, scope, check in figures if scope == 'All Regions'}
    assert {ti.MAX_RECALL, ti.BOTTLENECK} <= checks


# ---- Poor Progression -----------------------------------------------------------------------------------------------------

PR_DAY = pd.Timestamp('2026-12-04')        # a Friday; its six weekdays run back to 11-25 (Thanksgiving and the day after out)
PR_DAYS = ti.judged_days(PR_DAY)


def platoon(ratio=lambda day, phase, hour: 0.7 if phase == 2 else 1.0, arrivals=60, pattern=3):
    """phases 2 and 6, a bin each: `arrivals` arrivals, green half the bin, coordinated (pattern 3, 100 s) all day."""
    pr, co = [], []
    for day in PR_DAYS:
        for hour in range(24):
            for quarter in range(4):
                ts = day + pd.Timedelta(hours=hour, minutes=15 * quarter)
                for phase in (2, 6):
                    pr.append((ts, DEVICE, phase, arrivals, ratio(day, phase, hour) * 0.5 * arrivals, 450.0))
                co.append((ts, DEVICE, pattern, 100))
    return dict(platoon_ratio=pd.DataFrame(pr, columns=['TimeStamp', 'DeviceId', 'Phase', 'Total_Actuations',
                                                        'Green_Actuations', 'Green_Seconds']),
                coordination_agg=pd.DataFrame(co, columns=['TimeStamp', 'DeviceId', 'Pattern', 'CycleLength']))


def run_progression(faults=None, **kw):
    return ti.build_insight_alerts(None, None, PR_DAY, signals=SIGNALS, faults=faults, checks=(ti.PROGRESSION,),
                                   **platoon(**kw))


def test_poor_progression_on_a_coordinated_phase():
    alerts = run_progression()
    assert found(alerts, ti.PROGRESSION) == [2]
    row = alerts.iloc[0]
    assert row['Detail'].startswith('Platoon ratio 0.70 in coordinated hours, 12.0 hours a day on 6 of 6 weekdays')
    data = json.loads(row['ChartData'])
    assert data['phases']['2']['pr'][0] == pytest.approx(0.7) and data['phases']['6']['arr'][0] == 240


def test_poor_progression_needs_two_hours_a_day():
    two = run_progression(ratio=lambda day, phase, hour: 0.7 if phase == 2 and hour in (7, 8) else 1.0)
    assert found(two, ti.PROGRESSION) == [2] and '2.0 hours a day' in two['Detail'].iloc[0]
    assert run_progression(ratio=lambda day, phase, hour: 0.7 if phase == 2 and hour == 7 else 1.0).empty


@pytest.mark.parametrize('kw', [dict(arrivals=40),                                                   # light traffic
                                dict(pattern=254),                                                   # free
                                dict(ratio=lambda day, phase, hour: 0.7 if phase == 2 else 1.3)])   # 6 is favoured
def test_poor_progression_left_out(kw):
    assert run_progression(**kw).empty


def test_poor_progression_hours_with_an_advance_fault_are_left_out():
    faults = pd.DataFrame({'DeviceId': [DEVICE], 'Phase': [2], 'Zone': ['advance'],
                           's': [PR_DAYS[-1]], 'e': [PR_DAYS[0] + pd.Timedelta(days=1)]})
    assert run_progression(faults=faults.astype({'s': 'datetime64[us]', 'e': 'datetime64[us]'})).empty


def test_new_checks_charts():
    figures = ti.create_insight_plots(run_progression(), SIGNALS, 5)
    assert {check for _, scope, check in figures if scope == 'All Regions'} == {ti.PROGRESSION}


def test_enabled_checks():
    assert ti.enabled_checks({}) == ()
    assert ti.enabled_checks({ti.CONFIG_SWITCH: True}) == ti.GREEN_USE_CHECKS
    assert ti.enabled_checks({'poor_progression_check_enabled': True}) == (ti.PROGRESSION,)
    assert ti.enabled_checks({ti.CYCLE_CONFIG: True}) == (ti.CYCLE_LONG,)
    assert ti.enabled_checks({ti.CONFIG_SWITCH: True, ti.NIGHT_CONFIG: True, ti.CYCLE_CONFIG: True}) == (
        ti.PREMATURE, ti.MAXOUT_LOW, ti.MAX_RECALL, ti.NIGHT_MAXOUT, ti.NEEDS_GREEN, ti.BOTTLENECK, ti.CAPACITY, ti.CYCLE_LONG)


def test_switches_default_and_run_on_their_own():
    from atspm_report import ReportGenerator
    from atspm_report.generator import TODAY_SO_FAR_OFF
    defaults = ReportGenerator({}).config
    # Cycle Longer than Demand on (user, 2026-12-09), the others off until reviewed
    assert {switch: defaults[switch] for switch in ti.CHECK_SWITCHES.values()} == {
        ti.NIGHT_CONFIG: False, ti.CYCLE_CONFIG: True, 'poor_progression_check_enabled': False}
    assert all(TODAY_SO_FAR_OFF[switch] is False for switch in ti.CHECK_SWITCHES.values())

    inputs = platoon()
    stamps = inputs['platoon_ratio']['TimeStamp'].drop_duplicates()
    inputs['has_data'] = pd.DataFrame({'TimeStamp': stamps, 'DeviceId': DEVICE})
    inputs['terminations'] = pd.DataFrame({'TimeStamp': stamps, 'DeviceId': DEVICE, 'Phase': 2,
                                           'PerformanceMeasure': 'ForceOff', 'Total': 6})
    config = {'verbosity': 0, 'signal_focus_signals': 0}
    off = ReportGenerator(config).generate(signals=SIGNALS, report_date=PR_DAY, **inputs)
    assert off['alerts'][ti.ALERT_TYPE].empty
    on = ReportGenerator({**config, 'poor_progression_check_enabled': True}).generate(signals=SIGNALS, report_date=PR_DAY,
                                                                                      **inputs)
    assert found(on['alerts'][ti.ALERT_TYPE], ti.PROGRESSION) == [2]


def test_connection_mode_reads_green_time():
    """Connection mode reads split_failures with Green_Time, so Timing Insights runs on atspm's tables (it once raised
    'a table lacks columns ['Green_Time']' and stopped the whole report)."""
    import duckdb
    from atspm_report import connection

    def long_4(day, phase, hour):
        b = light(day, phase, hour)
        if phase == 4:
            b.update(gap=2, mx=4)
        return b
    frames = tables(long_4)
    coord = frames['coordination_agg'].assign(Pattern=1, ActualCycleLength=0.0, ActualOffset=0.0)
    con = duckdb.connect()
    for name, frame in (('split_failures', frames['split_failures']), ('terminations', frames['terminations']),
                        ('coordination_agg', coord), ('has_data', frames['terminations'][['TimeStamp', 'DeviceId']]),
                        ('ped', frames['pedestrian'].assign(PedActuation=0))):
        con.register('f', frame)
        con.execute(f'CREATE TABLE "{name}" AS SELECT * FROM f')
        con.unregister('f')
    inputs = connection.load_inputs(con, REPORT_DAY, signals=SIGNALS,
                                    config={'historical_window_days': 21, ti.CONFIG_SWITCH: True})
    alerts = ti.build_insight_alerts(inputs['split_failures'], inputs['terminations'], REPORT_DAY, signals=SIGNALS,
                                     pedestrian=inputs['pedestrian'], coordination_agg=inputs['coordination_agg'])
    assert found(alerts, ti.MAXOUT_LOW) == [4]


def night_4(day, phase, hour, phases=(4,), veh=0, ped=0):
    """Phases at night (1:00-5:00): running to max on every green (24 an hour) with `veh` vehicles counted a bin."""
    b = light(day, phase, hour)
    if phase in phases and ti.NIGHT_FROM <= hour < ti.NIGHT_TO:
        b.update(gap=0, mx=6, veh=veh, ped=ped)
    return b


def test_maxing_out_at_night_needs_its_switch():
    assert found(run(night_4), ti.NIGHT_MAXOUT) == []
    alerts = run(night_4, night=True)
    assert found(alerts, ti.NIGHT_MAXOUT) == [4]
    detail = alerts.loc[alerts['Check'] == ti.NIGHT_MAXOUT, 'Detail'].iloc[0]
    assert detail == 'Maxed out on 100 % of greens 1:00-5:00 on 6 of 6 nights with 0.0 vehicles counted per green.'


def test_night_traffic_ped_recall_or_a_fault_is_not_maxing_out_at_night():
    assert found(run(lambda d, p, h: night_4(d, p, h, veh=12), night=True), ti.NIGHT_MAXOUT) == []      # 2 per green
    assert found(run(lambda d, p, h: night_4(d, p, h, ped=6), night=True), ti.NIGHT_MAXOUT) == []       # ped recall
    faults = pd.DataFrame({'DeviceId': [DEVICE] * 4, 'Phase': [4] * 4, 'Zone': ['advance'] * 4,
                           's': [d + pd.Timedelta(hours=2) for d in DAYS[:4]], 'e': [d + pd.Timedelta(hours=3) for d in DAYS[:4]]})
    faults = faults.astype({'s': 'datetime64[us]', 'e': 'datetime64[us]'})
    assert found(run(night_4, faults=faults, night=True), ti.NIGHT_MAXOUT) == []     # 2 nights left, 3 needed


def test_a_night_whose_detectors_counted_nothing_all_day_is_the_detectors():
    # phase 4's detector counts no vehicle all day on 4 of the 6 days (dead): those nights are a failed detector's, so
    # 2 nights with working detection are left, 3 needed; on 3 dead days 3 are left and it is told on those 3
    def dead_on(n):
        def rule(day, phase, hour):
            b = night_4(day, phase, hour)
            if phase == 4 and day in DAYS[:n]:
                b['veh'] = 0
            return b
        return rule
    assert found(run(dead_on(4), night=True), ti.NIGHT_MAXOUT) == []
    alerts = run(dead_on(3), night=True)
    assert found(alerts, ti.NIGHT_MAXOUT) == [4]
    assert alerts.loc[alerts['Check'] == ti.NIGHT_MAXOUT, 'DaysSeen'].iloc[0] == 3


def test_maxing_out_at_night_is_one_row_per_signal_and_draws():
    alerts = run(lambda d, p, h: night_4(d, p, h, phases=(4, 8)), night=True)
    rows = alerts[alerts['Check'] == ti.NIGHT_MAXOUT]
    assert len(rows) == 1 and rows['Detail'].iloc[0].startswith('Phases 4 and 8 maxed out on 100 % of greens')
    figures = ti.create_insight_plots(rows, SIGNALS, 5)
    assert [check for _, scope, check in figures if scope == 'All Regions'] == [ti.NIGHT_MAXOUT]
    table, total = ti.prepare_insight_table(rows, SIGNALS, 'Region 1', 5, ti.NIGHT_MAXOUT)
    assert total == 1 and list(table.columns) == ['Signal', 'Phase', 'Details']


def test_a_day_without_data_is_replaced_by_the_weekday_before_it():
    # No data on 11-17 and 11-18 and only 7:00 to 9:00 on 11-19: six weekdays with data run back to 11-09.
    days = ti.judged_days(REPORT_DAY, 10)
    gone = {pd.Timestamp('2026-11-17'), pd.Timestamp('2026-11-18')}
    data = tables(recall_4, days=[d for d in days if d not in gone])
    data = {name: t[(t['TimeStamp'].dt.normalize() != pd.Timestamp('2026-11-19')) | (t['TimeStamp'].dt.hour < 9)] for name, t in data.items()}

    def judge(**kw):
        return ti.build_insight_alerts(report_day=REPORT_DAY, signals=SIGNALS, detectors=DETECTORS, **data, **kw)
    row = judge().iloc[0]
    assert row['Check'] == ti.MAX_RECALL and row['DaysJudged'] == 6 and row['Detail'].endswith('12.0 hours a day on 6 of 6 weekdays.')
    assert json.loads(row['ChartData'])['days'] == ['2026-11-09', '2026-11-10', '2026-11-12', '2026-11-13', '2026-11-16', '2026-11-20']
    assert ti.judged_label(row, json.loads(row['ChartData'])).startswith('Weekdays Mon 11/9')
    old = judge(days_with_data=False).iloc[0]
    assert old['DaysJudged'] == 6 and 'on 4 of 6 weekdays' in old['Detail']


def test_the_number_of_days_judged_is_told_and_old_data_is_not():
    few = tables(recall_4, days=DAYS[:4])
    row = ti.build_insight_alerts(report_day=REPORT_DAY, signals=SIGNALS, detectors=DETECTORS, **few).iloc[0]
    assert row['DaysJudged'] == 4 and row['Detail'].endswith('on 4 of 4 weekdays.')
    # nothing from the signal on the last three weekdays: what it did before is not news
    silent = tables(recall_4, days=ti.judged_days(REPORT_DAY, 10)[3:])
    assert ti.build_insight_alerts(report_day=REPORT_DAY, signals=SIGNALS, detectors=DETECTORS, **silent).empty
