"""atspm's per-phase measures as inputs: roll-ups, the fault rule, the delay rise and trend checks, and the report unchanged
without them."""

import duckdb
import numpy as np
import pandas as pd
import pytest

from atspm_report import measure_inputs as mi
from atspm_report import measure_checks as mc
from atspm_report.statistical_analysis import alert, cusum

DETECTORS = pd.DataFrame([('A', 1, 4, 'Presence'), ('A', 2, 4, 'Advance'), ('A', 3, 2, 'Count')],
                         columns=['DeviceId', 'Detector', 'Phase', 'Function'])


def finding(detector, start, end, label='stuck on', confidence=0.9, kind='Vehicle'):
    return {'DeviceId': 'A', 'DetectorType': kind, 'Detector': detector, 'Start': pd.Timestamp(start),
            'End': pd.Timestamp(end), 'Label': label, 'Confidence': confidence}


# ---- measure_inputs ----------------------------------------------------------------------------------------------------

def test_fault_spans_name_the_zone_each_measure_comes_from():
    findings = pd.DataFrame([finding(1, '2026-11-12 08:00', '2026-11-12 09:00'), finding(2, '2026-11-12 10:00', '2026-11-12 11:00'),
                             finding(2, '2026-11-12 12:00', '2026-11-12 13:00', confidence=0.3),        # under the suspect limit
                             finding(1, '2026-11-12 14:00', '2026-11-12 15:00', label='lane closure'),  # not a fault
                             finding(3, '2026-11-12 16:00', '2026-11-12 17:00')])                       # no measure from it
    timeline = pd.DataFrame({'DeviceId': ['A', 'A'], 'StartTime': pd.to_datetime(['2026-11-12 18:00', '2026-11-12 19:00']),
                             'EndTime': pd.to_datetime(['2026-11-12 18:30', '2026-11-12 19:30']),
                             'EventClass': ['Stuck On', 'Green'], 'EventValue': [2, 4]})
    minutes = pd.DataFrame({'DeviceId': ['A', 'A'], 'DetectorType': ['Vehicle'] * 2, 'Detector': [1, 2],
                            'Date': pd.to_datetime(['2026-11-05', '2026-11-06']), 'BadMinutes': [30.0, 5.0], 'SuspectMinutes': [0.0, 0.0]})
    spans = mi.fault_spans(findings, DETECTORS, timeline, minutes).sort_values('s')
    assert list(zip(spans['Zone'], spans['s'].dt.strftime('%m-%d %H:%M'))) == [
        (mi.STOP_BAR, '11-05 00:00'), (mi.STOP_BAR, '11-12 08:00'), (mi.ADVANCE, '11-12 10:00'), (mi.ADVANCE, '11-12 18:00')]
    assert mi.fault_spans(findings, None).empty


def test_delay_per_vehicle_joins_the_bins_before_summing():
    ts = pd.date_range('2026-11-12 08:00', periods=4, freq='15min')
    aog = pd.DataFrame({'TimeStamp': ts, 'DeviceId': 'A', 'Phase': 4, 'Total_Actuations': [10, 10, 10, 50], 'Percent_AOG': 0.5})
    # approach_delay ends a bin earlier: the last bin's 50 vehicles are not counted against delay it does not have.
    ad = pd.DataFrame({'TimeStamp': ts[:3], 'DeviceId': 'A', 'Phase': 4, 'Delay_Seconds': 100.0, 'Queued_Delay_Seconds': 20.0})
    h = mi.hourly_delay(ad, aog, '2026-11-12', '2026-11-13')
    assert h['dsum'].iloc[0] / h['veh'].iloc[0] == pytest.approx(12.0) and h['bins'].iloc[0] == 3
    con = duckdb.connect()
    r = mi.hourly_delay(con.from_df(ad), con.from_df(aog), '2026-11-12', '2026-11-13', devices=['A'])
    assert r[['veh', 'dsum']].values.tolist() == h[['veh', 'dsum']].values.tolist()
    assert mi.hourly_delay(None, aog, '2026-11-12', '2026-11-13').empty


def test_delay_comes_from_the_queue_model_when_approach_delay_has_it():
    ts = pd.date_range('2026-11-12 08:00', periods=3, freq='15min')
    aog = pd.DataFrame({'TimeStamp': ts, 'DeviceId': 'A', 'Phase': 4, 'Total_Actuations': 10, 'Percent_AOG': 0.5})
    ad = pd.DataFrame({'TimeStamp': ts, 'DeviceId': 'A', 'Phase': 4, 'Delay_Seconds': 100.0, 'Queued_Delay_Seconds': 20.0})
    # Without the column: measured plus queued, 120 s a bin.
    assert mi.hourly_delay(ad, aog, '2026-11-12', '2026-11-13')['dsum'].iloc[0] == pytest.approx(360.0)
    # With it: the Queue Model's delay is the whole delay, not added to the other two; a NULL row (a day before the
    # Queue Model was on) takes measured plus queued.
    queued = ad.assign(Queue_Delay_Seconds=[300.0, 250.0, None])
    expected = 300.0 + 250.0 + 120.0
    assert mi.hourly_delay(queued, aog, '2026-11-12', '2026-11-13')['dsum'].iloc[0] == pytest.approx(expected)
    con = duckdb.connect()
    same = mi.hourly_delay(con.from_df(queued), con.from_df(aog), '2026-11-12', '2026-11-13', devices=['A'])
    assert same['dsum'].iloc[0] == pytest.approx(expected)
    other = duckdb.connect()   # relations of two connections are read and joined here
    apart = mi.hourly_delay(con.from_df(queued), other.from_df(aog), '2026-11-12', '2026-11-13', devices=['A'])
    assert apart['dsum'].iloc[0] == pytest.approx(expected)
    # The generator's DeviceId cast keeps the column on a relation.
    from atspm_report.generator import _normalize_deviceid
    assert mi.has_queue_delay(_normalize_deviceid(con.from_df(queued)))
    assert not mi.has_queue_delay(_normalize_deviceid(con.from_df(ad))) and not mi.has_queue_delay(None)


def test_platoon_ratio_is_summed_then_divided_once():
    ts = pd.date_range('2026-11-12 08:00', periods=2, freq='15min')
    pr = pd.DataFrame({'TimeStamp': ts, 'DeviceId': 'A', 'Phase': 2, 'Total_Actuations': [100, 10],
                       'Green_Actuations': [80, 1], 'Green_Seconds': [450.0, 90.0]})
    h = mi.hourly_platoon(pr, '2026-11-12', '2026-11-13').iloc[0]
    assert h.gre / h.arr / (h.gs / (h.bins * 900)) == pytest.approx((81 / 110) / (540 / 1800))


def test_unmasked_drops_hours_their_zone_faulted_in():
    hours = pd.DataFrame({'DeviceId': 'A', 'Phase': 4, 'hr': pd.date_range('2026-11-12 08:00', periods=3, freq='h')})
    faults = mi.fault_spans(pd.DataFrame([finding(2, '2026-11-12 09:10', '2026-11-12 09:20')]), DETECTORS)
    assert mi.unmasked(hours, faults, mi.ADVANCE)['hr'].dt.hour.tolist() == [8, 10]
    assert len(mi.unmasked(hours, faults, mi.STOP_BAR)) == 3


def test_holidays_and_day_kinds():
    days = mi.holidays('2026-11-01', '2026-12-31')
    assert [str(d) for d in days] == ['2026-11-11', '2026-11-26', '2026-11-27', '2026-12-25']
    assert mi.day_kind('2026-11-14') == 'Saturdays' and mi.day_kind('2026-11-13') == 'Weekdays'


# ---- sudden rise in delay per vehicle ----------------------------------------------------------------------------------

def rises_of_the_day(*args, **kwargs):
    """delay_rise_alerts judging the day's own rises, without waiting for the next day to confirm them."""
    return mc.delay_rise_alerts(*args, confirm=False, **kwargs)


def delay_tables(report_day='2026-11-20', rise_hours=range(8, 14), usual=10.0, risen=25.0, vehicles=20, days=None,
                 pr_fall=False):
    """15-minute arrival_on_green, approach_delay and platoon_ratio of signal A phase 4 on the weekdays before report_day
    and on it; on the report day delay per vehicle is `risen` in rise_hours."""
    report = pd.Timestamp(report_day)
    days = days or [d for d in pd.date_range(report - pd.Timedelta(days=14), report) if d.day_of_week < 5]
    rows = []
    for day in days:
        for ts in pd.date_range(day, periods=96, freq='15min'):
            up = day == report and ts.hour in rise_hours
            jitter = 0.3 * np.sin(day.day + ts.hour)
            rows.append((ts, (risen if up else usual + jitter), 0.3 if up and pr_fall else 0.6))
    ts, per, aog = zip(*rows)
    base = pd.DataFrame({'TimeStamp': ts, 'DeviceId': 'A', 'Phase': 4, 'Total_Actuations': vehicles})
    ad = base.drop(columns='Total_Actuations').assign(Delay_Seconds=[vehicles * p for p in per], Queued_Delay_Seconds=0.0)
    aog_t = base.assign(Percent_AOG=aog)
    pr = base.assign(Green_Actuations=[round(vehicles * a) for a in aog], Green_Seconds=270.0)
    return ad, aog_t, pr


def test_a_sudden_rise_in_delay_alerts_and_tells_the_platoon_ratio_when_it_fell_too():
    ad, aog, pr = delay_tables(report_day='2026-12-07', pr_fall=True)
    coordinated = coordination('2026-11-20', 18)
    alerts = rises_of_the_day(ad, aog, '2026-12-07', platoon_ratio=pr, coordination=coordinated)
    assert len(alerts) == 1
    row = alerts.iloc[0]
    assert row.Phase == 4 and row.Hours == list(range(8, 14))
    assert row.Text.startswith('Delay per vehicle on phase 4 rose to 25 s from 10 s in the same hours of the last 5 weekdays '
                               '(6 hours: 8:00-14:00).')
    assert 'Platoon ratio fell too, from' in row.Text and 'Arrivals on green' not in row.Text
    # Platoon ratio is told only from coordinated hours, and never against days before atspm's change of 2026-11-16.
    free = coordination('2026-11-20', 18, pattern=254)
    assert 'Platoon ratio fell' not in rises_of_the_day(ad, aog, '2026-12-07', platoon_ratio=pr, coordination=free).iloc[0].Text
    ad, aog, pr = delay_tables(pr_fall=True)
    early = rises_of_the_day(ad, aog, '2026-11-20', platoon_ratio=pr, coordination=coordination('2026-11-01', 21))
    assert len(early) == 1 and 'Arrivals on green' not in early.iloc[0].Text


def test_no_supporting_words_when_arrivals_on_green_held():
    ad, aog, pr = delay_tables()
    assert 'Arrivals on green' not in rises_of_the_day(ad, aog, '2026-11-20', platoon_ratio=pr).iloc[0].Text


def test_too_few_hours_small_rises_and_quiet_approaches_do_not_alert():
    assert rises_of_the_day(*delay_tables(rise_hours=range(8, 11))[:2], '2026-11-20').empty
    assert rises_of_the_day(*delay_tables(risen=14.0)[:2], '2026-11-20').empty      # under 5 s
    assert rises_of_the_day(*delay_tables(vehicles=5)[:2], '2026-11-20').empty      # 20 an hour


def test_needs_three_earlier_days_of_the_kind_and_skips_holidays():
    few = [pd.Timestamp(d) for d in ('2026-11-17', '2026-11-18', '2026-11-20')]
    assert rises_of_the_day(*delay_tables(days=few)[:2], '2026-11-20').empty
    # Veterans Day is left out of the earlier days: 11-12 has only 11-09 and 11-10 before it.
    early = [pd.Timestamp(d) for d in ('2026-11-09', '2026-11-10', '2026-11-11', '2026-11-12')]
    assert rises_of_the_day(*delay_tables('2026-11-12', days=early)[:2], '2026-11-12').empty
    # No check on a holiday.
    assert rises_of_the_day(*delay_tables('2026-11-26')[:2], '2026-11-26').empty


def test_faulting_advance_zones_are_neither_flagged_hours_nor_baseline():
    ad, aog, pr = delay_tables()
    faults = mi.fault_spans(pd.DataFrame([finding(2, '2026-11-20 08:00', '2026-11-20 11:00')]), DETECTORS)
    assert rises_of_the_day(ad, aog, '2026-11-20', faults).empty     # three hours left: under four
    stop_bar = mi.fault_spans(pd.DataFrame([finding(1, '2026-11-20 08:00', '2026-11-20 11:00')]), DETECTORS)
    assert len(rises_of_the_day(ad, aog, '2026-11-20', stop_bar)) == 1
    # The earlier days' hours faulting too leaves too few baseline days.
    whole = pd.DataFrame([finding(2, f'2026-11-{d} 00:00', f'2026-11-{d} 23:59') for d in ('13', '16', '17')])
    assert rises_of_the_day(ad, aog, '2026-11-20', mi.fault_spans(whole, DETECTORS)).empty


def test_delay_rise_without_its_tables_is_empty():
    assert rises_of_the_day(None, None, '2026-11-20').empty
    assert rises_of_the_day(delay_tables()[0], None, '2026-11-20').empty


def plans(report_day='2026-11-20', report_plan=5, usual_plan=4):
    """coordination_agg of signal A: usual_plan every day, report_plan on the report day."""
    stamps = pd.date_range(pd.Timestamp(report_day) - pd.Timedelta(days=14), pd.Timestamp(report_day) + pd.Timedelta(hours=23, minutes=45),
                           freq='15min')
    return pd.DataFrame({'TimeStamp': stamps, 'DeviceId': 'A',
                         'Pattern': np.where(stamps >= pd.Timestamp(report_day), report_plan, usual_plan)})


def test_earlier_hours_count_only_when_they_ran_the_same_plan():
    ad, aog, pr = delay_tables()
    assert rises_of_the_day(ad, aog, '2026-11-20', platoon_ratio=pr, coordination=plans()).empty
    assert len(rises_of_the_day(ad, aog, '2026-11-20', platoon_ratio=pr, coordination=plans(report_plan=4))) == 1
    # No Pattern column: every earlier hour counts.
    no_plan = plans().drop(columns='Pattern')
    assert len(rises_of_the_day(ad, aog, '2026-11-20', platoon_ratio=pr, coordination=no_plan)) == 1


def test_a_phase_barely_served_on_the_earlier_days_is_not_judged():
    ad, aog, pr = delay_tables()
    earlier = pr['TimeStamp'] < pd.Timestamp('2026-11-20')
    pr.loc[earlier, 'Green_Seconds'] = 1.0          # 4 s of green an hour
    assert rises_of_the_day(ad, aog, '2026-11-20', platoon_ratio=pr).empty
    pr.loc[earlier, 'Green_Seconds'] = 15.0         # 60 s an hour
    assert len(rises_of_the_day(ad, aog, '2026-11-20', platoon_ratio=pr)) == 1


def test_a_fault_on_another_phase_is_told_not_left_out():
    ad, aog, pr = delay_tables()
    other = pd.DataFrame([('A', 5, 8, 'Presence')], columns=DETECTORS.columns)
    faults = mi.fault_spans(pd.DataFrame([finding(5, '2026-11-20 09:00', '2026-11-20 10:00')]),
                            pd.concat([DETECTORS, other], ignore_index=True))
    row = rises_of_the_day(ad, aog, '2026-11-20', faults, platoon_ratio=pr).iloc[0]
    assert row.Text.endswith('A detector of phase 8 had a known fault in some of these hours, which can change how this '
                             'phase is served.')
    assert 'known fault' not in rises_of_the_day(ad, aog, '2026-11-20', platoon_ratio=pr).iloc[0].Text
    # A few minutes of faults on the other phase are not told.
    brief = mi.fault_spans(pd.DataFrame([finding(5, '2026-11-20 09:00', '2026-11-20 09:10')]),
                           pd.concat([DETECTORS, other], ignore_index=True))
    assert 'known fault' not in rises_of_the_day(ad, aog, '2026-11-20', brief, platoon_ratio=pr).iloc[0].Text


def test_earlier_days_since_the_last_report_are_judged_and_named():
    ad, aog, pr = delay_tables()                     # the rise is on Friday 11-20
    # A Monday run judges Friday to Sunday; the alert names its day.
    alerts = rises_of_the_day(ad, aog, '2026-11-22', platoon_ratio=pr, check_days=3)
    assert len(alerts) == 1 and alerts.iloc[0].Date == pd.Timestamp('2026-11-20')
    assert alerts.iloc[0].Text.startswith('On Fri 11/20: Delay per vehicle on phase 4 rose')
    assert rises_of_the_day(ad, aog, '2026-11-22', platoon_ratio=pr).empty
    assert mc.judged_days('2026-11-22', 3) == list(pd.date_range('2026-11-20', '2026-11-22'))


# ---- trends ------------------------------------------------------------------------------------------------------------

def split_table(days=21, last=0.70, usual=0.10, cycles=100, wobble=0.01, night=0.0, end='2026-12-10', last_days=1,
                climb=0.0):
    """split_failures of A phase 4: `usual` of cycles failing (a little day to day spread), `last` on the last last_days
    days (from 6 h); climb adds that much a day from the first day on (from 6 h)."""
    rows = []
    stamps = pd.date_range(pd.Timestamp(end) - pd.Timedelta(days=days - 1), periods=days * 96, freq='15min')
    for ts in stamps:
        day = (ts.normalize() - stamps[0].normalize()).days
        share = usual + (climb * day if ts.hour >= 6 else 0) + wobble * ((day * 7) % 5 - 2)
        share = last if day >= days - last_days and ts.hour >= 6 else share
        share = night if ts.hour < 5 and night else share
        rows.append((ts, 'A', 4, round(share * cycles), cycles))
    return pd.DataFrame(rows, columns=['TimeStamp', 'DeviceId', 'Phase', 'Split_Failure', 'Cycles'])


def coordination(start='2026-11-20', days=21, pattern=1, cycle=100):
    """coordination_agg of signal A: one plan and cycle length every 15 minutes, coordinated on phase 4."""
    stamps = pd.date_range(start, periods=days * 96, freq='15min')
    return pd.DataFrame({'TimeStamp': stamps, 'DeviceId': 'A', 'Pattern': pattern, 'CycleLength': cycle, 'CoordPhases': '4'})


COORDINATED = coordination()
SPLIT_JUMP = {'jump': 0.20}   # the one-day rule, off by default since 11-30
PLATOON_JUMP = {'jump': 0.4}


def test_rising_split_failures_alert_with_enough_history():
    alerts = mc.trend_alerts(mc.SPLIT_FAIL_TREND, split_table(), '2026-12-10', thresholds=SPLIT_JUMP)
    assert len(alerts) == 1 and alerts.iloc[0].Text == 'Phase 4 left a queue on 55 % of cycles, against 10 % on the 10 weekdays before.'


def test_trends_quietly_do_nothing_without_enough_earlier_days_of_the_kind():
    # 16 days to Thursday 12-10 hold 10 weekdays (Thanksgiving and the day after left out): 3 recent, 7 earlier, under 8.
    assert mc.trend_alerts(mc.SPLIT_FAIL_TREND, split_table(days=16, last_days=3), '2026-12-10').empty
    assert len(mc.trend_alerts(mc.SPLIT_FAIL_TREND, split_table(days=17, last_days=3), '2026-12-10')) == 1
    assert mc.trend_alerts(mc.SPLIT_FAIL_TREND, None, '2026-12-10').empty


def test_a_one_day_rise_needs_the_jump_but_a_few_days_need_only_the_rise():
    # One day 12 points up: under the one-day jump of 20.
    assert mc.trend_alerts(mc.SPLIT_FAIL_TREND, split_table(last=0.25, wobble=0), '2026-12-10', thresholds=SPLIT_JUMP).empty
    # The same 12 points held for the last three weekdays: flagged, told over the recent days.
    three = mc.trend_alerts(mc.SPLIT_FAIL_TREND, split_table(last=0.25, wobble=0, last_days=3), '2026-12-10')
    assert len(three) == 1 and 'over its last 3 weekdays' in three.iloc[0].Text
    # Six points held for three days: under the rise.
    assert mc.trend_alerts(mc.SPLIT_FAIL_TREND, split_table(last=0.17, wobble=0, last_days=3), '2026-12-10').empty


def test_a_steady_climb_is_flagged_and_a_bad_day_does_not_echo():
    climb = mc.trend_alerts(mc.SPLIT_FAIL_TREND, split_table(last=0.0, last_days=0, usual=0.05, climb=0.015), '2026-12-10')
    assert len(climb) == 1
    # A one-day jump two days ago is in the recent average but the day judged is back to normal.
    table = split_table(end='2026-12-10')
    table = table[table['TimeStamp'] < '2026-12-09']
    later = split_table(days=2, last=0.10, wobble=0, end='2026-12-10')
    assert mc.trend_alerts(mc.SPLIT_FAIL_TREND, pd.concat([table, later]), '2026-12-10', thresholds=SPLIT_JUMP).empty


def test_weekdays_are_judged_against_weekdays_only():
    # Weekends always fail more: no alert on a weekday, and a weekend day judged against weekend days only.
    table = split_table(days=28, last=0.10, wobble=0)
    weekend = table['TimeStamp'].dt.day_of_week >= 5
    table.loc[weekend, 'Split_Failure'] = 60
    assert mc.trend_alerts(mc.SPLIT_FAIL_TREND, table, '2026-12-10').empty
    assert mc.trend_alerts(mc.SPLIT_FAIL_TREND, table, '2026-12-06', history_days=28).empty


def test_split_failure_trend_leaves_out_overnight_failing_zones_and_faults():
    assert mc.trend_alerts(mc.SPLIT_FAIL_TREND, split_table(night=0.9, last_days=3), '2026-12-10').empty
    faults = mi.fault_spans(pd.DataFrame([finding(1, '2026-12-10 12:00', '2026-12-10 12:30')]), DETECTORS)
    assert mc.trend_alerts(mc.SPLIT_FAIL_TREND, split_table(last_days=3), '2026-12-10', faults).empty
    advance = mi.fault_spans(pd.DataFrame([finding(2, '2026-12-10 12:00', '2026-12-10 12:30')]), DETECTORS)
    assert len(mc.trend_alerts(mc.SPLIT_FAIL_TREND, split_table(last_days=3), '2026-12-10', advance)) == 1


def test_falling_platoon_ratio_alerts():
    days = 21
    stamps = pd.date_range('2026-11-20', periods=days * 96, freq='15min')
    last = stamps >= pd.Timestamp('2026-12-10')
    wobble = 0.02 * ((stamps.day * 7) % 5 - 2)
    green = np.where(last, 0.25, 0.6 + wobble) * 40
    pr = pd.DataFrame({'TimeStamp': stamps, 'DeviceId': 'A', 'Phase': 4, 'Total_Actuations': 40,
                       'Green_Actuations': green, 'Green_Seconds': 450.0})
    alerts = mc.trend_alerts(mc.PLATOON_TREND, pr, '2026-12-10', thresholds=PLATOON_JUMP, coordination=COORDINATED)
    assert len(alerts) == 1 and alerts.iloc[0].Text.startswith('Phase 4 platoon ratio fell to 0.50')
    assert mc.trend_alerts(mc.PLATOON_TREND, pr[pr['TimeStamp'] >= '2026-11-25'], '2026-12-10', thresholds=PLATOON_JUMP, coordination=COORDINATED).empty
    # By default a one-day fall is not told.
    assert mc.trend_alerts(mc.PLATOON_TREND, pr, '2026-12-10', coordination=COORDINATED).empty


def test_the_max_out_method_is_unchanged_for_max_outs():
    days = pd.date_range('2026-11-01', periods=21)
    t = pd.DataFrame({'DeviceId': 'A', 'Phase': 2, 'Date': days, 'Percent MaxOut': [0.05] * 20 + [0.6], 'Services': 100})
    flagged = alert(cusum(t, k_value=1))
    assert flagged['Alert'].iloc[-1] == 1 and 'CUSUM_Percent MaxOut' in flagged.columns


def test_falling_platoon_ratio_leaves_out_faulting_advance_zones_and_needs_the_report_day():
    stamps = pd.date_range('2026-11-20', periods=21 * 96, freq='15min')
    last = stamps >= pd.Timestamp('2026-12-10')
    green = np.where(last, 0.25, 0.6 + 0.02 * ((stamps.day * 7) % 5 - 2)) * 40
    pr = pd.DataFrame({'TimeStamp': stamps, 'DeviceId': 'A', 'Phase': 4, 'Total_Actuations': 40,
                       'Green_Actuations': green, 'Green_Seconds': 450.0})
    advance = mi.fault_spans(pd.DataFrame([finding(2, '2026-12-10 12:00', '2026-12-10 12:30')]), DETECTORS)
    assert mc.trend_alerts(mc.PLATOON_TREND, pr, '2026-12-10', advance, thresholds=PLATOON_JUMP, coordination=COORDINATED).empty
    stop_bar = mi.fault_spans(pd.DataFrame([finding(1, '2026-12-10 12:00', '2026-12-10 12:30')]), DETECTORS)
    assert len(mc.trend_alerts(mc.PLATOON_TREND, pr, '2026-12-10', stop_bar, thresholds=PLATOON_JUMP, coordination=COORDINATED)) == 1
    # A report day after the fall: no alert dated an earlier day, unless that day is judged too.
    assert mc.trend_alerts(mc.PLATOON_TREND, pr, '2026-12-11', thresholds=PLATOON_JUMP, coordination=COORDINATED).empty
    assert mc.trend_alerts(mc.PLATOON_TREND, pr, '2026-12-11', check_days=2,
                           thresholds=PLATOON_JUMP, coordination=COORDINATED).iloc[0].Text.startswith('On Thu 12/10: Phase 4')


def test_delay_rise_numbers_are_sums_divided_once():
    ad, aog, pr = delay_tables(pr_fall=True)
    busy = ad['TimeStamp'].dt.hour == 8
    # One flagged hour twice as busy: the told delay is weighted by its vehicles, not an average of the hours.
    ad.loc[busy, 'Delay_Seconds'] *= 2
    aog.loc[busy, 'Total_Actuations'] *= 2
    pr.loc[busy, ['Total_Actuations', 'Green_Actuations']] *= 2
    row = rises_of_the_day(ad, aog, '2026-11-20', platoon_ratio=pr).iloc[0]
    report = (ad['TimeStamp'] >= '2026-11-20') & ad['TimeStamp'].dt.hour.isin(row.Hours)
    assert row.Value == pytest.approx(ad.loc[report, 'Delay_Seconds'].sum() / aog.loc[report, 'Total_Actuations'].sum())


def test_a_one_day_rise_in_split_failures_is_not_told_by_default():
    assert mc.trend_alerts(mc.SPLIT_FAIL_TREND, split_table(), '2026-12-10').empty           # 70 % on one day only
    lasting = mc.trend_alerts(mc.SPLIT_FAIL_TREND, split_table(last_days=3), '2026-12-10')
    assert len(lasting) == 1 and 'over its last 3 weekdays' in lasting.iloc[0].Text


def two_day_delay_tables(second=25.0):
    """delay_tables with the rise on Thu 11-19 and delay per vehicle `second` in the same hours on Fri 11-20."""
    days = [d for d in pd.date_range('2026-11-05', '2026-11-20') if d.day_of_week < 5]
    ad, aog, pr = delay_tables('2026-11-19', days=days)
    friday = (ad['TimeStamp'] >= '2026-11-20') & ad['TimeStamp'].dt.hour.isin(range(8, 14))
    ad.loc[friday, 'Delay_Seconds'] = second * 20
    return ad, aog, pr


def test_a_delay_rise_alerts_once_the_next_day_of_the_kind_still_has_it():
    ad, aog, pr = two_day_delay_tables()
    # The rise on Thursday alone: judged on Thursday it is not told yet.
    assert mc.delay_rise_alerts(ad, aog, '2026-11-19', platoon_ratio=pr).empty
    alerts = mc.delay_rise_alerts(ad, aog, '2026-11-20', platoon_ratio=pr)
    assert len(alerts) == 1
    row = alerts.iloc[0]
    assert row.Date == pd.Timestamp('2026-11-20') and row.Hours == list(range(8, 14)) and row.Value == pytest.approx(25.0)
    assert row.Text.startswith('Delay per vehicle on phase 4 rose to 25 s from 10 s in the same hours of the last 5 weekdays '
                               '(6 hours: 8:00-14:00) on Thu 11/19, and was still 25 s in those hours on Fri 11/20.')


def test_a_delay_rise_gone_the_next_day_is_not_told():
    ad, aog, pr = two_day_delay_tables(second=10.0)
    assert mc.delay_rise_alerts(ad, aog, '2026-11-20', platoon_ratio=pr).empty
    # Still up, but under 5 s over the usual: not told either.
    assert mc.delay_rise_alerts(*two_day_delay_tables(second=14.0)[:2], '2026-11-20').empty
    # The next day's hours faulting on the advance zone: nothing left to confirm with.
    ad, aog, pr = two_day_delay_tables()
    faults = mi.fault_spans(pd.DataFrame([finding(2, '2026-11-20 00:00', '2026-11-20 23:59')]), DETECTORS)
    assert mc.delay_rise_alerts(ad, aog, '2026-11-20', faults, platoon_ratio=pr).empty


def test_a_monday_confirms_the_friday_before():
    days = [d for d in pd.date_range('2026-11-05', '2026-11-23') if d.day_of_week < 5]
    ad, aog, pr = delay_tables('2026-11-20', days=days)
    monday = (ad['TimeStamp'] >= '2026-11-23') & ad['TimeStamp'].dt.hour.isin(range(8, 14))
    ad.loc[monday, 'Delay_Seconds'] = 25.0 * 20
    alerts = mc.delay_rise_alerts(ad, aog, '2026-11-23', platoon_ratio=pr)
    assert len(alerts) == 1 and 'on Fri 11/20, and was still 25 s in those hours on Mon 11/23.' in alerts.iloc[0].Text


def platoon_fall(start='2026-11-20', days=21, fall='2026-12-10'):
    stamps = pd.date_range(start, periods=days * 96, freq='15min')
    green = np.where(stamps >= pd.Timestamp(fall), 0.25, 0.6 + 0.02 * ((stamps.day * 7) % 5 - 2)) * 40
    return pd.DataFrame({'TimeStamp': stamps, 'DeviceId': 'A', 'Phase': 4, 'Total_Actuations': 40,
                         'Green_Actuations': green, 'Green_Seconds': 450.0})


def test_platoon_ratio_is_judged_in_coordinated_hours_only():
    pr = platoon_fall()
    assert len(mc.trend_alerts(mc.PLATOON_TREND, pr, '2026-12-10', thresholds=PLATOON_JUMP, coordination=COORDINATED)) == 1
    # without coordination, free (254 or cycle length 0) or flash (255): nothing is judged
    assert mc.trend_alerts(mc.PLATOON_TREND, pr, '2026-12-10', thresholds=PLATOON_JUMP).empty
    for free in (coordination(pattern=254), coordination(cycle=0), coordination(pattern=255)):
        assert mc.trend_alerts(mc.PLATOON_TREND, pr, '2026-12-10', thresholds=PLATOON_JUMP, coordination=free).empty
    # the fall day free: the day has no coordinated hours, so no alert
    mixed = COORDINATED.assign(Pattern=np.where(COORDINATED['TimeStamp'] >= pd.Timestamp('2026-12-10'), 254, 1))
    assert mc.trend_alerts(mc.PLATOON_TREND, pr, '2026-12-10', thresholds=PLATOON_JUMP, coordination=mixed).empty


def test_platoon_ratio_before_atspms_change_on_11_16_is_not_used():
    # a history from 11-01: only 11-16 on counts, too few earlier weekdays to judge 11-20
    pr = platoon_fall(start='2026-11-01', days=20, fall='2026-11-20')
    coordinated = coordination(start='2026-11-01', days=20)
    assert mc.trend_alerts(mc.PLATOON_TREND, pr, '2026-11-20', thresholds=PLATOON_JUMP, coordination=coordinated).empty
    later = pd.Timedelta(days=19)
    assert len(mc.trend_alerts(mc.PLATOON_TREND, pr.assign(TimeStamp=pr['TimeStamp'] + later), '2026-12-09',
                               thresholds=PLATOON_JUMP,
                               coordination=coordinated.assign(TimeStamp=coordinated['TimeStamp'] + later))) == 1


def split_step(step_day='2026-11-18', end='2026-11-27', start='2026-11-04', usual=0.10, after=0.30, revert_day=None):
    """split_failures of A phase 4: usual of cycles failing (a little day to day spread), after from step_day (to
    revert_day) from 6 h."""
    stamps = pd.date_range(start, pd.Timestamp(end) + pd.Timedelta(hours=23, minutes=45), freq='15min')
    day = (stamps.normalize() - stamps[0].normalize()).days
    share = usual + 0.01 * ((day * 7) % 5 - 2)
    stepped = ((stamps >= pd.Timestamp(step_day)) & (stamps < pd.Timestamp(revert_day or '2100-01-01'))
               & (stamps.hour >= 6))   # not at night: a zone failing overnight is left out
    share = np.where(stepped, after + 0.01 * ((day * 3) % 5 - 2), share)
    return pd.DataFrame({'TimeStamp': stamps, 'DeviceId': 'A', 'Phase': 4, 'Split_Failure': np.round(share * 100),
                         'Cycles': 100})


def test_a_lasting_step_in_split_failures_is_told_nine_days_later():
    sf = split_step()
    alerts = mc.split_failure_change_alerts(sf, '2026-11-27')
    assert len(alerts) == 1
    row = alerts.iloc[0]
    assert row.Date == pd.Timestamp('2026-11-27') and round(row.Value, 2) == 0.25 and round(row.Usual, 2) == 0.10
    assert row.Text == ('Phase 4 has left a queue on 25 % of cycles since Wed 11/18, against 10 % in the week before, '
                        'and it held for the week after.')
    # told once: not a day earlier or later
    assert mc.split_failure_change_alerts(sf[sf['TimeStamp'] < '2026-11-27'], '2026-11-26').empty
    assert mc.split_failure_change_alerts(split_step(end='2026-11-28'), '2026-11-28').empty
    # a run that judges several days names the day
    assert mc.split_failure_change_alerts(split_step(end='2026-11-28'), '2026-11-28', check_days=2).iloc[0].Text.startswith(
        'On Fri 11/27: Phase 4')


def test_one_bad_day_a_bump_that_goes_away_and_a_small_step_are_not_told():
    one_day = split_step(revert_day='2026-11-19')
    assert mc.split_failure_change_alerts(one_day, '2026-11-27').empty
    for step in ('2026-11-16', '2026-11-17', '2026-11-18', '2026-11-19'):
        bump = split_step(step_day=step, revert_day=pd.Timestamp(step) + pd.Timedelta(days=4))
        for day in pd.date_range('2026-11-25', '2026-11-28'):
            assert mc.split_failure_change_alerts(bump[bump['TimeStamp'] < day + pd.Timedelta(days=1)], day).empty
    assert mc.split_failure_change_alerts(split_step(after=0.17), '2026-11-27').empty


def test_split_failure_change_leaves_out_faulted_hours_and_keeps_the_rest():
    sf = split_step()
    # a stop-bar fault each afternoon after the step: those hours go, the rest still show the step
    afternoons = pd.DataFrame([finding(1, f'2026-11-{d} 12:00', f'2026-11-{d} 16:00') for d in range(18, 28)])
    assert len(mc.split_failure_change_alerts(sf, '2026-11-27', mi.fault_spans(afternoons, DETECTORS))) == 1
    # faulted most of each day after the step: those days do not count, too few are left to judge
    whole = pd.DataFrame([finding(1, f'2026-11-{d} 01:00', f'2026-11-{d} 23:00') for d in range(18, 28)])
    assert mc.split_failure_change_alerts(sf, '2026-11-27', mi.fault_spans(whole, DETECTORS)).empty
    # an advance zone's fault does not touch split failures
    advance = pd.DataFrame([finding(2, f'2026-11-{d} 01:00', f'2026-11-{d} 23:00') for d in range(18, 28)])
    assert len(mc.split_failure_change_alerts(sf, '2026-11-27', mi.fault_spans(advance, DETECTORS))) == 1


def test_split_failure_change_without_its_table_is_empty():
    assert mc.split_failure_change_alerts(None, '2026-11-27').empty
    assert mc.split_failure_change_alerts(split_step(), None).empty


def test_one_big_day_in_a_noisy_phase_is_not_a_step():
    # a phase's daily split failures in % as the check saw them (04007 phase 5, 11-09 to 11-29, the other days left
    # out for faults): one 54 % day lifts the week after's average 10 points over the week before's, not its middle day
    shares = {9: 20.1, 10: 14.1, 12: 0.8, 16: 9.4, 17: 1.3, 18: 3.4, 19: 0.5, 20: 0.4, 21: 54.3, 23: 1.6, 24: 8.3, 25: 1.1,
              28: 3.0, 29: 24.2}
    stamps = pd.date_range('2026-11-09', '2026-11-29 23:45', freq='15min')
    stamps = stamps[stamps.day.isin(list(shares))]
    share = stamps.day.map(shares).to_numpy(float) / 100 * 24 / 19     # from 5 h, so the day's share is as above
    sf = pd.DataFrame({'TimeStamp': stamps, 'DeviceId': 'A', 'Phase': 5,
                       'Split_Failure': np.where(stamps.hour >= 5, np.round(share * 1000), 0), 'Cycles': 1000})
    assert mc.split_failure_change_alerts(sf, '2026-11-29', check_days=7).empty


def test_every_measure_check_is_listed_with_its_title():
    assert mc.MEASURE_ALERT_TYPES == [mc.LONG_WAIT, mc.DELAY_RISE, mc.DELAY_CHANGE, mc.SPLIT_FAIL_CHANGE, mc.SPLIT_FAIL_TREND,
                                      mc.PLATOON_CHANGE, mc.PLATOON_TREND]
    assert set(mc.SECTION_TITLES) == set(mc.MEASURE_ALERT_TYPES)


def delay_step(step_day='2026-11-18', end='2026-11-27', start='2026-11-04', usual=8.0, after=30.0, hours=range(19, 24),
               revert_day=None, vehicles=40):
    """15-minute approach_delay and arrival_on_green of A phase 4: delay per vehicle `usual` (a little day to day spread),
    `after` in `hours` from step_day (to revert_day)."""
    stamps = pd.date_range(start, pd.Timestamp(end) + pd.Timedelta(hours=23, minutes=45), freq='15min')
    day = (stamps.normalize() - stamps[0].normalize()).days
    per = usual + 0.5 * ((day * 7) % 5 - 2)
    stepped = ((stamps >= pd.Timestamp(step_day)) & (stamps < pd.Timestamp(revert_day or '2100-01-01'))
               & stamps.hour.isin(list(hours)))
    per = np.where(stepped, after + 0.5 * ((day * 3) % 5 - 2), per)
    base = pd.DataFrame({'TimeStamp': stamps, 'DeviceId': 'A', 'Phase': 4})
    return (base.assign(Delay_Seconds=per * vehicles, Queued_Delay_Seconds=0.0),
            base.assign(Total_Actuations=vehicles, Percent_AOG=0.5))


def test_a_lasting_rise_in_delay_is_told_with_its_hours_nine_days_later():
    ad, aog = delay_step()
    alerts = mc.delay_change_alerts(ad, aog, '2026-11-27')
    assert len(alerts) == 1
    row = alerts.iloc[0]
    assert row.Date == pd.Timestamp('2026-11-27') and row.Hours == list(range(19, 24))
    assert row.Text == ('Delay per vehicle on phase 4 has been 30 s from 19:00 to 24:00 since Wed 11/18, against 8 s in the '
                        'week before, and it held for the week after.')
    cut = lambda t, day: t[t['TimeStamp'] < pd.Timestamp(day) + pd.Timedelta(days=1)]
    assert mc.delay_change_alerts(cut(ad, '2026-11-26'), cut(aog, '2026-11-26'), '2026-11-26').empty
    # two periods: told once, the bigger rise, naming the other
    ad, aog = delay_step(hours=list(range(15, 24)))
    row = mc.delay_change_alerts(ad, aog, '2026-11-27').iloc[0]
    assert row.Text.endswith('It rose in 15:00-19:00 too.') and row.Hours == list(range(15, 24))


def test_a_delay_bump_that_goes_away_a_small_rise_and_a_faulted_advance_zone_are_not_told():
    ad, aog = delay_step(revert_day='2026-11-22')
    assert mc.delay_change_alerts(ad, aog, '2026-11-27').empty
    ad, aog = delay_step(after=11.0)
    assert mc.delay_change_alerts(ad, aog, '2026-11-27').empty
    ad, aog = delay_step()
    evenings = pd.DataFrame([finding(2, f'2026-11-{d} 18:00', f'2026-11-{d} 23:59') for d in range(18, 28)])
    assert mc.delay_change_alerts(ad, aog, '2026-11-27', mi.fault_spans(evenings, DETECTORS)).empty
    stop_bar = pd.DataFrame([finding(1, f'2026-11-{d} 18:00', f'2026-11-{d} 23:59') for d in range(18, 28)])
    assert len(mc.delay_change_alerts(ad, aog, '2026-11-27', mi.fault_spans(stop_bar, DETECTORS))) == 1
    assert mc.delay_change_alerts(None, aog, '2026-11-27').empty


def platoon_step(step_day='2026-11-24', end='2026-12-03', start='2026-11-16', usual=1.3, after=0.8, arrivals=40):
    """15-minute platoon_ratio of A phase 4 (green 450 s of each 900, so the ratio is twice the share on green)."""
    stamps = pd.date_range(start, pd.Timestamp(end) + pd.Timedelta(hours=23, minutes=45), freq='15min')
    day = (stamps.normalize() - stamps[0].normalize()).days
    ratio = np.where(stamps >= pd.Timestamp(step_day), after, usual) + 0.03 * ((day * 7) % 5 - 2)
    return pd.DataFrame({'TimeStamp': stamps, 'DeviceId': 'A', 'Phase': 4, 'Total_Actuations': arrivals,
                         'Green_Actuations': ratio / 2 * arrivals, 'Green_Seconds': 450.0})


def test_a_lasting_fall_in_platoon_ratio_is_told_from_coordinated_hours_only():
    pr = platoon_step()
    coordinated = coordination('2026-11-16', 18)
    alerts = mc.platoon_change_alerts(pr, '2026-12-03', coordination=coordinated)
    assert len(alerts) == 1
    assert alerts.iloc[0].Text.startswith('Phase 4 platoon ratio has been 0.81 in coordinated hours since Tue 11/24, '
                                          'against 1.31 in the week before')
    # free or flash, no coordination table, or coordinated only an hour or two a day (08037): nothing
    assert mc.platoon_change_alerts(pr, '2026-12-03').empty
    assert mc.platoon_change_alerts(pr, '2026-12-03', coordination=coordination('2026-11-16', 18, pattern=254)).empty
    two_hours = coordinated[coordinated['TimeStamp'].dt.hour.isin([7, 8])]
    assert mc.platoon_change_alerts(pr, '2026-12-03', coordination=two_hours).empty
    # a rise is not told
    assert mc.platoon_change_alerts(platoon_step(usual=0.8, after=1.3), '2026-12-03', coordination=coordinated).empty


def test_platoon_ratio_change_waits_for_a_week_before_from_11_16():
    # a fall on 11-19 has only 3 days before it from 11-16: not judged, even with older data
    pr = platoon_step(step_day='2026-11-19', start='2026-11-02', end='2026-11-28')
    coordinated = coordination('2026-11-02', 27)
    assert mc.platoon_change_alerts(pr, '2026-11-28', coordination=coordinated).empty


def test_the_holiday_weeks_are_left_out_of_the_trends_but_are_no_holidays():
    # Reports go out on 12/22: a run asks holidays(), which does not know the holiday weeks.
    assert mi.holidays('2026-12-21', '2027-01-03') == [pd.Timestamp('2026-12-25').date(), pd.Timestamp('2027-01-01').date()]
    out = [f'{day:%m-%d}' for day in mi.days_left_out('2026-12-18', '2027-01-05')]
    assert out == ['12-21', '12-22', '12-23', '12-24', '12-25', '12-28', '12-29', '12-30', '12-31', '01-01']
    assert mi.in_holiday_weeks('2027-01-03') and not mi.in_holiday_weeks('2027-01-04') and not mi.in_holiday_weeks('2026-12-20')
    assert mi.days_left_out('2026-12-18', '2027-01-05', ()) == mi.holidays('2026-12-18', '2027-01-05')


def test_no_new_trend_in_the_holiday_weeks_and_their_weekdays_are_no_baseline():
    rise = split_table(end='2026-12-22', last_days=5)
    assert mc.trend_alerts(mc.SPLIT_FAIL_TREND, rise, '2026-12-22').empty
    assert len(mc.trend_alerts(mc.SPLIT_FAIL_TREND, rise, '2026-12-22', weeks=())) == 1
    # A lasting change of 12/14 would be told on 12/23.
    step = split_table(end='2026-12-23', days=30, last_days=10)
    assert mc.split_failure_change_alerts(step, '2026-12-23').empty
    assert len(mc.split_failure_change_alerts(step, '2026-12-23', weeks=())) == 1
    # Light traffic 12/21 to 1/3 does not make the week after look like a rise.
    january = split_table(end='2027-01-06', days=30, usual=0.05, last=0.30, last_days=3)
    assert mc.trend_alerts(mc.SPLIT_FAIL_TREND, january, '2027-01-06', history_days=17).empty
    assert len(mc.trend_alerts(mc.SPLIT_FAIL_TREND, january, '2027-01-06', history_days=17, weeks=())) == 1


def test_a_tie_between_plans_is_broken_the_same_way_every_time():
    """An hour half in one plan and half free: which plan won changed from run to run, and with it the coordinated hours."""
    n = 4000
    hours = pd.DataFrame({'DeviceId': [f'S{i}' for i in range(n) for _ in range(4)],
                          'TimeStamp': [pd.Timestamp('2026-12-01 08:00') + pd.Timedelta(minutes=15 * k) for _ in range(n) for k in range(4)],
                          'Pattern': [3, 254, 254, 3] * n, 'CycleLength': [100, 0, 0, 100] * n})
    found = {len(mc._coordinated_hours(hours.sample(frac=1, random_state=i), pd.Timestamp('2026-12-01'), pd.Timestamp('2026-12-02'), None))
             for i in range(3)}
    assert len(found) == 1 and found <= {0, n}


def test_only_the_coordinated_phases_and_a_ratio_under_1_are_told():
    pr, plan = platoon_step(), coordination('2026-11-16', 18)
    assert len(mc.platoon_change_alerts(pr, '2026-12-03', coordination=plan)) == 1
    assert mc.platoon_change_alerts(pr, '2026-12-03', coordination=plan.assign(CoordPhases='2,6')).empty
    assert mc.platoon_change_alerts(pr, '2026-12-03', coordination=plan.assign(CoordPhases=None)).empty   # none logged: 2 and 6
    assert len(mc.platoon_change_alerts(pr.assign(Phase=6), '2026-12-03', coordination=plan.assign(CoordPhases=None))) == 1
    assert mc.platoon_change_alerts(platoon_step(usual=1.6, after=1.1), '2026-12-03', coordination=plan).empty
