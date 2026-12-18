from datetime import datetime, timedelta
from unittest.mock import patch

import pandas as pd
import pytest

from atspm_report import ReportGenerator
from atspm_report.preempt_processing import (
    DIRECTION_DECREASE,
    DIRECTION_INCREASE,
    PREEMPT_ALERT_COLUMNS,
    PREEMPT_HISTORY_COLUMNS,
    PRESENCE_PREEMPT,
    build_preempt_alerts,
    summarize_daily_preempts,
    update_preempt_history,
)
from atspm_report.table_generation import prepare_preempt_alerts_table


DAY = pd.Timestamp('2026-08-01')


def _timeline_row(device, start, duration, event_class='Preempt', value=3, is_valid=True):
    return {
        'DeviceId': device,
        'StartTime': start,
        'EndTime': start + timedelta(seconds=duration),
        'Duration': float(duration),
        'IsValid': is_valid,
        'EventClass': event_class,
        'EventValue': value,
    }


def _greens(device, hours, start=DAY):
    """A Green row every 15 minutes over ``hours`` (offsets from ``start``), so the device reports."""
    return [_timeline_row(device, start + timedelta(minutes=15 * i), 10, event_class='Green', value=2)
            for h in hours for i in range(4 * h, 4 * h + 4)]


def _history(device, counts, preempt=3, start=DAY, present=None):
    """Build a history frame: one presence row per day plus call rows where count > 0.

    ``counts`` is a list of daily call counts, oldest first. ``present`` optionally
    lists booleans for whether the device reported that day.
    """
    rows = []
    for i, count in enumerate(counts):
        date = start + pd.Timedelta(days=i)
        if present is not None and not present[i]:
            continue
        rows.append({'DeviceId': device, 'Preempt': PRESENCE_PREEMPT, 'Date': date,
                     'Count': 0, 'ValidCount': 0, 'TotalDuration': 0.0, 'MaxDuration': None})
        if count > 0:
            rows.append({'DeviceId': device, 'Preempt': preempt, 'Date': date,
                         'Count': count, 'ValidCount': count,
                         'TotalDuration': 20.0 * count, 'MaxDuration': 20.0})
    return pd.DataFrame(rows, columns=PREEMPT_HISTORY_COLUMNS)


# ---------------------------------------------------------------------------
# summarize_daily_preempts
# ---------------------------------------------------------------------------

def test_summarize_counts_calls_and_valid_durations_only():
    base = DAY + pd.Timedelta(hours=1)
    # Non-preempt rows through the day so the device counts as present.
    timeline = pd.DataFrame(_greens('sig-1', range(24)) + [
        _timeline_row('sig-1', base + timedelta(hours=2), 30, value=3, is_valid=True),
        _timeline_row('sig-1', base + timedelta(hours=3), 50, value=3, is_valid=True),
        # Unmatched call: counted, but its duration is ignored.
        _timeline_row('sig-1', base + timedelta(hours=4), 9999, value=3, is_valid=False),
        _timeline_row('sig-1', base + timedelta(hours=5), 15, value=5, is_valid=True),
    ])

    daily = summarize_daily_preempts(timeline)

    assert list(daily.columns) == PREEMPT_HISTORY_COLUMNS
    presence = daily[daily['Preempt'] == PRESENCE_PREEMPT]
    assert len(presence) == 1
    assert presence.iloc[0]['DeviceId'] == 'sig-1'
    assert presence.iloc[0]['Date'] == DAY

    p3 = daily[daily['Preempt'] == 3].iloc[0]
    assert p3['Count'] == 3
    assert p3['ValidCount'] == 2
    assert p3['TotalDuration'] == pytest.approx(80.0)
    assert p3['MaxDuration'] == pytest.approx(50.0)

    p5 = daily[daily['Preempt'] == 5].iloc[0]
    assert p5['Count'] == 1
    assert p5['TotalDuration'] == pytest.approx(15.0)


def test_summarize_skips_presence_for_short_coverage():
    base = DAY + pd.Timedelta(hours=1)
    timeline = pd.DataFrame([
        _timeline_row('sig-1', base, 10, event_class='Green', value=2),
        _timeline_row('sig-1', base + timedelta(hours=3), 10, event_class='Green', value=2),
        _timeline_row('sig-1', base + timedelta(hours=2), 30, value=3),
    ])

    daily = summarize_daily_preempts(timeline)

    # Calls still recorded, but the device-day is not treated as fully reported.
    assert (daily['Preempt'] == PRESENCE_PREEMPT).sum() == 0
    assert daily[daily['Preempt'] == 3].iloc[0]['Count'] == 1


def test_summarize_skips_presence_for_midday_outage():
    # Data from first to last hour, but a six-hour hole in the middle.
    hours = [h for h in range(24) if not 10 <= h < 16]
    timeline = pd.DataFrame(_greens('sig-1', hours) + [
        _timeline_row('sig-1', DAY + timedelta(hours=8), 30, value=3),
    ])

    daily = summarize_daily_preempts(timeline)

    assert (daily['Preempt'] == PRESENCE_PREEMPT).sum() == 0
    assert daily[daily['Preempt'] == 3].iloc[0]['Count'] == 1


def test_summarize_handles_empty_timeline():
    daily = summarize_daily_preempts(pd.DataFrame())
    assert daily.empty
    assert list(daily.columns) == PREEMPT_HISTORY_COLUMNS


# ---------------------------------------------------------------------------
# update_preempt_history
# ---------------------------------------------------------------------------

def test_update_replaces_same_date_and_applies_retention():
    past = _history('sig-1', [1, 2, 3])
    rerun = _history('sig-1', [7], start=DAY + pd.Timedelta(days=2))  # same date as day 3

    updated = update_preempt_history(rerun, past, retention_days=42)

    day3 = updated[(updated['Date'] == DAY + pd.Timedelta(days=2)) & (updated['Preempt'] == 3)]
    assert len(day3) == 1
    assert day3.iloc[0]['Count'] == 7
    # Days 1 and 2 untouched.
    assert updated[updated['Preempt'] == 3]['Count'].tolist() == [1, 2, 7]

    later = _history('sig-1', [1], start=DAY + pd.Timedelta(days=50))
    trimmed = update_preempt_history(later, updated, retention_days=42)
    assert trimmed['Date'].min() >= DAY + pd.Timedelta(days=50) - pd.Timedelta(days=41)
    assert len(trimmed) == 2  # presence + call rows for the new day only


def test_update_with_no_past_history_returns_new_rows():
    new = _history('sig-1', [2])
    updated = update_preempt_history(new, pd.DataFrame())
    assert len(updated) == 2
    assert list(updated.columns) == PREEMPT_HISTORY_COLUMNS


# ---------------------------------------------------------------------------
# build_preempt_alerts
# ---------------------------------------------------------------------------

def test_increase_is_flagged():
    history = _history('sig-1', [2] * 14 + [30] * 7)

    alerts = build_preempt_alerts(history)

    assert list(alerts.columns) == PREEMPT_ALERT_COLUMNS
    assert len(alerts) == 1
    row = alerts.iloc[0]
    assert row['Direction'] == DIRECTION_INCREASE
    assert row['BaselinePerDay'] == 2.0
    assert row['RecentPerDay'] == 30.0
    assert row['BaselineDays'] == 14
    assert row['RecentDays'] == 7
    assert row['Date'] == DAY + pd.Timedelta(days=20)
    assert row['DailyCounts'] == [2] * 14 + [30] * 7


def test_decrease_is_flagged():
    history = _history('sig-1', [10] * 14 + [0] * 7)

    alerts = build_preempt_alerts(history)

    assert len(alerts) == 1
    assert alerts.iloc[0]['Direction'] == DIRECTION_DECREASE
    assert alerts.iloc[0]['RecentPerDay'] == 0.0


def test_new_preempt_number_compares_against_zero_baseline():
    # Preempt 3 fires steadily; preempt 7 only appears in the last week.
    p7 = _history('sig-1', [0] * 14 + [10] * 7, preempt=7)
    history = pd.concat([
        _history('sig-1', [2] * 21, preempt=3),
        p7[p7['Preempt'] != PRESENCE_PREEMPT],
    ], ignore_index=True)

    alerts = build_preempt_alerts(history)

    assert alerts['Preempt'].tolist() == [7]
    assert alerts.iloc[0]['BaselinePerDay'] == 0.0
    assert alerts.iloc[0]['Direction'] == DIRECTION_INCREASE


def test_steady_pair_does_not_alert():
    history = _history('sig-1', [3, 2, 4, 3, 3, 2, 5, 3, 4, 2, 3, 3, 4, 2, 3, 4, 2, 3, 3, 5, 2])
    assert build_preempt_alerts(history).empty


def test_requires_minimum_baseline_days():
    history = _history('sig-1', [2] * 9 + [30] * 7)  # only 9 baseline days
    assert build_preempt_alerts(history).empty

    history = _history('sig-1', [2] * 10 + [30] * 7)
    assert len(build_preempt_alerts(history)) == 1


def test_decrease_ignored_for_rare_preempts():
    # Median baseline of 0.5 < 1 call/day: going quiet is not evidence of a fault.
    history = _history('sig-1', [1, 0] * 7 + [0] * 7)
    assert build_preempt_alerts(history).empty


def test_device_absent_on_report_date_is_skipped():
    history = pd.concat([
        _history('sig-1', [2] * 14 + [30] * 7),
        # sig-2 stops reporting before the report date, so it isn't evaluated.
        _history('sig-2', [2] * 14 + [30] * 6 + [0], present=[True] * 20 + [False]),
    ], ignore_index=True)

    alerts = build_preempt_alerts(history)

    assert alerts['DeviceId'].tolist() == ['sig-1']


def test_unreported_days_are_not_counted_as_zero():
    # Device missed 7 days in the recent window; those days are neither zeros
    # nor part of the window, so the preempt is judged only on reported days.
    present = [True] * 14 + [False] * 7 + [True] * 7
    history = _history('sig-1', [10] * 14 + [0] * 7 + [10] * 7, present=present)

    assert build_preempt_alerts(history).empty


def test_empty_history_returns_empty_alerts():
    alerts = build_preempt_alerts(pd.DataFrame())
    assert alerts.empty
    assert list(alerts.columns) == PREEMPT_ALERT_COLUMNS


# ---------------------------------------------------------------------------
# table preparation
# ---------------------------------------------------------------------------

def test_prepare_preempt_alerts_table_filters_region_and_formats():
    alerts = build_preempt_alerts(pd.concat([
        _history('sig-1', [2] * 14 + [30] * 7),
        _history('sig-2', [10] * 14 + [0] * 7),
    ], ignore_index=True))
    signals = pd.DataFrame([
        {'DeviceId': 'sig-1', 'Name': 'Main & 1st', 'Region': 'Region 1'},
        {'DeviceId': 'sig-2', 'Name': 'Main & 2nd', 'Region': 'Region 2'},
    ])

    table, total = prepare_preempt_alerts_table(alerts, signals, region='Region 1')

    assert total == 1
    assert list(table.columns) == ['Signal', 'Preempt', 'Type', 'Base/Day', 'Last 7d/Day', 'Sparkline_Data']
    row = table.iloc[0]
    assert row['Signal'] == 'Main & 1st'
    assert row['Preempt'] == 3
    assert row['Type'] == DIRECTION_INCREASE
    assert row['Base/Day'] == '2.0'
    assert row['Last 7d/Day'] == '30.0'
    assert row['Sparkline_Data'] == [2] * 14 + [30] * 7

    all_table, all_total = prepare_preempt_alerts_table(alerts, signals, region='All Regions')
    assert all_total == 2


# ---------------------------------------------------------------------------
# end to end through ReportGenerator
# ---------------------------------------------------------------------------

def _generate(preempt_history, past_alerts, config=None):
    cfg = {
        'suppress_repeated_alerts': True,
        'alert_suppression_days': 21,
        'alert_flagging_days': 7,
        'verbosity': 0,
    }
    if config:
        cfg.update(config)
    with patch('atspm_report.generator.generate_pdf_report', return_value={}) as pdf:
        result = ReportGenerator(cfg).generate(
            signals=pd.DataFrame([{'DeviceId': 'sig-1', 'Name': 'Signal 1', 'Region': 'Region 1'}]),
            timeline=pd.DataFrame(),
            past_alerts=past_alerts,
            preempt_history=preempt_history,
        )
    return result, pdf


def test_generate_reports_preempt_alerts_and_updates_history():
    today = pd.Timestamp(datetime.now().date())
    history = _history('sig-1', [2] * 14 + [30] * 7, start=today - pd.Timedelta(days=20))

    result, pdf = _generate(history, past_alerts={})

    alerts = result['alerts']['preempts']
    assert len(alerts) == 1
    assert alerts.iloc[0]['Direction'] == DIRECTION_INCREASE
    assert pdf.call_args.kwargs['preempt_alerts_df'] is alerts
    # Empty timeline: history passes through unchanged.
    assert len(result['updated_preempt_history']) == len(history)

    stored = result['updated_past_alerts']['preempts']
    assert set(['DeviceId', 'Preempt', 'Direction', 'Date']).issubset(stored.columns)
    assert len(stored) == 1


def test_generate_suppresses_repeat_but_not_opposite_direction():
    today = pd.Timestamp(datetime.now().date())
    history = _history('sig-1', [2] * 14 + [30] * 7, start=today - pd.Timedelta(days=20))
    past_alerts = {
        'preempts': pd.DataFrame([
            {'DeviceId': 'sig-1', 'Preempt': 3, 'Direction': DIRECTION_INCREASE,
             'Date': today - pd.Timedelta(days=3)},
        ]),
    }

    result, _ = _generate(history, past_alerts)
    assert result['alerts']['preempts'].empty

    # Same pair, but the past alert was for a drop: the increase is new.
    past_alerts['preempts']['Direction'] = DIRECTION_DECREASE
    result, _ = _generate(history, past_alerts)
    assert len(result['alerts']['preempts']) == 1


# Six weeks of real daily counts (oldest first) from a city whose reports were
# full of preempt alerts that were just emergency-route noise.
NOISY_SERIES = {
    # Flagged as a decrease from 4.0 to 2.9 a day.
    'decrease_4_to_2.9': [4, 3, 6, 6, 6, 1, 5, 3, 2, 2, 9, 1, 4, 7, 3, 6, 6, 1, 0, 4, 0, 5, 2, 3, 6, 3, 0,
                          4, 5, 3, 8, 1, 2, 9, 5, 6, 4, 1, 1, 1, 5, 2],
    # Flagged as a decrease from 2.0 to 1.6 a day.
    'decrease_2_to_1.6': [4, 2, 0, 0, 2, 1, 4, 4, 0, 0, 3, 1, 6, 0, 5, 0, 2, 0, 4, 9, 0, 0, 2, 2, 7, 2, 2,
                          3, 0, 0, 1, 5, 2, 3, 4, 4, 0, 2, 0, 0, 0, 5],
    # Flagged as an increase from 1.0 to 1.7 a day.
    'increase_1_to_1.7': [0, 0, 1, 0, 2, 1, 2, 0, 2, 2, 2, 2, 0, 1, 1, 3, 0, 0, 1, 0, 0, 3, 2, 2, 1, 0, 3,
                          1, 1, 0, 1, 2, 2, 1, 1, 0, 0, 4, 2, 2, 0, 4],
    # A busier week on an emergency route (neighbouring signals rose with it).
    'route_busy_week': [0, 0, 1, 0, 3, 0, 1, 1, 1, 0, 4, 0, 0, 0, 0, 1, 0, 2, 1, 0, 0, 0, 0, 1, 1, 1, 0,
                        1, 1, 0, 0, 0, 2, 2, 0, 2, 3, 3, 5, 0, 0, 1],
}


@pytest.mark.parametrize('name', sorted(NOISY_SERIES))
def test_overdispersed_noise_does_not_alert(name):
    assert build_preempt_alerts(_history('sig-1', NOISY_SERIES[name])).empty


def test_busy_preempt_going_silent_is_flagged():
    # Real series: about 3.5 calls a day, then six days of nothing.
    counts = [2, 2, 4, 5, 1, 3, 8, 3, 3, 1, 4, 6, 3, 4, 6, 2, 2, 0, 1, 0, 0, 0, 0, 0]

    alerts = build_preempt_alerts(_history('sig-1', counts))

    assert alerts['Direction'].tolist() == [DIRECTION_DECREASE]
    assert alerts.iloc[0]['RecentPerDay'] == pytest.approx(1 / 7)


def test_busier_emergency_route_does_not_alert():
    # Real series: about 1.4 a day rising to 3.4, which is traffic, not a fault.
    counts = [0, 1, 0, 0, 3, 1, 2, 1, 1, 1, 4, 3, 0, 2, 2, 3, 2, 0, 3, 3, 2, 5, 7, 1, 3]
    assert build_preempt_alerts(_history('sig-1', counts)).empty


def test_erratic_input_is_flagged():
    counts = [3, 2, 4, 3, 3, 2, 4, 3, 2, 3, 4, 3, 2, 3, 20, 18, 25, 19, 22, 21, 20]
    alerts = build_preempt_alerts(_history('sig-1', counts))
    assert alerts['Direction'].tolist() == [DIRECTION_INCREASE]


def test_a_repaired_preempt_rising_into_its_old_range_does_not_alert():
    # Off for three weeks, then back to its usual 9 or so a day
    counts = [9, 10, 8, 9, 11, 9, 8] + [0] * 21 + [9, 11, 8, 10, 9, 10, 9]
    assert build_preempt_alerts(_history('sig-1', counts)).empty


def test_a_preempt_rising_from_zero_into_the_range_of_others_does_not_alert():
    # Finfeather Rd & Turkey Creek Rd, Jan 2025: 0.0 to 9.4 calls a day while another signal's preempt ran about 12 a day
    alone = _history('sig-1', [0] * 35 + [9, 11, 8, 10, 9, 10, 9])
    assert build_preempt_alerts(alone)['DeviceId'].tolist() == ['sig-1']
    busy = _history('sig-2', [12] * 42)
    assert build_preempt_alerts(pd.concat([alone, busy], ignore_index=True)).empty


def test_a_preempt_rising_from_zero_above_the_range_around_it_alerts():
    history = pd.concat([_history('sig-1', [0] * 35 + [40] * 7), _history('sig-2', [12] * 42)], ignore_index=True)
    assert build_preempt_alerts(history)['DeviceId'].tolist() == ['sig-1']


FINFEATHER = [1, 1, 2, 1, 0, 1, 2] * 5 + [10, 11, 10, 11, 10, 11, 10]      # 1.1 to 10.4 calls a day


def test_a_preempt_rising_from_under_a_call_a_day_into_the_range_of_others_does_not_alert():
    # Finfeather Rd & Turkey Creek Rd, preempt 1: 1.1 to 10.4 calls a day while another signal's preempt ran about 12 a day
    rising = _history('sig-1', FINFEATHER)
    assert build_preempt_alerts(rising)['DeviceId'].tolist() == ['sig-1']
    assert build_preempt_alerts(pd.concat([rising, _history('sig-2', [12] * 42)], ignore_index=True)).empty


def test_a_preempt_rising_from_several_a_day_into_the_range_of_others_does_not_alert():
    rising = _history('sig-1', [3, 2, 4, 3, 3, 2, 4] * 5 + [20, 18, 25, 19, 22, 21, 20])
    assert build_preempt_alerts(pd.concat([rising, _history('sig-2', [25] * 42)], ignore_index=True)).empty


def test_a_preempt_rising_above_the_range_around_it_alerts():
    rising = _history('sig-1', FINFEATHER[:35] + [40] * 7)
    history = pd.concat([rising, _history('sig-2', [12] * 42)], ignore_index=True)
    assert build_preempt_alerts(history)['DeviceId'].tolist() == ['sig-1']


def test_the_range_around_a_preempt_is_its_corridor_and_nearby_signals():
    from atspm_report.preempt_processing import preempt_neighbours
    signals = pd.DataFrame({'DeviceId': ['sig-1', 'sig-2', 'sig-3', 'sig-4'],
                            'Latitude': [30.60, 30.61, 30.90, 0.0], 'Longitude': [-96.30, -96.30, -96.30, 0.0],
                            'corridor': ['', '', 'Texas Ave', 'Texas Ave']})
    around = preempt_neighbours(signals)
    assert around == {'sig-1': {'sig-2'}, 'sig-2': {'sig-1'}, 'sig-3': {'sig-4'}, 'sig-4': {'sig-3'}}
    rising = _history('sig-1', [0] * 35 + [9, 11, 8, 10, 9, 10, 9])
    # a busy signal 20 miles away is not the range around it; one 0.7 miles away is
    far = pd.concat([rising, _history('sig-3', [12] * 42)], ignore_index=True)
    assert build_preempt_alerts(far, neighbours=around)['DeviceId'].tolist() == ['sig-1']
    near = pd.concat([rising, _history('sig-2', [12] * 42)], ignore_index=True)
    assert build_preempt_alerts(near, neighbours=around).empty
    # a signal with no coordinates or corridor is compared with every other signal
    assert build_preempt_alerts(far, neighbours={'sig-3': {'sig-4'}}).empty


def test_few_quiet_days_do_not_alert():
    # Real series: about 2 a day, then five days of nothing, then back.
    counts = [2, 1, 0, 1, 5, 0, 6, 2, 1, 1, 5, 4, 0, 2, 1, 2, 0, 0, 0, 0, 0]
    assert build_preempt_alerts(_history('sig-1', counts)).empty


def test_count_cdf_is_accurate_near_poisson_and_for_large_means():
    from atspm_report.preempt_processing import _count_cdf
    poisson = _count_cdf(4, 2.8, 2.8)
    # Variance a hair above the mean is effectively Poisson.
    assert _count_cdf(4, 2.8, 2.8 * (1 + 1e-12)) == pytest.approx(poisson, rel=1e-6)
    assert _count_cdf(4, 2.8, 2.8 * 1.0001) == pytest.approx(poisson, rel=1e-3)
    # A busy preempt: P(0) underflows naively but the tail is still a real number.
    assert 0.0 < _count_cdf(700, 1000.0, 1500.0) < 1e-10
    assert _count_cdf(1000, 1000.0, 1500.0) == pytest.approx(0.5, abs=0.02)
