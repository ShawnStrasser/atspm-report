"""Max outs and missing data already some days old when first judged (maxout_sustained_enabled,
missing_data_sustained_enabled)."""
import numpy as np
import pandas as pd

from atspm_report.statistical_analysis import SUSTAINED_GAP_DAYS, add_sustained_alerts, alert, cusum

DAYS = pd.date_range('2026-10-26', '2026-11-15')     # 21 days


def _maxouts(bad_days, usual=0.1, bad=1.0, device='A', phase=1, days=DAYS):
    share = np.full(len(days), usual) + np.resize([0.0, 0.04], len(days))
    share[len(days) - bad_days:] = bad
    return pd.DataFrame({'DeviceId': device, 'Phase': phase, 'Date': days, 'Percent MaxOut': share, 'Services': 500})


def _missing(bad_days, usual=0.0, bad=1.0, device='A'):
    share = np.full(len(DAYS), usual)
    share[len(DAYS) - bad_days:] = bad
    return pd.DataFrame({'DeviceId': device, 'Date': DAYS, 'MissingData': share})


def _usual(table):
    return alert(cusum(table, k_value=1))


def _sustained(table):
    return alert(cusum(table, k_value=1, baseline_gap_days=SUSTAINED_GAP_DAYS), sustained=True)


def test_max_outs_three_days_old_are_told_only_as_sustained():
    # 2B552: every detector died at midnight into Fri 11/13, first report day Sun 11/15
    table = _maxouts(3)
    assert _usual(table).empty
    found = _sustained(table)
    assert len(found) == 21 and found['_Average'].iloc[0] < 0.15
    assert found.loc[found['Date'] == DAYS[-1], 'Alert'].iloc[0] == 1
    assert not _sustained(_maxouts(7)).empty       # reports skipped for a week
    assert not _usual(_maxouts(1)).empty           # one bad day: the usual tests tell it


def test_sustained_max_outs_need_90_percent_against_a_usual_50():
    assert _sustained(_maxouts(3, bad=0.89)).empty
    assert _sustained(_maxouts(3, usual=0.55)).empty
    assert not _sustained(_maxouts(3, usual=0.45)).empty


def test_a_fault_that_ended_and_too_short_a_history_are_not_told():
    over = _maxouts(3)
    over.loc[over['Date'] == DAYS[-1], 'Percent MaxOut'] = 0.1
    assert _sustained(over).empty
    assert _sustained(_maxouts(3, days=DAYS[-11:])).empty          # 4 earlier days
    assert not _sustained(_maxouts(3, days=DAYS[-12:])).empty      # 5


def test_missing_data_three_days_old():
    assert _usual(_missing(3)).empty
    assert len(_sustained(_missing(3))) == 21                      # never missing before: no spread to score against
    assert _sustained(_missing(3, bad=0.49)).empty
    assert _sustained(_missing(3, usual=0.3)).empty


def test_sustained_alerts_are_added_only_for_phases_without_one():
    first, second = _usual(_maxouts(1, phase=2)), _sustained(pd.concat([_maxouts(3), _maxouts(1, phase=2)]))
    assert set(second['Phase']) == {1, 2}
    both = add_sustained_alerts(first, second)
    assert list(both.groupby('Phase').size()) == [21, 21]
    assert both.loc[both['Phase'] == 2, '_Average'].iloc[0] == first['_Average'].iloc[0]      # the usual one stays
    assert add_sustained_alerts(first, second.iloc[0:0]) is first
    assert add_sustained_alerts(first.iloc[0:0], second) is second
