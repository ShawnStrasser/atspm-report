import pandas as pd

from atspm_report.overlap_dual_indication_processing import (
    process_overlap_dual_indications,
)


def _timeline():
    return pd.DataFrame([
        {
            'DeviceId': '1001',
            'StartTime': '2026-07-05 08:00:00',
            'EndTime': '2026-07-05 08:00:20',
            'IsValid': True,
            'EventClass': 'Green',
            'EventValue': 3,
        },
        {
            'DeviceId': '1001',
            'StartTime': '2026-07-05 08:00:15',
            'EndTime': '2026-07-05 08:00:18',
            'IsValid': True,
            'EventClass': 'Overlap Yellow',
            'EventValue': 3,
        },
        {
            'DeviceId': '1001',
            'StartTime': '2026-07-05 08:00:18',
            'EndTime': '2026-07-05 08:00:25',
            'IsValid': False,
            'EventClass': 'Overlap Red',
            'EventValue': 3,
        },
        {
            'DeviceId': '1001',
            'StartTime': '2026-07-05 08:00:15',
            'EndTime': '2026-07-05 08:00:18',
            'IsValid': True,
            'EventClass': 'Overlap Yellow',
            'EventValue': 5,
        },
        {
            'DeviceId': '1001',
            'StartTime': '2026-07-05 09:00:00',
            'EndTime': '2026-07-05 09:00:20',
            'IsValid': False,
            'EventClass': 'Green',
            'EventValue': 7,
        },
        {
            'DeviceId': '1001',
            'StartTime': '2026-07-05 09:00:15',
            'EndTime': '2026-07-05 09:00:18',
            'IsValid': True,
            'EventClass': 'Overlap Yellow',
            'EventValue': 7,
        },
        {
            'DeviceId': '1001',
            'StartTime': '2026-07-05 10:00:00',
            'EndTime': '2026-07-05 10:00:20',
            'IsValid': True,
            'EventClass': 'Green',
            'EventValue': 1,
        },
        {
            'DeviceId': '1001',
            'StartTime': '2026-07-05 10:00:15',
            'EndTime': '2026-07-05 10:00:18',
            'IsValid': True,
            'EventClass': 'Overlap Red',
            'EventValue': 1,
        },
        {
            'DeviceId': '2002',
            'StartTime': '2026-07-05 10:00:00',
            'EndTime': '2026-07-05 10:00:20',
            'IsValid': False,
            'EventClass': 'Red',
            'EventValue': 2,
        },
    ])


def test_overlap_dual_indications_are_disabled_by_default():
    conflicts = process_overlap_dual_indications(_timeline())
    assert conflicts.empty


def test_all_events_overlapping_invalid_intervals_are_excluded():
    conflicts = process_overlap_dual_indications(
        _timeline(),
        {
            'overlap_dual_indications_enabled': True,
            'overlap_dual_indication_phases': [1, 3, 7],
        },
    )

    assert len(conflicts) == 1
    assert conflicts.iloc[0]['Phase'] == 1
    assert conflicts.iloc[0]['OverlapIndication'] == 'Overlap Red'
    assert conflicts.iloc[0]['DurationSeconds'] == 3.0


def test_overlap_dual_indications_require_configured_phase():
    conflicts = process_overlap_dual_indications(
        _timeline(),
        {
            'overlap_dual_indications_enabled': True,
            'overlap_dual_indication_phases': [5],
        },
    )
    assert conflicts.empty


def _dual(rows, open_spans=None):
    from atspm_report.overlap_dual_indication_processing import dual_indications_frame, overlap_dual_indication_sql
    from atspm_report.phase_conflict_processing import run_conflict_queries, validate_timeline
    df = validate_timeline(pd.DataFrame(rows))
    return dual_indications_frame(run_conflict_queries(df, {'dual': overlap_dual_indication_sql({'overlap_dual_indications_enabled': True, 'overlap_dual_indication_phases': [3]})}, open_spans)['dual'])


GREEN_3 = {'DeviceId': 'A', 'StartTime': '2026-11-30 23:59:50.0', 'EndTime': '2026-11-30 23:59:54.9', 'IsValid': True,
           'EventClass': 'Green', 'EventValue': 3}
YELLOW_O3 = {'DeviceId': 'A', 'StartTime': '2026-11-30 23:59:41.3', 'EndTime': '2026-11-30 23:59:54.9', 'IsValid': True,
             'EventClass': 'Overlap Yellow', 'EventValue': 3}


def test_an_invalid_ped_interval_does_not_hide_an_indication():
    # Ped Service ran 21 -> next walk while event 23 was not fed to atspm: hours long and invalid (user, 2026-12-01).
    ped = {'DeviceId': 'A', 'StartTime': '2026-11-30 18:00', 'EndTime': '2026-12-01 00:00', 'IsValid': False,
           'EventClass': 'Ped Service', 'EventValue': 4}
    assert len(_dual([GREEN_3, YELLOW_O3, ped])) == 1


def test_an_interval_still_open_when_the_data_ends_counts_as_invalid():
    # 08095 on 2026-11-30: a lost tenth of a second at 23:59:49.9 left phase 4 red and overlap 4 red open in
    # atspm's unmatched_events, and overlap 3 yellow running across phase 3 green.
    from atspm_report.phase_conflict_processing import open_intervals
    unmatched = pd.DataFrame({'TimeStamp': pd.to_datetime(['2026-11-30 23:59:49.4', '2026-11-30 23:59:49.4', '2026-11-29 18:22:00.0']),
                              'DeviceId': ['A', 'A', 'A'], 'EventId': [10, 64, 10], 'Parameter': [4, 4, 2]})
    spans = open_intervals(unmatched, pd.Timestamp('2026-11-30'), pd.Timestamp('2026-12-01'))
    assert len(spans) == 2 and (spans['EndTime'] == pd.Timestamp('2026-12-01')).all()   # the 11-29 one is not this day's
    assert len(_dual([GREEN_3, YELLOW_O3])) == 1
    assert _dual([GREEN_3, YELLOW_O3], spans).empty
    # Another signal's open interval hides nothing here.
    assert len(_dual([GREEN_3, YELLOW_O3], spans.assign(DeviceId='B'))) == 1
