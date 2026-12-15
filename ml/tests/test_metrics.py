from ml.metrics import (evaluate_events, evaluate_gaps, evaluate_intervals, find_gaps, group_episodes,
                        in_scenario, metric_counts)


def event(when, name, field="temperature_c", station="station01", partition="test"):
    return dict(time=when, event_id=name, detector="statistique", field=field, station_id=station,
                partition=partition)


def interval(start, end, name, field="temperature_c", station="station01", kind="pic", ids=()):
    return dict(start=start, end=end, interval_id=name, field=field, station_id=station,
                anomaly_type=kind, event_ids=set(ids), partition="test")


def test_matching_false_raw_alerts_and_redundant_episodes():
    truth = [interval(100, 140, "pic", ids=("real",)), interval(250, 300, "change", kind="changement_reel")]
    alerts = [event(85, "before"), event(90, "early"), event(102, "real"),
              event(122, "redundant"), event(124, "wrong_field", field="pressure_hpa"),
              event(124, "wrong_station", station="station02"), event(265, "environment")]
    stats, matched, false, _ = evaluate_intervals(alerts, truth)
    assert stats["tp"] == 1 and stats["fn"] == 0 and stats["fp"] == 3
    assert stats["redundant_episodes"] == 2
    assert matched["pic"]["time"] == 90
    assert {item["event_id"] for item in false} == {"before", "wrong_field", "wrong_station", "environment"}
    assert stats["raw_false_alerts"] == 4


def test_episode_requires_an_actual_qualifying_alert():
    alerts = [event(89, "before"), event(100, "wrong_field", field="pressure_hpa"), event(111, "after")]
    stats, _, _, _ = evaluate_intervals(alerts, [interval(100, 100, "spike")])
    assert stats["tp"] == 0 and stats["fp"] == 3


def test_episodes_do_not_cross_keys_or_partitions_and_use_cadence():
    alerts = [event(100, "a"), event(112, "b"), event(120, "c", partition="validation")]
    assert len(group_episodes(alerts)) == 3
    assert len(group_episodes(alerts, {("station01", "temperature_c"): 7})) == 2


def test_event_level_uses_ids_without_tolerance():
    rows = [event(90, "near"), event(100, "hit"), event(103, "miss"), event(180, "normal")]
    truth = [interval(100, 105, "spike", ids=("hit", "miss"))]
    stats = evaluate_events(rows, rows[:2], truth)
    assert stats == metric_counts(1, 1, 1, 1)


def test_gap_deadline_delay_and_false_alerts():
    gaps = find_gaps({"station01": [0, 3, 6, 40, 43, 61],
                      "station02": [1, 4, 7, 10, 13, 16, 19, 22, 25, 28, 31, 34, 37,
                                    40, 43, 46, 49, 52, 55, 58, 61]}, end=65)
    detected, false = evaluate_gaps(gaps, [interval(9, 40, "absence", field="", kind="absence")])
    assert detected == {"absence": 6}
    assert [alarm["time"] for alarm in false] == [52]
    assert not find_gaps({"station01": [0, 9]}, end=18)


def test_post_gap_alert_is_still_false():
    outage = interval(30, 90, "gap", field="", kind="absence")
    alert = event(97, "recovery")
    assert in_scenario(alert, outage, after=True)
    stats, _, false, _ = evaluate_intervals([alert], [outage])
    assert stats["raw_false_alerts"] == 1 and false == [alert]
    assert not in_scenario(event(390, "boundary"), outage, after=True)


def test_zero_denominators():
    assert metric_counts(0, 0, 0)["f1"] == 0
    assert metric_counts(0, 0, 0)["precision"] == 0
    assert metric_counts(0, 0, 0)["recall"] == 0
