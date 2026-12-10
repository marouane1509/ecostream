"""Métriques par intervalle, par événement et par interruption de publication."""

from collections import defaultdict

from .protocol import CADENCE, TIMEOUT, TOLERANCE, VALUE_TYPES, WINDOW


def metric_counts(tp, fp, fn, tn=None):
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * tp / (2 * tp + fp + fn) if 2 * tp + fp + fn else 0.0
    return dict(precision=precision, recall=recall, f1=f1, tp=tp, fp=fp, fn=fn, tn=tn)


def group_episodes(alerts, cadence_by_field=None):
    by_key = defaultdict(list)
    for alert in alerts:
        key = (alert["detector"], alert["station_id"], alert["field"], alert["partition"])
        by_key[key].append(alert)
    episodes = []
    for key, series in by_key.items():
        cadence = (cadence_by_field or {}).get((key[1], key[2]), CADENCE)
        max_gap = max(10, 2 * cadence)
        episode = []
        for alert in sorted(series, key=lambda a: (a["time"], a["event_id"])):
            if episode and alert["time"] - episode[-1]["time"] > max_gap:
                episodes.append(episode)
                episode = []
            episode.append(alert)
        episodes.append(episode)
    return sorted(episodes, key=lambda items: (items[0]["time"], items[0]["event_id"]))


def matches(alert, interval):
    return (interval["partition"] == alert["partition"]
            and interval["station_id"] == alert["station_id"]
            and alert["field"] in (None, interval["field"])
            and interval["start"] - TOLERANCE <= alert["time"] <= interval["end"] + TOLERANCE)


def evaluate_intervals(alerts, truth):
    positives = [item for item in truth if item["anomaly_type"] in VALUE_TYPES]
    episodes = group_episodes(alerts)
    # Pour chaque épisode, garder la première alerte admissible par intervalle.
    links = []
    for episode in episodes:
        neighbors = {}
        for alert in episode:
            for index, interval in enumerate(positives):
                if matches(alert, interval):
                    neighbors.setdefault(index, alert)
        links.append(neighbors)

    # Appariement de cardinalité maximale. Les épisodes et candidats sont ordonnés.
    paired = {}

    def assign(episode_index, visited):
        choices = sorted(links[episode_index], key=lambda index: (
            links[episode_index][index]["time"], positives[index]["start"], positives[index]["interval_id"]))
        for index in choices:
            if index in visited:
                continue
            visited.add(index)
            if index not in paired or assign(paired[index], visited):
                paired[index] = episode_index
                return True
        return False

    for episode_index in range(len(episodes)):
        assign(episode_index, set())

    fp_episodes = [episode for episode, neighbors in zip(episodes, links) if not neighbors]
    false_alerts = [alert for alert in alerts if not any(matches(alert, item) for item in positives)]
    detection = {}
    for index, item in enumerate(positives):
        detected = links[paired[index]][index] if index in paired else None
        detection[item["interval_id"]] = detected

    stats = metric_counts(len(paired), len(fp_episodes), len(positives) - len(paired))
    stats.update(total_alerts=len(alerts), total_episodes=len(episodes),
                 redundant_episodes=len(episodes) - len(fp_episodes) - len(paired),
                 raw_false_alerts=len(false_alerts))
    return stats, detection, false_alerts, fp_episodes


def evaluate_events(events, alerts, truth):
    ids = {row["event_id"] for row in events}
    predicted = {alert["event_id"] for alert in alerts}
    positive = set().union(*(item["event_ids"] for item in truth if item["anomaly_type"] in VALUE_TYPES))
    if (predicted | positive) - ids:
        raise ValueError("Identifiants d'alerte ou de vérité terrain absents de la partition")
    return metric_counts(len(predicted & positive), len(predicted - positive),
                         len(positive - predicted), len(ids - (predicted | positive)))


def find_gaps(timeline, end, timeout=TIMEOUT):
    """Simule l'expiration d'un minuteur à partir des réceptions horodatées."""
    gaps = []
    for station, times in sorted(timeline.items()):
        for previous, following in zip(times, [*times[1:], end]):
            if previous + timeout < following:
                gaps.append(dict(station_id=station, time=previous + timeout, next_message=following))
    return gaps


def evaluate_gaps(gaps, truth):
    absences = [item for item in truth if item["anomaly_type"] == "absence"]
    detected = {}
    false_alerts = []
    for alarm in sorted(gaps, key=lambda gap: gap["time"]):
        match = next((item for item in absences if alarm["station_id"] == item["station_id"]
                      and item["start"] <= alarm["time"] < item["end"]
                      and item["interval_id"] not in detected), None)
        if match is None:
            false_alerts.append(alarm)
        else:
            detected[match["interval_id"]] = alarm["time"] - match["start"]
    return detected, false_alerts


def in_scenario(alert, interval, *, after=False):
    if alert["station_id"] != interval["station_id"]:
        return False
    if after:
        return interval["end"] <= alert["time"] < interval["end"] + WINDOW
    return interval["start"] <= alert["time"] < interval["end"]
