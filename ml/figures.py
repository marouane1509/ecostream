"""Graphiques de l'évaluation indépendante sur le test synthétique."""

import matplotlib

matplotlib.use("Agg")

import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from .detection import FOREST, STAT
from .protocol import FIELDS, STATIONS, TEST_START, timestamp

NAMES = {STAT: "IQR glissant", FOREST: "Isolation Forest"}
COLORS = {STAT: "#166579", FOREST: "#a84d24"}
TYPE_NAMES = {"pic": "Pic", "derive": "Dérive", "valeur_figee": "Valeur figée",
              "absence": "Absence", "changement_reel": "Changement réel"}
SCENARIO_COLORS = {"pic": "#a65a25", "derive": "#8269af", "valeur_figee": "#387f86",
                   "absence": "#546174", "changement_reel": "#70a352"}
UNITS = ("Température (°C)", "Humidité (%)", "Pression (hPa)")


def finish(figure, path):
    figure.savefig(path, dpi=150, bbox_inches="tight", facecolor="white")
    plt.close(figure)


def draw_bars(ax, data, columns, labels):
    x = np.arange(len(labels))
    for index, (method, name) in enumerate(NAMES.items()):
        row = data[data["detector"].eq(method)].iloc[0]
        bars = ax.bar(x + (index - .5) * .34, [row[column] for column in columns],
                      .34, color=COLORS[method], label=name)
        ax.bar_label(bars, fmt="%.2f", padding=3)
    ax.set_xticks(x, labels)
    ax.set_ylim(0, 1.15)
    ax.grid(axis="y", alpha=.2)
    ax.legend(loc="upper center", ncols=2, bbox_to_anchor=(.5, -.11))


def timelines(rows, truth, alerts, output):
    fig, axes = plt.subplots(3, 2, sharex=True, figsize=(15, 8), layout="constrained")
    for col, station in enumerate(STATIONS):
        records = rows[rows["station_id"].eq(station)]
        scenarios = truth[truth["station_id"].eq(station)]
        for idx, field in enumerate(FIELDS):
            ax = axes[idx, col]
            values = records.dropna(subset=[field])
            breaks = values["timestamp_utc"].diff().dt.total_seconds().gt(9)
            ax.plot(values["timestamp_utc"], values[field].mask(breaks), lw=.55, color="#344155")
            applicable = scenarios[scenarios["field"].eq(field) | scenarios["anomaly_type"].eq("absence")]
            for item in applicable.itertuples():
                ax.axvspan(item.start_utc, item.end_utc, color=SCENARIO_COLORS[item.anomaly_type],
                           alpha=.24, lw=0)
            for method in NAMES:
                match = alerts[(alerts["station_id"].eq(station)) & (alerts["field"].eq(field))
                               & (alerts["detector"].eq(method))]
                ax.scatter(match["timestamp_utc"], match["value"], marker="x" if method == STAT else "+",
                           color=COLORS[method], s=10, linewidths=.7)
            if idx == 0:
                ax.set_title(station)
            ax.set_ylabel(UNITS[idx])
            ax.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))
            ax.grid(alpha=.2)
        axes[-1, col].set_xlabel("Heure UTC")
    handles = [plt.Line2D([0], [0], color=color, lw=6, alpha=.5, label=TYPE_NAMES[kind])
               for kind, color in SCENARIO_COLORS.items()]
    handles += [plt.Line2D([0], [0], marker=marker, linestyle="", color=COLORS[method],
                          label=NAMES[method]) for method, marker in ((STAT, "x"), (FOREST, "+"))]
    fig.legend(handles=handles, loc="outside lower center", ncols=7)
    fig.suptitle("Mesures, vérité terrain et alertes sur le jeu de test")
    finish(fig, output / "series_et_alertes.png")


def genuine_change(rows, truth, alerts, output):
    negative = truth[truth["anomaly_type"].eq("changement_reel")]
    if negative.empty:
        return
    start, end = negative["start_utc"].min(), negative["end_utc"].max()
    lower, upper = start - pd.Timedelta(minutes=2), end + pd.Timedelta(minutes=1)
    fig, axes = plt.subplots(2, 1, sharex=True, figsize=(9, 5), layout="constrained")
    for ax, station in zip(axes, STATIONS):
        observations = rows[rows["station_id"].eq(station) & rows["timestamp_utc"].between(lower, upper)]
        observations = observations.dropna(subset=["temperature_c"])
        ax.plot(observations["timestamp_utc"], observations["temperature_c"], color="#32455e", lw=.9)
        ax.axvspan(start, end, color=SCENARIO_COLORS["changement_reel"], alpha=.22, label="Changement injecté")
        for method, name in NAMES.items():
            subset = alerts[alerts["station_id"].eq(station) & alerts["field"].eq("temperature_c")
                            & alerts["detector"].eq(method) & alerts["timestamp_utc"].between(lower, upper)]
            ax.scatter(subset["timestamp_utc"], subset["value"], label=name, s=12, color=COLORS[method])
        ax.set_ylabel("Température (°C)")
        ax.set_title(station)
        ax.grid(alpha=.25)
    axes[0].legend(loc="upper left", ncols=3, fontsize=9)
    axes[-1].xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))
    axes[-1].set_xlabel("Heure UTC")
    fig.suptitle("Changement environnemental synchronisé sur les deux stations")
    finish(fig, output / "changement_reel.png")


def render_figures(output, measurements, ground_truth):
    results = pd.read_csv(output / "comparaison.csv").query("partition == 'test'")
    fig, ax = plt.subplots(figsize=(7, 4), layout="constrained")
    draw_bars(ax, results.query("unit == 'intervalle'"), ("precision", "recall", "f1"),
              ("Précision", "Rappel", "F1"))
    ax.set_title("Détection par intervalle sur le test")
    finish(fig, output / "comparaison_test.png")

    fig, axes = plt.subplots(1, 2, figsize=(8, 3.7), layout="constrained")
    events = results.query("unit == 'événement'")
    for ax, (method, label) in zip(axes, NAMES.items()):
        row = events[events["detector"].eq(method)].iloc[0]
        matrix = np.array([[row["tn"], row["fp"]], [row["fn"], row["tp"]]], dtype=int)
        rates = matrix / np.maximum(1, matrix.sum(axis=1, keepdims=True))
        ax.imshow(rates, vmin=0, vmax=1, cmap="Blues")
        for y, x in np.ndindex(matrix.shape):
            ax.text(x, y, f"{matrix[y, x]:,}".replace(",", " "), ha="center", va="center",
                    color="white" if rates[y, x] > .55 else "black")
        ax.set_xticks([0, 1], ["Normal", "Anomalie"])
        ax.set_yticks([0, 1], ["Normal", "Anomalie"])
        ax.set_xlabel("Prédit")
        ax.set_ylabel("Observé")
        ax.set_title(label)
    fig.suptitle("Matrices de confusion du test par événement")
    finish(fig, output / "confusions_test.png")

    types = pd.read_csv(output / "par_type.csv").query("partition == 'test'")
    pivot = types.pivot(index="detector", columns="anomaly_type", values="recall").reset_index()
    kinds = ("pic", "derive", "valeur_figee")
    fig, ax = plt.subplots(figsize=(7, 4), layout="constrained")
    draw_bars(ax, pivot, kinds, [TYPE_NAMES[kind] for kind in kinds])
    ax.set_title("Rappel par type d’anomalie sur le test")
    finish(fig, output / "rappel_par_type.png")

    rows = pd.read_csv(measurements, parse_dates=["timestamp_utc"])
    rows = rows[rows["timestamp_utc"].ge(pd.Timestamp(timestamp(TEST_START)))]
    truth = pd.read_csv(ground_truth, parse_dates=["start_utc", "end_utc"]).query("partition == 'test'")
    alerts = pd.read_csv(output / "alertes.csv", parse_dates=["timestamp_utc"]).query("partition == 'test'")
    timelines(rows, truth, alerts, output)
    genuine_change(rows, truth, alerts, output)
