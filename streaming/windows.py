"""Fenêtres glissantes 1 min / 5 min par station (M5) et politique de retard (M4).

Règles du contrat v1.0 (schemas/README.md, sections 7 et 10) :
- les fenêtres suivent le TEMPS DE L'ÉVÉNEMENT (timestamp_utc), pas l'heure d'arrivée ;
- pour une mesure à l'heure t : fenêtre 1 min = mesures de la même station entre t - 60 s (exclu) et t (inclus),
  fenêtre 5 min = entre t - 300 s et t ;
- statistiques sur température, humidité, pression : n, mean, min, max, std (écart-type de population) ;
  les valeurs null sont exclues, les valeurs « suspect » sont incluses ;
- retard : une mesure plus ancienne que la plus récente déjà acceptée pour sa station est acceptée
  jusqu'à 60 s de retard (et placée à sa bonne place) ; au-delà -> rejet « retard_excessif ».
"""

import statistics
from bisect import insort
from datetime import timedelta

from streaming.validation import MESURES_PRINCIPALES, lire_horodatage

# Nom de la fenêtre dans le message de sortie -> durée en secondes
FENETRES = {"window_1min": 60, "window_5min": 300}

RETARD_MAX = timedelta(seconds=60)

# On garde 5 min + 60 s d'historique : une mesure en retard de 60 s a besoin des 5 min qui la précèdent.
CONSERVATION = timedelta(seconds=max(FENETRES.values())) + RETARD_MAX


def statistiques(valeurs):
    """n, moyenne, min, max, écart-type de population ; None s'il n'y a aucune valeur."""
    if not valeurs:
        return None
    return {
        "n": len(valeurs),
        "mean": statistics.fmean(valeurs),
        "min": min(valeurs),
        "max": max(valeurs),
        "std": statistics.pstdev(valeurs),  # pstdev accepte 1 seule valeur (donne 0)
    }


class FenetresGlissantes:
    """Garde l'historique récent de chaque station et calcule ses fenêtres."""

    def __init__(self):
        self.historique = {}      # station_id -> liste de (heure, mesure), triée par heure
        self.derniere_heure = {}  # station_id -> heure la plus récente déjà acceptée

    def ajouter(self, mesure):
        """Ajoute une mesure déjà validée (et non doublon).

        Renvoie (fenetres, None) si elle est acceptée,
             ou (None, "retard_excessif") si elle arrive avec plus de 60 s de retard.
        fenetres = {"window_1min": {...}, "window_5min": {...}} au format du contrat (section 10).
        """
        station = mesure["station_id"]
        heure = lire_horodatage(mesure["timestamp_utc"])

        # 1) Politique de retard
        derniere = self.derniere_heure.get(station)
        if derniere is not None and derniere - heure > RETARD_MAX:
            return None, "retard_excessif"
        if derniere is None or heure > derniere:
            derniere = heure
            self.derniere_heure[station] = heure

        # 2) Ranger la mesure à sa place (dans l'ordre du temps de l'événement)
        liste = self.historique.setdefault(station, [])
        insort(liste, (heure, mesure), key=lambda element: element[0])

        # 3) Oublier ce qui ne servira plus (mémoire bornée)
        limite = derniere - CONSERVATION
        while liste and liste[0][0] < limite:
            liste.pop(0)

        # 4) Calculer les fenêtres de cette mesure
        return self.calculer(liste, heure), None

    @staticmethod
    def calculer(liste, heure):
        """Statistiques des fenêtres qui se terminent à « heure »."""
        fenetres = {}
        for nom, duree in FENETRES.items():
            debut = heure - timedelta(seconds=duree)
            dans_la_fenetre = [m for h, m in liste if debut < h <= heure]
            fenetre = {"duration_s": duree}
            for champ in MESURES_PRINCIPALES:
                valeurs = [m[champ] for m in dans_la_fenetre if m[champ] is not None]
                fenetre[champ] = statistiques(valeurs)
            fenetres[nom] = fenetre
        return fenetres
