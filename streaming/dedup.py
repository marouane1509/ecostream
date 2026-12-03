"""Détection des doublons (M4).

En MQTT QoS 1, un même message peut arriver plusieurs fois. Un renvoi garde
le même event_id (contrat v1.0, section 6) : on retient donc les event_id
déjà vus pour ignorer les messages répétés.

La mémoire est limitée aux TAILLE_PAR_DEFAUT derniers event_id, sinon elle
grossirait sans fin. Un doublon plus ancien que cette limite (ou arrivé après
un redémarrage du programme) n'est pas détecté ici : il est absorbé en aval
par la base de données (clé primaire event_id, écriture idempotente).
"""

from collections import deque

# 2 stations x 1 mesure toutes les 3 s = 2 400 mesures par heure
# -> 100 000 identifiants couvrent environ 40 heures, pour environ 13 Mo de mémoire
#    (mesuré avec tracemalloc, Python 3.12).
TAILLE_PAR_DEFAUT = 100_000


class MemoireDoublons:
    """Retient les derniers event_id vus pour reconnaître les doublons."""

    def __init__(self, taille_max=TAILLE_PAR_DEFAUT):
        if taille_max < 1:
            raise ValueError("taille_max doit être au moins 1")
        self.taille_max = taille_max
        self.vus = set()        # pour savoir très vite si un identifiant a déjà été vu
        self.ordre = deque()    # pour savoir lequel oublier en premier (le plus ancien)

    def est_doublon(self, event_id):
        """Vrai si event_id a déjà été vu. Sinon, le retient et renvoie Faux."""
        event_id = event_id.lower()  # même UUID écrit en majuscules = même mesure
        if event_id in self.vus:
            return True
        if len(self.ordre) >= self.taille_max:
            self.vus.discard(self.ordre.popleft())  # oublie le plus ancien
        self.vus.add(event_id)
        self.ordre.append(event_id)
        return False

    def __len__(self):
        return len(self.ordre)
