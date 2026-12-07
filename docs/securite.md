# Politique des secrets – EcoStream

Responsable : Asmae (R3). Ce document s'applique à tous les membres de l'équipe.

## 1. Règle d'or

**Aucun mot de passe, aucune clé, aucun nom de Wi-Fi réel dans Git.**

Un dépôt garde tout l'historique. Un secret commité puis supprimé reste visible dans les anciens commits. Il faut alors le considérer comme compromis et le changer.

## 2. Où mettre chaque secret

| Secret | Où il vit | Ce qui va sur Git | Qui |
|---|---|---|---|
| Identifiants PostgreSQL, Kafka, MQTT côté PC | `.env` à la racine | `.env.example`, avec des valeurs factices | Tous |
| Wi-Fi et compte MQTT des ESP32 (Arduino) | `secrets.h` dans le dossier du sketch | `secrets.h.example` | R1 / ESP1 |
| Wi-Fi et compte MQTT des ESP32 (MicroPython) | `config.py` copié sur la carte | une version avec des valeurs factices | R1 / ESP1 |
| Mots de passe Mosquitto du Pi | `/etc/mosquitto/passwd` sur le Pi (créé avec `mosquitto_passwd`) | rien, seulement la procédure | R2 |
| Mot de passe de l'utilisateur du Pi | sur le Pi | rien | R2 |

Tous ces fichiers sont déjà dans `.gitignore` : `.env`, `secrets.h`, `infra/mosquitto/passwd`, `*.pem`, `*.key`.

## 3. Ajouter une nouvelle variable

1. L'ajouter dans **`.env.example`** avec une valeur factice (`changez_moi_...`) et un commentaire.
2. Mettre la vraie valeur dans son propre `.env`.
3. Prévenir l'équipe, car chacun doit mettre à jour son `.env`.
4. Dans le code, lire la variable avec `os.environ.get("NOM")`, jamais avec la valeur écrite en dur.

## 4. Partager un vrai mot de passe dans l'équipe

Le partager en message privé, ou à l'oral pendant une séance. Jamais dans une issue GitHub, un commit, un README ou une capture d'écran du rapport.

## 5. Avant chaque commit

```bash
git status            # .env ou secrets.h ne doivent JAMAIS apparaître
git diff --staged     # relire ce qui part
```

## 6. Si un secret a été commité par erreur

1. **Changer immédiatement le mot de passe** concerné (Mosquitto, PostgreSQL, Wi-Fi…). C'est l'étape qui protège vraiment.
2. Retirer le fichier du suivi : `git rm --cached .env`, puis commiter.
3. Prévenir Marouane, propriétaire du dépôt. Nettoyer l'historique (`git filter-repo`) est possible, mais ne dispense pas de l'étape 1.

## 7. Limites assumées (à écrire dans le rapport)

Ce projet est un labo, et certains choix ne conviendraient pas en production :

- **MQTT sans chiffrement (port 1883).** Les mots de passe circulent en clair sur le réseau local. En production, il faudrait TLS sur le port 8883 (option O5 du sujet).
- **Kafka sans authentification ni chiffrement** (écouteurs `PLAINTEXT`). En production : SASL et TLS.
- **Mosquitto de développement en Docker avec `allow_anonymous true`.** Il sert uniquement aux tests sur PC. Le broker du Pi, utilisé pour le rendu final, impose un mot de passe.
- **Un seul broker Kafka (facteur de réplication 1).** Si la machine tombe, les données sont indisponibles.
- **Secrets dans des fichiers texte** sur chaque poste. En production, on utiliserait un gestionnaire de secrets.
