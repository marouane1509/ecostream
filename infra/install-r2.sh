#!/bin/sh
set -eu

if [ "$(id -u)" -ne 0 ]; then
    printf '%s\n' 'Exécuter cette installation initiale avec sudo sur un Pi de test.' >&2
    exit 1
fi

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
app=/opt/ecostream/mqtt-bridge
settings=/etc/ecostream
broker=/etc/mosquitto/conf.d/ecostream.conf
in_progress="$app/.install-in-progress"

for unit in ecostream-bridge.service ecostream-simulator.service; do
    if systemctl is-active --quiet "$unit"; then
        printf 'Service déjà en cours : %s. Installation annulée.\n' "$unit" >&2
        exit 1
    fi
    if [ ! -f "$in_progress" ] && systemctl cat "$unit" >/dev/null 2>&1; then
        printf 'Service déjà présent : %s. Installation initiale annulée.\n' "$unit" >&2
        exit 1
    fi
done
if [ ! -f "$in_progress" ]; then
    for existing in "$app" "$settings" "$broker"; do
        if [ -e "$existing" ] || [ -L "$existing" ]; then
            printf 'Déploiement ou configuration déjà présent : %s. Installation annulée.\n' "$existing" >&2
            exit 1
        fi
    done
    install -d -m 0755 "$app"
    touch "$in_progress"
fi

install_once() {
    mode=$1
    source=$2
    destination=$3
    if [ -L "$destination" ]; then
        printf 'Lien symbolique inattendu : %s. Installation annulée.\n' "$destination" >&2
        exit 1
    elif [ -e "$destination" ]; then
        if ! cmp -s "$source" "$destination"; then
            printf 'Fichier existant différent : %s. Installation annulée.\n' "$destination" >&2
            exit 1
        fi
    else
        install -m "$mode" "$source" "$destination"
    fi
}

printf '%s\n' 'Installation de Mosquitto et de l’environnement Python.'
apt-get update
apt-get install -y mosquitto mosquitto-clients python3-venv

if ! id ecostream >/dev/null 2>&1; then
    useradd --system --user-group --home-dir /opt/ecostream --shell /usr/sbin/nologin ecostream
fi

install -d -m 0700 "$settings"
for file in bridge.py simulator.py requirements.txt; do
    install_once 0644 "$root/mqtt-bridge/$file" "$app/$file"
done
python3 -m venv "$app/venv"
"$app/venv/bin/python" -m pip install -r "$app/requirements.txt"
for role in bridge simulator; do
    if [ ! -e "$settings/$role.env" ]; then
        install_once 0600 "$root/mqtt-bridge/$role.env.example" "$settings/$role.env"
    fi
    install_once 0644 "$root/infra/systemd/ecostream-$role.service" "/etc/systemd/system/ecostream-$role.service"
done
install_once 0644 "$root/infra/mosquitto/ecostream.fresh-install.conf" "$broker"
systemctl daemon-reload
rm -- "$in_progress"

printf '%s\n' 'Remplir les deux fichiers .env, créer les comptes MQTT et vérifier le broker avant d’activer les services. Voir mqtt-bridge/README.md.'
