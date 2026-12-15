"""Tests unitaires de l'infrastructure R3 (aucun service necessaire).
Lancer :  python -m pytest -m "not integration"
"""
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "infra"))

from replay import parse_date_ms, decode_headers, ReplayStats   # noqa: E402
from produce_example import make_message, load_template, DEFAULT_EXAMPLE   # noqa: E402

TOPICS = ["environment.raw", "environment.clean", "environment.alerts", "environment.rejects"]


def read(rel):
    with open(os.path.join(ROOT, rel), encoding="utf-8") as f:
        return f.read()


# ---------- docker-compose ----------
def test_images_versions_figees():
    images = re.findall(r"^\s*image:\s*(\S+)", read("infra/docker-compose.yml"), re.M)
    assert len(images) == 4
    for img in images:
        assert ":" in img and not img.endswith(":latest"), img


def test_kafka_kraft_sans_zookeeper():
    compose = read("infra/docker-compose.yml")
    assert "zookeeper" not in compose.lower().replace("sans zookeeper", "")
    assert 'KAFKA_PROCESS_ROLES: "broker,controller"' in compose
    assert "kafka-data:/var/lib/kafka/data" in compose


def test_postgres_port_5433():
    assert '"${POSTGRES_PORT:-5433}:5432"' in read("infra/docker-compose.yml")


# ---------- scripts de topics ----------
def test_scripts_creent_les_4_topics_idempotents():
    for script in ("infra/create_topics.sh", "infra/create_topics.ps1"):
        text = read(script)
        for t in TOPICS:
            assert t in text, (script, t)
        assert "--if-not-exists" in text


def test_scripts_sh_en_lf():
    for script in ("infra/create_topics.sh", "infra/reset_offsets.sh"):
        with open(os.path.join(ROOT, script), "rb") as f:
            assert b"\r\n" not in f.read(), script


# ---------- secrets ----------
def test_env_jamais_commite():
    ignore = [l.strip() for l in read(".gitignore").splitlines()]
    assert ".env" in ignore and "!.env.example" in ignore
    # secrets.h ignore, quelle que soit la forme (secrets.h, **/secrets.h, esp32/**/secrets.h...)
    assert any(l.endswith("secrets.h") and not l.startswith("#") for l in ignore)


def test_env_example_couvre_les_variables_du_compose():
    compose_vars = set(re.findall(r"\$\{(\w+)", read("infra/docker-compose.yml")))
    example_vars = set(re.findall(r"^(\w+)=", read(".env.example"), re.M))
    assert compose_vars <= example_vars, compose_vars - example_vars


# ---------- replay.py ----------
def test_parse_date():
    assert parse_date_ms("1970-01-01T00:00:01Z") == 1000
    assert parse_date_ms("1970-01-01T00:00:01") == 1000            # sans fuseau = UTC
    assert parse_date_ms("1970-01-01T01:00:01+01:00") == 1000


def test_decode_headers():
    assert decode_headers([("ingestion_ts_utc", b"2026-12-07T10:00:00Z")]) == {
        "ingestion_ts_utc": "2026-12-07T10:00:00Z"}
    assert decode_headers(None) == {}


def test_bilan_doublons_et_stations():
    s = ReplayStats()
    for station, eid, ts in [("station01", "a", "2026-12-07T10:00:03Z"), ("station01", "a", "2026-12-07T10:00:03Z"),
                             ("station01", "a", "2026-12-07T10:00:03Z"), ("station02", "b", "2026-12-07T10:00:00Z")]:
        s.add(0, json.dumps({"station_id": station, "event_id": eid, "timestamp_utc": ts}))
    s.add(1, "pas du json")
    assert s.total == 5 and s.invalid_json == 1
    assert s.duplicates == 2
    assert s.by_station == {"station01": 3, "station02": 1}
    assert (s.first_ts, s.last_ts) == ("2026-12-07T10:00:00Z", "2026-12-07T10:00:03Z")


# ---------- produce_example.py ----------
def test_nouvel_event_id_a_chaque_envoi():
    a = make_message(DEFAULT_EXAMPLE, 0, "2026-12-07T10:00:00.000Z")
    b = make_message(DEFAULT_EXAMPLE, 1, "2026-12-07T10:00:03.000Z")
    assert a["event_id"] != b["event_id"] != DEFAULT_EXAMPLE["event_id"]
    assert b["timestamp_utc"] == "2026-12-07T10:00:03.000Z"
    assert DEFAULT_EXAMPLE["timestamp_utc"] == "2026-12-02T14:03:05Z"   # modele intact


def test_modele_par_defaut_si_fichier_absent(tmp_path):
    assert load_template(str(tmp_path / "absent.json"))["station_id"] == "station01"


def test_exemple_integre_identique_au_contrat_du_depot():
    """Si schemas/example_measurement_v1.json existe, l'exemple integre doit avoir les memes champs."""
    path = os.path.join(ROOT, "schemas", "example_measurement_v1.json")
    if not os.path.exists(path):
        import pytest
        pytest.skip("schemas/example_measurement_v1.json absent")
    with open(path, encoding="utf-8") as f:
        repo = json.load(f)
    assert set(repo) == set(DEFAULT_EXAMPLE)
    assert repo["schema_version"] == DEFAULT_EXAMPLE["schema_version"]
