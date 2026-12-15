#!/usr/bin/env python3
"""Publie périodiquement les disponibilités Vélib' dans Kafka."""

import argparse
import json
import logging
import os
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer
from kafka.errors import KafkaError

STATUS_URL = (
    "https://velib-metropole-opendata.smovengo.cloud/"
    "opendata/Velib_Metropole/station_status.json"
)
DEFAULT_INTERVAL_SECONDS = 60
REQUEST_TIMEOUT_SECONDS = 20
KAFKA_SEND_TIMEOUT_SECONDS = 30
DEFAULT_TOPIC = "velib-stations"

logger = logging.getLogger(__name__)


def poll_once(producer, session, topic):
    """Collecte un instantané et publie un message Kafka par station."""
    try:
        response = session.get(STATUS_URL, timeout=REQUEST_TIMEOUT_SECONDS)
        response.raise_for_status()
    except requests.HTTPError as exc:
        logger.error("Erreur HTTP lors de la collecte Vélib' : %s", exc)
        return False
    except (requests.ConnectionError, requests.Timeout) as exc:
        logger.error("Erreur réseau lors de la collecte Vélib' : %s", exc)
        return False
    except requests.RequestException as exc:
        logger.error("Erreur de requête lors de la collecte Vélib' : %s", exc)
        return False

    try:
        payload = response.json()
    except (requests.exceptions.JSONDecodeError, ValueError) as exc:
        logger.error("Réponse JSON invalide de l'API Vélib' : %s", exc)
        return False

    if not isinstance(payload, dict):
        logger.error("Réponse JSON invalide : l'objet racine doit être un objet.")
        return False
    data = payload.get("data")
    stations = data.get("stations") if isinstance(data, dict) else None
    if not isinstance(stations, list):
        logger.error("Réponse JSON invalide : data.stations doit être une liste.")
        return False

    collected_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    collected_at = collected_at.replace("+00:00", "Z")
    futures = []
    for station in stations:
        if not isinstance(station, dict) or station.get("station_id") is None:
            logger.warning("Station ignorée : objet invalide ou station_id absent.")
            continue
        message = {**station, "collected_at": collected_at}
        try:
            future = producer.send(
                topic,
                key=str(station["station_id"]),
                value=message,
            )
        except KafkaError as exc:
            logger.error("Erreur Kafka lors de l'envoi d'une station : %s", exc)
            return False
        futures.append(future)

    try:
        for future in futures:
            future.get(timeout=KAFKA_SEND_TIMEOUT_SECONDS)
    except KafkaError as exc:
        logger.error("Erreur Kafka lors de la confirmation des messages : %s", exc)
        return False

    logger.info(
        "Collecte publiée : %d station(s), collected_at=%s, topic=%s",
        len(futures),
        collected_at,
        topic,
    )
    return True


def run(producer, session, topic, interval_seconds):
    """Répète la collecte à intervalle régulier jusqu'à interruption."""
    logger.info("Démarrage du producteur Vélib' vers le topic %s.", topic)
    try:
        while True:
            cycle_started = time.monotonic()
            poll_once(producer, session, topic)
            remaining = interval_seconds - (time.monotonic() - cycle_started)
            if remaining > 0:
                time.sleep(remaining)
    except KeyboardInterrupt:
        logger.info("Arrêt du producteur Vélib'.")


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        help="Serveurs Kafka (défaut : KAFKA_BOOTSTRAP_SERVERS ou localhost:9092).",
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("KAFKA_TOPIC", DEFAULT_TOPIC),
        help=f"Topic Kafka (défaut : KAFKA_TOPIC ou {DEFAULT_TOPIC}).",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=float(os.getenv("POLL_INTERVAL_SECONDS", DEFAULT_INTERVAL_SECONDS)),
        help="Intervalle de collecte en secondes (défaut : 60).",
    )
    args = parser.parse_args()
    if args.interval <= 0:
        parser.error("--interval doit être supérieur à zéro.")
    return args


def main():
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(message)s",
    )
    args = parse_args()
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )
    try:
        with requests.Session() as session:
            run(producer, session, args.topic, args.interval)
    finally:
        producer.close()


if __name__ == "__main__":
    main()
