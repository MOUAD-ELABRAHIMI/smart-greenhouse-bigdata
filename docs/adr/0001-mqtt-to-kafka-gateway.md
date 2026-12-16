# ADR-0001: Passerelle Python MQTT vers Kafka

- **Statut :** Acceptée
- **Date :** 2026-12-14

## Contexte

La spécification impose une chaîne d'ingestion `capteurs -> MQTT (Mosquitto) -> Kafka (mesures_serre)` avec validation du contrat d'événement et routage des messages invalides vers une file de lettres mortes (`mesures_serre_dlq`). Deux approches sont possibles : déployer **Kafka Connect** avec un connecteur MQTT tiers, ou implémenter une **passerelle Python** dédiée utilisant `paho-mqtt` et `kafka-python`.

## Décision

Nous retenons une **passerelle Python dédiée** (`ingestion/gateway/mqtt_to_kafka.py`) embarquée dans un conteneur léger `python:3.11-slim-bookworm`.

## Justification

1. **Contrat de schéma unique :** La passerelle réutilise directement `ingestion/schemas/event.py` (`validate_event`), évitant de dupliquer les règles métier dans des transformations Kafka Connect (SMT) en Java.
2. **Routage DLQ explicite :** Tout JSON malformé, topic MQTT non conforme ou événement invalide est immédiatement encapsulé avec son contexte d'erreur (`mqtt_topic`, `raw_payload`, `error`, `received_at`) et publié dans `mesures_serre_dlq`.
3. **Empreinte mémoire maîtrisée :** Sous Docker Desktop (8 Go de RAM), une passerelle Python consomme ~40 Mo de RAM contre 512 Mo–1 Go pour une JVM Kafka Connect supplémentaire.
4. **Fiabilité de livraison :** Le producteur Kafka est configuré avec `acks="all"`, `retries=5` et `max_in_flight_requests_per_connection=1`, complété par une déduplication sur `event_id` dans la couche Silver Hudi.

## Conséquences

- **Positif :** Tests unitaires rapides avec `pytest`, création automatique des topics avec le nombre de partitions explicite (`KAFKA_PARTITIONS=3`), aucune dépendance JVM additionnelle.
- **Compromis :** Pour un passage à très haut débit (>100k msg/s) en production, il faudrait soit horizontaliser plusieurs instances de la passerelle avec des shared subscriptions MQTT v5, soit migrer vers Kafka Connect distribué.
