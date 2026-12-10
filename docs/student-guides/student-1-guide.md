# Student 1 — Ingestion Kafka

## Responsabilité

`ingestion/simulator/simulator.py`, `ingestion/schemas/event.py`, `ingestion/producers/kafka_producer.py` et `ingestion/producers/bronze_consumer.py`. Exécuter `docker compose run --rm --no-deps pipeline-api python /opt/smart-greenhouse/ingestion/producers/kafka_producer.py --events 60 --output /opt/smart-greenhouse/data/demo/events.jsonl` pour produire un jeu de démonstration, puis utiliser le producer sans `--output` pour Kafka. Le consumer écrit les messages validés dans Bronze.

## Communication avec les autres modules

Le contrat commun est défini dans `docs/interfaces.md`. La sortie de ce module devient l’entrée du suivant. Aucun résultat d’écran n’est inventé si la donnée Gold est absente.

## Concepts et erreurs courantes

Vérifier les noms de topic, les chemins montés, les credentials MinIO et les versions Spark/Hudi. Une erreur de schéma doit être corrigée à la frontière du module et signalée dans le rapport de tests.

## Questions d’oral

1. **Qu’est-ce qu’un producer Kafka ?** — Un programme qui publie des messages dans un topic.
2. **Qu’est-ce qu’un consumer ?** — Un programme qui lit les messages d’un topic.
3. **Pourquoi Kafka ?** — Il découple la production et le traitement et conserve les événements.
4. **Qu’est-ce qu’un topic ?** — Un flux nommé de messages organisé en partitions.
5. **Qu’est-ce qu’une partition ?** — Une portion ordonnée d’un topic distribuable.
6. **Pourquoi une clé greenhouse_id ?** — Elle regroupe les événements d’une serre dans la même partition logique.
7. **Pourquoi JSON ?** — Il est lisible et adapté au contrat partagé.
8. **Comment valider un événement ?** — On vérifie les champs, le type de capteur, l’unité et le timestamp.
9. **Comment simuler une anomalie ?** — Le simulateur force une humidité du sol sous le seuil.
10. **Que fait le timestamp ?** — Il permet l’ordre, le partitionnement temporel et les agrégations.
11. **Que se passe-t-il en cas d’erreur réseau ?** — Le producer réessaie avec un délai exponentiel.
12. **Pourquoi trois serres ?** — Pour comparer plusieurs entités dans les agrégations et le dashboard.
13. **Comment éviter un secret dans Git ?** — Les secrets sont dans .env, ignoré par Git.
14. **Comment vérifier Kafka ?** — On produit, consomme et vérifie les offsets et les logs.
15. **Quel est le format Bronze ?** — L’événement original est conservé en JSONL dans MinIO.
16. **Pourquoi garder le brut ?** — Pour rejouer le traitement et auditer la donnée.
17. **Pourquoi UTC ?** — Pour éviter les ambiguïtés de fuseau horaire.
18. **Qu’est-ce qu’un consumer group ?** — Un groupe qui répartit la lecture entre consommateurs.
19. **Quelle limite du simulateur ?** — Il produit des données simulées qui ne remplacent pas des capteurs réels.
20. **Comment présenter la démonstration ?** — Lancer le script, montrer Kafka, Bronze, Gold, alerte et dashboard.

## Scénario pratique

Lancer `scripts/demo.ps1`, ouvrir les logs du module, montrer une entrée et une sortie, puis provoquer ou observer l’événement de faible humidité du sol. Expliquer la donnée avec les noms de fichiers et les commandes, sans attribuer à un étudiant des commits qu’il n’a pas réalisés.
