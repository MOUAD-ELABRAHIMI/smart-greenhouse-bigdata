# ADR-0002: Apache Hudi Merge-on-Read pour Silver, clé composite et compaction

- **Statut :** Acceptée
- **Date :** 2026-12-15

## Contexte

La couche Silver (`silver_sensor_measurements`) reçoit des écritures fréquentes par micro-lots depuis la couche Bronze. Le choix du type de table Hudi (`MERGE_ON_READ` vs `COPY_ON_WRITE`), de la clé d'enregistrement (`recordkey`) et de la politique de compaction détermine la latence d'écriture, la taille des fichiers et l'absence de doublons.

## Décisions

1. **Table Silver en `MERGE_ON_READ` (MoR) :**
   - Chaque micro-lot écrit les mises à jour dans des fichiers journaux delta (`.log.*`) sans réécrire immédiatement les fichiers Parquet de base, réduisant fortement la latence d'ingestion et l'amplification d'écriture.
   - Les tables Gold (`gold_greenhouse_hourly`, `gold_alerts`, `gold_soil_moisture_predictions`) restent en `COPY_ON_WRITE` (CoW) car elles sont agrégées à plus faible volume et optimisées pour des lectures analytiques directes.
   - Le script `lakehouse/hudi/mor_demo.py` est conservé comme démonstration isolée pour le jury.
2. **Clé d'enregistrement composite `measurement_key` :**
   - `measurement_key = concat_ws("|", greenhouse_id, sensor_id, timestamp)` remplace `event_id` comme `hoodie.datasource.write.recordkey.field`, tout en conservant `event_id` comme colonne de traçabilité.
   - Justification : si un capteur ou une passerelle réémet une mesure avec un nouvel `event_id` pour le même `(greenhouse_id, sensor_id, timestamp)`, la clé composite garantit l'unicité physique de la mesure dans Silver.
   - `precombine_ts` est dérivé du timestamp de l'événement (`event_ts`), et le partitionnement suit `event_date` (`hive_style_partitioning=true`).
3. **Politique de compaction :**
   - Compaction en ligne activée (`hoodie.compact.inline=true`) avec `hoodie.compact.inline.max.delta.commits=5` et `hoodie.parquet.small.file.limit=104857600` (100 Mo).
   - Après 5 commits delta, Hudi fusionne les fichiers `.log` dans des fichiers Parquet de base pour préserver les performances de lecture Spark SQL et MLlib.

## Conséquences

- **Positif :** Écritures micro-batch rapides, déduplication idempotente par capteur et horodatage, maîtrise des petits fichiers.
- **Compromis :** Chaque 5e commit déclenche une compaction synchrone dans le job Spark ; en production à plus grande échelle, on basculerait vers une compaction asynchrone dédiée.
