# Questions globales d’oral

1. **Quel est le flux complet ?** Simulator → Kafka → Bronze MinIO → Spark → Silver/Gold Hudi → Airflow → dashboard.
2. **Pourquoi séparer Bronze, Silver et Gold ?** Pour préserver le brut, nettoyer séparément et servir des indicateurs adaptés à la lecture.
3. **Pourquoi Hudi ?** Pour gérer des tables lakehouse avec clés, upserts et historique.
4. **Pourquoi Airflow ?** Pour ordonnancer, dépendre, réessayer et observer les traitements.
5. **Quelle est la limite ML ?** Les données simulées ne représentent pas toutes les dynamiques agronomiques réelles.
6. **Quand déclarer le projet terminé ?** Après exécution et preuve des tests unitaires, intégration et end-to-end.
7. **Que faire si Gold est vide ?** Inspecter le job Spark, les chemins MinIO, les logs et le statut de l’API.
8. **Pourquoi le dashboard lit Gold ?** Gold contient des sorties prêtes à analyser et évite de refaire le calcul dans l’interface.
9. **Qu’est-ce qu’une upsert ?** Une écriture qui insère un nouvel enregistrement ou remplace la version la plus récente d’une même clé.
10. **Quel est le rôle de Docker Compose ?** Définir les services, leurs réseaux, volumes, ports et dépendances.
