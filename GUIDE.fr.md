# SmartBike · Prévoir la disponibilité des vélos

Une station presque vide risque de laisser des usagers sans vélo. Dans la démonstration, DEMO-01 ne dispose que d’un vélo sur trente et DEMO-02 en compte vingt-neuf. Le système examine le stock, les places libres et le flux prévu pour proposer un transfert.

## Vérifier les résultats sans Docker

Exécuter ces commandes depuis le dossier du projet avec Python 3.11.

```bash
python -m unittest discover -s tests -v
python src/generate_demo.py
python src/offline_baseline.py
```

Le générateur produit 78 277 trajets fictifs sur douze stations. La moyenne historique de référence obtient une erreur absolue moyenne de **1,92 vélo** par station et par demi-heure sur les 4 032 observations de test. Le modèle Random Forest possède sa propre évaluation dans MLflow.

## Observer une recommandation

1. Suivre les [commandes Docker](README.md#run-the-local-integration-demo). Le script de préparation crée des mots de passe locaux distincts et préserve tout fichier .env existant.
2. Dans Airflow, lancer une seule fois le DAG smartbike_end_to_end sur une installation neuve. Il prépare les données, entraîne le modèle et attend une décision récente.
3. Dans Streamlit, comparer le stock actuel et le stock prévu. Vérifier que la quantité proposée respecte les places disponibles et la réserve de la station de départ.
4. Désactiver le scénario avec `docker compose exec collector python /app/src/scenario.py off`. Attendre la collecte suivante, puis comparer les recommandations. Remplacer `off` par `on` pour revenir au scénario initial.
5. Examiner les indicateurs sur Grafana et les erreurs du modèle sur MLflow. Arrêter les services avec `docker compose down`.

Le système propose des transferts. Un responsable décide du trajet et valide les quantités à transporter.
