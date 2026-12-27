# SmartBike · Plateforme Data Lakehouse et prédiction de flux en temps réel

[English](README.en.md) · [Guide de démonstration](GUIDE.fr.md) · [Entraînement](src/batch.py) · [Traitement en continu](src/stream.py) · [Résultats](docs/baseline_demo.json)

Quelles stations risquent de manquer de vélos dans les trente prochaines minutes ? SmartBike combine les disponibilités en temps réel avec une **prévision des flux à 30 minutes**. L’application propose des transferts en tenant compte des places libres à destination et du nombre de vélos à conserver au départ.

**Spark · Delta Lake · Kafka · Debezium · MLlib · Airflow · MLflow · Great Expectations · Streamlit · Grafana**

## Reproduire les résultats sans Docker

À la racine du dépôt, exécuter ces commandes avec Python 3.11. Elles utilisent uniquement la bibliothèque standard. Le générateur écrit les trajets fictifs dans `data/demo/trips.csv`.

```bash
python -m unittest discover -s tests -v
python src/generate_demo.py
python src/offline_baseline.py
```

| Données synthétiques | Observations d’entraînement | Observations de test | Erreur absolue moyenne (MAE) | Racine de l’erreur quadratique moyenne (RMSE) |
| --- | ---: | ---: | ---: | ---: |
| 78 277 trajets, 12 stations | 15 552 | 4 032 | 1,9162 | 2,4347 |

Le flux net correspond aux arrivées moins les départs par station et par demi-heure. La méthode de référence calcule la moyenne historique pour chaque station et créneau, en distinguant la semaine du week-end. La période de test commence le 29 janvier 2024.

L’erreur absolue moyenne de **1,92 vélo par station et par demi-heure** concerne cette référence historique. Le [modèle Random Forest](src/batch.py) fait l’objet d’une évaluation distincte dans MLflow.

## Des données aux recommandations

1. **Collecte.** Le [collecteur](src/collector.py) écrit les relevés des stations dans MySQL. Debezium transmet les changements à Kafka.
2. **Qualité des données.** Les traitements par lots et en continu alimentent Delta Lake. La couche Bronze conserve les relevés bruts, Silver regroupe les données validées et Gold fournit les prévisions et recommandations. [Great Expectations](src/sparkutil.py) contrôle la qualité.
3. **Prévision.** Spark MLlib entraîne une forêt aléatoire sur les trajets historiques. MLflow conserve le modèle et ses métriques. Le traitement en continu rapproche les prévisions des dernières disponibilités.
4. **Rééquilibrage.** L’[algorithme de transfert](src/common.py) privilégie les stations en pénurie et celles proches de la saturation, puis tient compte de la distance. Il exclut les stations inactives. L’équipe examine les propositions dans [Streamlit](src/dashboard.py) et décide de la tournée.

## Démonstration avec Docker

Prévoir Docker Compose avec des conteneurs Linux. Une machine équipée de 16 Go de mémoire vive ou plus est recommandée. La première construction des images et le démarrage initial de Spark nécessitent une connexion Internet.

```bash
python init_demo.py
docker compose config --quiet
docker compose up -d --build
```

1. Ouvrir [Airflow](http://127.0.0.1:8080). Se connecter avec `admin` et la valeur de `AIRFLOW_PASSWORD` dans le fichier local `.env`. Sur une installation neuve, lancer une seule fois le traitement [smartbike_end_to_end](dags/smartbike.py). Il attend la publication de données récentes.
2. Consulter les métriques dans [MLflow](http://127.0.0.1:5000) et les transferts dans [Streamlit](http://127.0.0.1:8501). Le scénario initial place un vélo à la station DEMO-01 et 29 à la station DEMO-02.
3. Exécuter `docker compose exec collector python /app/src/scenario.py off`. Attendre la mise à jour suivante et comparer les recommandations. Remplacer `off` par `on` pour rétablir le scénario. Ouvrir [Grafana](http://127.0.0.1:3000) avec `admin` et `GRAFANA_PASSWORD`.
4. Arrêter les services avec `docker compose down`. Les volumes et fichiers locaux persistent. Au redémarrage, conserver les identifiants et utiliser le DAG de supervision pour vérifier le traitement existant.

## Périmètre

Projet académique en équipe. Le mode de démonstration utilise des données synthétiques. Le mode réel dépend d’une source externe et de la correspondance des identifiants de stations. Isoler la démonstration, qui utilise la base d’exemple Debezium et des services locaux aux contrôles d’accès limités. Garder le fichier `.env` privé.
