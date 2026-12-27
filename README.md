# SmartBike · Prévision des flux et rééquilibrage de vélos en libre-service

[English](README.en.md) · [Guide de démonstration](GUIDE.fr.md) · [Résultats de référence](docs/baseline_demo.json)

## Où déplacer les vélos avant la prochaine pointe ?

À 8 h, une station résidentielle n’a plus qu’un vélo. À quelques rues, une autre station n’a plus qu’une place libre. Un usager risque de ne pas pouvoir partir, un autre de ne pas pouvoir rendre son vélo. L’équipe chargée de rééquilibrer le réseau doit choisir où envoyer son véhicule et combien de vélos charger.

Le relevé actuel indique les stations sous tension, mais la situation peut changer pendant le trajet. Déplacer trop de vélos risque de créer une pénurie au point de départ. **Comment anticiper la demande des trente prochaines minutes sans saturer la destination ni vider la station qui fournit les vélos ?**

## Une décision expliquée en chiffres

Dans le scénario de démonstration, DEMO-01 dispose d’un vélo sur 30 et DEMO-02 de 29 sur 30. Pour isoler la logique de transfert, prenons uniquement ces deux stations actives et supposons un flux prévu nul sur chacune pendant la prochaine demi-heure.

| Étape de calcul | Résultat | Interprétation |
| --- | --- | --- |
| Reconstituer une réserve à DEMO-01 | 30 % de 30 = 9 vélos | Il manque 8 vélos pour atteindre cette cible. |
| Protéger le départ à DEMO-02 | 45 % de 30, arrondi au supérieur = 14 vélos | La station peut céder au maximum 15 vélos. |
| Respecter les places disponibles | 29 places libres à DEMO-01 | La destination peut accueillir les 8 vélos demandés. |
| Proposer un transfert | **8 vélos de DEMO-02 vers DEMO-01** | DEMO-01 passerait à 9 vélos et DEMO-02 à 21. |

C’est un exemple de calcul de l’[algorithme de rééquilibrage](src/common.py). En fonctionnement, la prévision, les autres stations et les places disponibles peuvent modifier la recommandation. L’exploitant garde la main sur la tournée.

## Comment la plateforme prépare la décision

SmartBike rapproche deux sources. Les trajets historiques indiquent les habitudes de départ et de retour. Les relevés de station indiquent le nombre de vélos et de places disponibles au dernier passage du collecteur.

| Question métier | Traitement technique |
| --- | --- |
| Qu’est-ce qui vient de changer ? | Le [collecteur](src/collector.py) écrit dans MySQL. Debezium détecte les changements et Kafka les transmet à Spark Structured Streaming. |
| Peut-on exploiter le relevé ? | Les données brutes arrivent dans la couche Bronze du lac de données. Les [contrôles de qualité](src/sparkutil.py) et les règles Spark isolent les lignes invalides. La couche Silver conserve les relevés validés. |
| Combien de vélos vont arriver ou partir ? | Le [traitement historique](src/batch.py) calcule les arrivées moins les départs par demi-heure. Spark MLlib entraîne un modèle Random Forest. MLflow conserve le modèle et ses mesures d’erreur. |
| Quel sera le stock dans 30 minutes ? | Le [traitement en continu](src/stream.py) rapproche le dernier relevé des profils de flux. Il combine les créneaux concernés et limite le stock prévu à la capacité de la station. |
| Où intervenir ? | La couche Gold fournit les résultats au [tableau de bord Streamlit](src/dashboard.py). Les stations inactives sont exclues. Les pénuries, la saturation et la distance guident le choix des transferts. |

[Airflow](dags/smartbike.py) orchestre la préparation et l’entraînement, puis attend un résultat récent du flux. Grafana permet de surveiller le traitement. Lorsque l’historique ne couvre pas une station, l’interface distingue cette situation et le calcul de transfert peut s’appuyer sur le stock observé.

## Comment évaluer la prévision ?

Avant d’ajouter un modèle complexe, il faut savoir ce qu’obtient une méthode simple. Pour chaque station et chaque demi-heure, on prend la moyenne des flux passés en distinguant les jours de semaine du week-end. La période de test est postérieure aux observations utilisées pour calculer cette moyenne.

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

Les [six tests locaux](tests/test_core.py) couvrent notamment la génération des trajets, les transferts, la capacité des stations et l’exclusion des stations inactives. L’impact sur le nombre réel de trajets perdus reste à mesurer sur le terrain.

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