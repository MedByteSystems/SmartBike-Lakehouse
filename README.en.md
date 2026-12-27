# SmartBike · Plateforme Data Lakehouse & Prédiction de Flux en Temps Réel

[Français](README.md)

A bike-sharing operator needs to know which stations will run out of bikes and which can supply them. SmartBike combines station updates with **30-minute net flow forecasts** and suggests transfers that preserve a donor reserve and respect available docks.

**Spark · Delta Lake · Kafka · Debezium · MLlib · Airflow · MLflow · Great Expectations · Streamlit · Grafana**

[Guide en français](GUIDE.fr.md) · [Transfer algorithm](src/common.py) · [Training pipeline](src/batch.py) · [Streaming job](src/stream.py) · [Results](docs/baseline_demo.json)

## Reproduce the offline benchmark

From the repository root, run these commands with Python 3.11. They use only the standard library. The generator writes synthetic trips to `data/demo/trips.csv`.

```bash
python -m unittest discover -s tests -v
python src/generate_demo.py
python src/offline_baseline.py
```

| Synthetic dataset | Training rows | Held-out rows | MAE | RMSE |
| --- | ---: | ---: | ---: | ---: |
| 78,277 trips across 12 stations | 15,552 | 4,032 | 1.9162 | 2.4347 |

The target is arrivals minus departures per station per half hour. The baseline takes the historical mean for each station, time slot and weekday/weekend category. The test period starts on 29 January 2024. Both error measures are in bikes per station per slot. The [Spark training job](src/batch.py) evaluates a separate Random Forest and logs its own metrics to MLflow.

## From station changes to decisions

1. **Capture changes.** The [collector](src/collector.py) writes station readings to MySQL. Debezium publishes row changes to Kafka.
2. **Build the lakehouse.** Batch and Structured Streaming jobs write Delta tables. Bronze retains source records, Silver applies validation and Gold serves forecasts and decisions. [Quality checks](src/sparkutil.py) use Great Expectations.
3. **Forecast flows.** Spark MLlib fits a Random Forest on historical trips. MLflow records its metrics and model. Streaming combines incoming availability with the forecast table.
4. **Recommend transfers.** The [heuristic](src/common.py) prioritizes shortages and saturated donors, then uses distance. It excludes inactive stations. Dispatchers review recommendations in [Streamlit](src/dashboard.py). Vehicle routing and dispatch remain outside the model.

## Run the local integration demo

Use Docker Compose with Linux containers on a machine with at least 16 GB of RAM recommended. The first build and Spark startup require internet access. The offline benchmark above is the quickest path on smaller machines.

```bash
python init_demo.py
docker compose config --quiet
docker compose up -d --build
```

1. Open [Airflow](http://127.0.0.1:8080). Sign in as `admin` using `AIRFLOW_PASSWORD` from the generated local `.env`. Trigger [smartbike_end_to_end](dags/smartbike.py) once on a fresh runtime. It waits for recent streaming output.
2. Inspect the run in [MLflow](http://127.0.0.1:5000) and transfers in [Streamlit](http://127.0.0.1:8501). The default scenario gives DEMO-01 one bike and DEMO-02 twenty-nine bikes.
3. Run `docker compose exec collector python /app/src/scenario.py off`. Wait for the next update and compare recommendations. Switch back with `on`. Inspect [Grafana](http://127.0.0.1:3000) using `admin` and `GRAFANA_PASSWORD`.
4. Stop with `docker compose down`. Volumes and runtime files persist. On restart use the monitoring DAG to check the existing run. Keep the same local credentials.

Academic team project. The default data is synthetic. Live mode depends on an external feed and matching station identifiers. Keep this demo isolated. It uses the Debezium sample database and local services with limited access controls. Keep the generated .env private.
