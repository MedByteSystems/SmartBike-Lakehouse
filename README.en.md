# SmartBike · Forecasting demand and redistributing shared bikes

[Français](README.md) · [Demo guide in French](GUIDE.fr.md) · [Baseline results](docs/baseline_demo.json)

## Where should the operations team move bikes before rush hour?

At 8 a.m. one station has a single bike left. A nearby station has just one free dock. A commuter may be unable to start a trip while another may be unable to return a bike. The dispatcher has to choose a pickup location, a destination and a quantity.

The latest count tells the team where pressure is building. The situation can change while a vehicle is on its way. How many bikes can the team move without creating a new shortage at the pickup station?

## Work through one decision

The demo starts with one bike at DEMO-01 and 29 at DEMO-02. Each has 30 docks. To isolate the transfer rule, consider just these two active stations and assume zero predicted net flow at each over the next 30 minutes.

| Decision | Calculation |
| --- | --- |
| Bring DEMO-01 to its target | 30% of capacity gives nine bikes. It needs eight more. |
| Preserve a reserve at DEMO-02 | 45% of capacity rounded up gives 14 bikes. At most 15 can leave. |
| Check available docks | DEMO-01 has 29 free docks and can accept all eight bikes. |
| Suggest a transfer | **Move eight bikes from DEMO-02 to DEMO-01.** They would then hold 21 and nine bikes respectively. |

This illustrates the [transfer rule](src/common.py) with fixed assumptions. Live forecasts, other candidate stations and free docks can change the recommendation. Dispatchers decide the actual route.

## How the forecast reaches the dashboard

Historical trips describe when riders leave and return bikes. Current readings show the latest available stock. Both are necessary to estimate availability on arrival.

1. **Capture changes.** The [collector](src/collector.py) writes readings to MySQL. Debezium sends row changes through Kafka to Spark Structured Streaming.
2. **Validate observations.** Bronze tables keep raw events. [Quality checks](src/sparkutil.py) and Spark rules isolate invalid records. Silver holds valid snapshots in Delta Lake.
3. **Learn demand.** [Batch processing](src/batch.py) calculates arrivals minus departures per station and half hour. Spark MLlib trains a Random Forest and MLflow records the model and metrics.
4. **Project stock.** The [streaming job](src/stream.py) combines the latest count with the relevant half-hour profiles. Predicted availability stays within station capacity. Missing forecast coverage is flagged.
5. **Recommend transfers.** Gold outputs feed the [Streamlit dashboard](src/dashboard.py). The algorithm excludes inactive stations and considers shortages, saturation and distance. It can use observed stock when no forecast is available.

[Airflow](dags/smartbike.py) coordinates preparation and training, then waits for recent output. Grafana supports operational monitoring.

## How to read the results

A model needs an interpretable reference. The offline run asks how well a historical average predicts later observations. The [six local tests](tests/test_core.py) also cover data generation, capacity limits, inactive stations and transfer recommendations. Measuring avoided shortages would require an operational trial.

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