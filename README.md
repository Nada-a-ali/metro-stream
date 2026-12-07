# Metro Operations

**Public dashboard:** Deployment pending. The local dashboard opens at [http://localhost:8501](http://localhost:8501).

Metro Operations simulates a dispatcher monitoring passenger crowding and train headways across six stations on three lines. Station-specific baselines, gradual demand changes, and multi-reading disruptions produce correlated telemetry. The generator emits one event per second and runs until stopped.

```mermaid
flowchart LR
    G[Station simulator] --> P[Python producer]
    P --> K[Kafka metro-station-telemetry]
    K --> A[metro-archive-v1 consumer group]
    K --> B[metro-analytics-v1 consumer group]
    A --> O[(SQLite observations)]
    B --> S[(SQLite station_signals)]
    O --> D[Streamlit dashboard]
    S --> D
```

## Run the pipeline

With Docker and Docker Compose installed, clone the repository and run:

```sh
docker compose up -d --build
```

Open [http://localhost:8501](http://localhost:8501). Allow about a minute for Kafka's first startup. The event count should climb by roughly 60 per minute, and the charts refresh every three seconds. Run `docker compose logs -f` to inspect startup and `docker compose down` to stop the services. Docker volumes retain Kafka data and SQLite rows across restarts. The optional `.env.example` documents the dashboard bind address and port.

## Events and processing

Every event has eight fields. `event_id` is a UUID, `observed_at` is UTC, `station_id` and `station_name` identify the location, `line` is the route category, and `platform_count`, `platform_capacity`, and `headway_seconds` are the measurements. Each field has a matching column in `observations`.

Kafka messages use `station_id` as their key so readings from each station stay in one partition and the analytics consumer sees that station's readings in order. Both groups commit offsets after their SQLite write succeeds. Unique event IDs make duplicate delivery harmless.

The analytics consumer stores measured occupancy and exponentially smoothed occupancy in `station_signals`. Each new reading contributes 25% of the smoothed value. A crowd alert triggers when smoothed occupancy reaches 85% of capacity.

For sequential anomaly detection, the model forecasts the next reading using the station's previous smoothed occupancy. After six readings at a station, a reading at least 15 percentage points above forecast is flagged as an unusual surge. The table stores the forecast, forecast error, and flag. The trend chart overlays flagged readings on the smoothed trend. The two signals answer different operational questions: whether a platform is persistently crowded and whether it just became crowded unusually quickly.

## Outcome

The dashboard displays stored events, reporting stations, mean headway, and active crowd alerts. Its three charts show current occupancy by station, station headways, and the last five minutes of crowd trends and surge flags. For a live demonstration, leave the dashboard open for five minutes and watch the event count and trend update. All displayed measurements are synthetic.

## Deploy to Azure

On an Ubuntu VM with Docker and the Compose plugin, clone the repository and start the stack with `DASHBOARD_BIND=0.0.0.0 docker compose up -d --build`. Allow inbound TCP 8501 in the VM network security group and use the VM's public IP or DNS name at port 8501. Kafka and SQLite stay on the VM. Once verified from a separate browser, replace the deployment status above with the public URL.
