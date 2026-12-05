SET 'execution.checkpointing.interval' = '30 s';
SET 'parallelism.default' = '1';
CREATE TABLE taxi_events (
  event_id STRING,
  tpep_pickup_datetime STRING,
  tpep_dropoff_datetime STRING,
  PULocationID INT,
  DOLocationID INT,
  trip_distance DOUBLE,
  total_amount DOUBLE,
  ingested_at STRING,
  sampling STRING,
  balance_alpha DOUBLE,
  proc_time AS PROCTIME()
) WITH (
 'connector'='kafka', 'topic'='nyc.taxi.trips',
 'properties.bootstrap.servers'='kafka:29092',
 'properties.group.id'='taxi-flink-v2',
 'scan.startup.mode'='earliest-offset',
 'format'='json', 'json.ignore-parse-errors'='true'
);
CREATE TABLE live_metrics (
 window_start TIMESTAMP(3), window_end TIMESTAMP(3),
 pickup_zone INT, trips BIGINT, revenue DOUBLE
) WITH ('connector'='print', 'print-identifier'='FLINK_P2_WINDOW');
CREATE TABLE hourly_patterns (
 pickup_hour BIGINT, weekday_num BIGINT, trips BIGINT
) WITH ('connector'='print', 'print-identifier'='FLINK_P2_HOUR_WEEKDAY');
CREATE TABLE live_top3 (
 window_start TIMESTAMP(3), window_end TIMESTAMP(3),
 pickup_zone INT, trips BIGINT, zone_rank BIGINT
) WITH ('connector'='print', 'print-identifier'='FLINK_P7_TOP3');
-- Salidas para el dashboard en tiempo real (dashboard/realtime). Los topics los crea init-kafka.
-- Un mensaje por viaje válido; processed_at = instante en que Flink lo procesó (mide la latencia).
CREATE TABLE dashboard_trips (
 event_id STRING, ingested_at STRING, pickup_datetime STRING, dropoff_datetime STRING,
 pu_location_id INT, do_location_id INT, trip_distance DOUBLE, total_amount DOUBLE,
 sampling STRING, balance_alpha DOUBLE,
 processed_at TIMESTAMP_LTZ(3)
) WITH (
 'connector'='kafka', 'topic'='nyc.taxi.trips.processed',
 'properties.bootstrap.servers'='kafka:29092',
 'format'='json', 'json.timestamp-format.standard'='ISO-8601'
);
-- Resultado de la ventana tumbling de 1 min por zona (append-only, apto para un topic Kafka).
CREATE TABLE dashboard_window_metrics (
 window_start TIMESTAMP(3), window_end TIMESTAMP(3),
 pu_location_id INT, trips BIGINT, revenue DOUBLE
) WITH (
 'connector'='kafka', 'topic'='nyc.taxi.metrics.window',
 'properties.bootstrap.servers'='kafka:29092',
 'format'='json', 'json.timestamp-format.standard'='ISO-8601'
);
-- Keep queries inline to avoid the Flink 1.20.1 view/planner bug FLINK-37222: "Table planner exception when sql client submit job":
-- The problem stems from reusing views across different TableEnvironment instances inside the SQL Client framework
EXECUTE STATEMENT SET
BEGIN
 INSERT INTO live_metrics
 SELECT window_start,window_end,PULocationID,COUNT(*),SUM(total_amount)
 FROM TABLE(TUMBLE(TABLE taxi_events, DESCRIPTOR(proc_time), INTERVAL '1' MINUTE))
 WHERE PULocationID BETWEEN 1 AND 263 AND total_amount >= 0
  AND tpep_pickup_datetime IS NOT NULL
 GROUP BY window_start,window_end,PULocationID;
 INSERT INTO hourly_patterns
 SELECT HOUR(pickup_ts), DAYOFWEEK(pickup_ts), COUNT(*)
 FROM (
  -- Python isoformat() uses 'T'; SQL timestamp casts expect a space.
  -- Invalid dates become NULL and are excluded by the outer filter.
  SELECT TRY_CAST(REPLACE(tpep_pickup_datetime, 'T', ' ') AS TIMESTAMP(3)) AS pickup_ts
  FROM taxi_events
  WHERE PULocationID BETWEEN 1 AND 263 AND total_amount >= 0
   AND tpep_pickup_datetime IS NOT NULL
 ) WHERE pickup_ts IS NOT NULL
 GROUP BY HOUR(pickup_ts), DAYOFWEEK(pickup_ts);
 INSERT INTO live_top3
 -- String partition keys force regular Top-N instead of unsupported proctime Window Top-N.
 -- Regular Top-N emits changelog updates and retains state for past windows (no TTL).
 SELECT window_start,window_end,PULocationID,trips,zone_rank FROM (
   SELECT window_start,window_end,PULocationID,trips,
   ROW_NUMBER() OVER (PARTITION BY CAST(window_start AS STRING),CAST(window_end AS STRING)
                      ORDER BY trips DESC, PULocationID ASC) AS zone_rank
   FROM (
    SELECT window_start,window_end,PULocationID,COUNT(*) AS trips
    FROM TABLE(TUMBLE(TABLE taxi_events, DESCRIPTOR(proc_time), INTERVAL '1' MINUTE))
    WHERE PULocationID BETWEEN 1 AND 263 AND total_amount >= 0
     AND tpep_pickup_datetime IS NOT NULL
    GROUP BY window_start,window_end,PULocationID
   )
 ) WHERE zone_rank <= 3;
 INSERT INTO dashboard_trips
 SELECT event_id, ingested_at, tpep_pickup_datetime, tpep_dropoff_datetime,
        PULocationID, DOLocationID, trip_distance, total_amount, sampling, balance_alpha, proc_time
 FROM taxi_events
 WHERE PULocationID BETWEEN 1 AND 263 AND total_amount >= 0
  AND tpep_pickup_datetime IS NOT NULL;
 INSERT INTO dashboard_window_metrics
 SELECT window_start,window_end,PULocationID,COUNT(*),SUM(total_amount)
 FROM TABLE(TUMBLE(TABLE taxi_events, DESCRIPTOR(proc_time), INTERVAL '1' MINUTE))
 WHERE PULocationID BETWEEN 1 AND 263 AND total_amount >= 0
  AND tpep_pickup_datetime IS NOT NULL
 GROUP BY window_start,window_end,PULocationID;
END;
