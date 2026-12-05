"""Productor Kafka: reproduce viajes reales de taxis amarillos (TLC) como eventos JSON.

Modos de muestreo (variable SAMPLING)
-------------------------------------
balanced   (por defecto) Elige primero la zona de origen con probabilidad proporcional a
           n_zona ** BALANCE_ALPHA y luego un viaje real al azar de esa zona.
             BALANCE_ALPHA = 1    -> distribución real (≈ 90 % Manhattan)
             BALANCE_ALPHA = 0.25 -> ≈ 52 % Manhattan, 19 % Queens, 17 % Brooklyn, 9 % Bronx
             BALANCE_ALPHA = 0    -> todas las zonas con la misma probabilidad
           Como se muestrea con reemplazo, un mismo viaje de una zona poco activa puede
           repetirse (cada envío lleva un event_id distinto).
random     Viajes al azar de todo el periodo, sin reemplazo: respeta la distribución real.
sequential Comportamiento original: los primeros MAX_EVENTS registros en orden de archivo
           (enero empieza en la noche de Año Nuevo: ≈ 95 % Manhattan).

En balanced y random solo se publican viajes válidos: zona de origen 1-263, importe y
distancia no negativos, sin nulos en los campos clave y recogida dentro del mes del archivo.
Cada evento lleva `sampling` y `balance_alpha` para poder filtrar después en el lake / Spark:
los eventos balanceados NO representan la demanda real.

Variables: KAFKA_BOOTSTRAP, EVENTS_PER_SECOND (20), MAX_EVENTS (5000), SAMPLING (balanced),
BALANCE_ALPHA (0.25), SEED (opcional, para reproducir la misma muestra), DATA_DIR.
"""
import glob
import json
import math
import os
import re
import time
import uuid
from datetime import datetime, timezone

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from confluent_kafka import Producer

TOPIC = 'nyc.taxi.trips'
bootstrap = os.getenv('KAFKA_BOOTSTRAP', 'localhost:9092')
rate = max(float(os.getenv('EVENTS_PER_SECOND', '20')), 0.1)
limit = int(os.getenv('MAX_EVENTS', '5000'))
sampling = os.getenv('SAMPLING', 'balanced').strip().lower()
alpha = float(os.getenv('BALANCE_ALPHA', '0.25'))
seed = os.getenv('SEED')
data_dir = os.getenv('DATA_DIR', '/app/data/historical')
CHUNK = int(os.getenv('SAMPLE_CHUNK', '20000'))   # viajes leídos por pasada en balanced/random
required = ['tpep_pickup_datetime', 'tpep_dropoff_datetime', 'PULocationID', 'DOLocationID',
            'total_amount', 'trip_distance']

if sampling not in ('balanced', 'random', 'sequential'):
    raise SystemExit(f'SAMPLING no válido: {sampling} (use balanced, random o sequential)')
files = sorted(glob.glob(os.path.join(data_dir, '*.parquet')))
if not files:
    raise SystemExit('Faltan archivos .parquet en data/historical/')

producer = Producer({'bootstrap.servers': bootstrap, 'client.id': 'nyc-taxi-replay'})
rng = np.random.default_rng(int(seed) if seed else None)
sent = 0


def publish(row: dict, source_file: str) -> None:
    """Convierte un registro a JSON, lo publica y respeta el ritmo EVENTS_PER_SECOND."""
    global sent
    event = {k: (v.isoformat() if isinstance(v, datetime) else
                 (None if isinstance(v, float) and not math.isfinite(v) else v))
             for k, v in row.items()}
    event.update(event_id=str(uuid.uuid4()), ingested_at=datetime.now(timezone.utc).isoformat(),
                 source_file=source_file, replay=True, sampling=sampling,
                 balance_alpha=alpha if sampling == 'balanced' else None)
    payload = json.dumps(event, default=str, allow_nan=False).encode('utf-8')
    while True:
        try:
            producer.produce(TOPIC, key=str(row['PULocationID']).encode(), value=payload)
            break
        except BufferError:
            producer.poll(1)
    producer.poll(0)
    sent += 1
    if sent % 500 == 0:
        print(f'Eventos publicados: {sent}', flush=True)
    time.sleep(1 / rate)


def finish() -> None:
    producer.flush(30)
    print(f'Finalizado: {sent} eventos (muestreo={sampling})', flush=True)
    raise SystemExit(0)


# --------------------------------------------------------------------------------------
# Modo original: lectura secuencial
# --------------------------------------------------------------------------------------
def run_sequential() -> None:
    for file in files:
        pf = pq.ParquetFile(file)
        for batch in pf.iter_batches(batch_size=1024):
            for row in batch.to_pylist():
                if any(row.get(k) is None for k in required):
                    continue
                if not isinstance(row['tpep_pickup_datetime'], datetime):
                    continue
                publish(row, os.path.basename(file))
                if sent >= limit:
                    finish()
    finish()


# --------------------------------------------------------------------------------------
# Modos balanced / random
# --------------------------------------------------------------------------------------
def month_range(path: str):
    m = re.search(r'(\d{4})-(\d{2})', os.path.basename(path))
    if not m:
        return None, None
    start = pd.Timestamp(int(m.group(1)), int(m.group(2)), 1)
    return start, start + pd.offsets.MonthBegin(1)


def build_index():
    """Índice ligero (archivo, fila, zona) de los viajes válidos; lee solo 6 columnas."""
    f_idx, r_idx, zone = [], [], []
    for fi, f in enumerate(files):
        df = pq.read_table(f, columns=required).to_pandas()
        ok = df.notna().all(axis=1) & df.PULocationID.between(1, 263) \
            & (df.total_amount >= 0) & (df.trip_distance >= 0)
        start, end = month_range(f)
        if start is not None:
            ok &= (df.tpep_pickup_datetime >= start) & (df.tpep_pickup_datetime < end)
        rows = np.flatnonzero(ok.to_numpy())
        f_idx.append(np.full(len(rows), fi, dtype=np.int16))
        r_idx.append(rows.astype(np.int64))
        zone.append(df.PULocationID.to_numpy()[rows].astype(np.int16))
        print(f'Indexado {os.path.basename(f)}: {len(rows):,} viajes válidos de {len(df):,}', flush=True)
        del df
    return np.concatenate(f_idx), np.concatenate(r_idx), np.concatenate(zone)


def draw(zone: np.ndarray, n: int) -> np.ndarray:
    """Posiciones (en el índice) de los viajes elegidos, en orden aleatorio."""
    if sampling == 'random':
        return rng.choice(len(zone), size=n, replace=n > len(zone))
    order = np.argsort(zone, kind='stable')
    zones, starts, counts = np.unique(zone[order], return_index=True, return_counts=True)
    p = counts.astype(float) ** alpha
    p /= p.sum()
    k = rng.choice(len(zones), size=n, p=p)
    return order[starts[k] + rng.integers(0, counts[k])]


def print_mix(zone: np.ndarray, picks: np.ndarray) -> None:
    lookup = os.path.join(os.path.dirname(data_dir.rstrip('/')), 'reference', 'taxi_zone_lookup.csv')
    if not os.path.exists(lookup):
        return
    boro = pd.read_csv(lookup).set_index('LocationID')['Borough']
    real = boro.reindex(zone).value_counts(normalize=True)
    muestra = boro.reindex(zone[picks]).value_counts(normalize=True)
    tabla = pd.DataFrame({'real_%': real, 'muestra_%': muestra}).fillna(0).mul(100).round(1)
    print('Distribución por distrito (real del periodo vs. muestra a publicar):', flush=True)
    print(tabla.sort_values('real_%', ascending=False).to_string(), flush=True)


def run_sampled() -> None:
    f_idx, r_idx, zone = build_index()
    picks = draw(zone, limit)
    desc = f'alpha={alpha}' if sampling == 'balanced' else 'sin reemplazo'
    print(f'Muestreo {sampling} ({desc}): {limit:,} eventos de {len(zone):,} viajes válidos', flush=True)
    print_mix(zone, picks)
    pfs = [pq.ParquetFile(f) for f in files]
    # Fila inicial de cada grupo de filas, para leer solo los grupos necesarios.
    rg_start = [np.cumsum([0] + [pf.metadata.row_group(i).num_rows for i in range(pf.num_row_groups)])
                for pf in pfs]
    for c0 in range(0, len(picks), CHUNK):
        chunk = picks[c0:c0 + CHUNK]
        rows_out = [None] * len(chunk)
        cf, cr = f_idx[chunk], r_idx[chunk]
        for fi in np.unique(cf):
            sel = np.flatnonzero(cf == fi)
            rg = np.searchsorted(rg_start[fi], cr[sel], side='right') - 1
            for g in np.unique(rg):
                s = sel[rg == g]
                tbl = pfs[fi].read_row_group(int(g))
                local = cr[s] - rg_start[fi][g]
                for pos, rec in zip(s, tbl.take(local).to_pylist()):
                    rows_out[pos] = (rec, os.path.basename(files[fi]))
                del tbl
        for rec, src in rows_out:            # en el orden aleatorio del sorteo
            publish(rec, src)
    finish()


if __name__ == '__main__':
    print(f'Productor: {limit:,} eventos a {rate:g}/s hacia {TOPIC} ({bootstrap}), muestreo={sampling}',
          flush=True)
    run_sequential() if sampling == 'sequential' else run_sampled()
