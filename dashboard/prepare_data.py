"""Preparación de datos para el dashboard de taxis amarillos de NYC.

Pasos:
1. Lee un mes de viajes TLC (Parquet). Si no existe localmente, lo descarga.
2. Lee la tabla de zonas (taxi_zone_lookup.csv) y el shapefile de zonas (taxi_zones.zip).
3. Limpia registros inválidos y deriva variables: hora, día de la semana,
   duración (min), distancia (km), velocidad (km/h) y propina (% de la tarifa).
4. Une los viajes con las zonas de origen y destino (distrito y nombre de zona).
5. Reproyecta el shapefile (EPSG:2263, pies) a WGS84 y lo simplifica para el mapa web.

Salidas en dashboard/data/:
- viajes_<mes>.parquet  : viajes limpios con variables derivadas
- zonas.geojson         : polígonos de las 263 zonas de taxi (WGS84)
- zonas.csv             : LocationID, distrito, zona, centroide

Uso:
    python prepare_data.py               # enero de 2024 (por defecto)
    python prepare_data.py --mes 2024-03
"""
from __future__ import annotations

import argparse
import urllib.request
import zipfile
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd

AQUI = Path(__file__).resolve().parent
PROYECTO = AQUI.parent  # proyecto de referencia nyc-taxi-kafka-flink-spark
DATA = AQUI / "data"
RAW = DATA / "raw"

URL_VIAJES = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{mes}.parquet"
URL_LOOKUP = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
URL_SHAPE = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zones.zip"

MILLA_KM = 1.609344
TIPOS_PAGO = {
    1: "Tarjeta de crédito",
    2: "Efectivo",
    3: "Sin cargo",
    4: "Disputa",
    0: "Desconocido",
    5: "Desconocido",
    6: "Viaje anulado",
}
DISTRITOS = {
    "Manhattan": "Manhattan",
    "Brooklyn": "Brooklyn",
    "Queens": "Queens",
    "Bronx": "Bronx",
    "Staten Island": "Staten Island",
    "EWR": "Aeropuerto de Newark (EWR)",
    "Unknown": "Desconocido",
    "N/A": "Desconocido",
}


def obtener(ruta_local: Path, url: str, alternativas: list[Path] = ()) -> Path:
    """Devuelve una copia local del archivo; reutiliza la del proyecto de referencia si existe."""
    for alt in [ruta_local, *alternativas]:
        if alt.exists():
            return alt
    ruta_local.parent.mkdir(parents=True, exist_ok=True)
    print(f"Descargando {url} ...")
    urllib.request.urlretrieve(url, ruta_local)
    return ruta_local


def cargar_zonas() -> tuple[pd.DataFrame, gpd.GeoDataFrame]:
    lookup_csv = obtener(
        RAW / "taxi_zone_lookup.csv", URL_LOOKUP, [PROYECTO / "data/reference/taxi_zone_lookup.csv"]
    )
    lookup = pd.read_csv(lookup_csv)
    lookup["distrito"] = lookup["Borough"].fillna("Unknown").map(DISTRITOS).fillna("Desconocido")
    lookup = lookup.rename(columns={"Zone": "zona"})[["LocationID", "distrito", "zona"]]
    lookup["zona"] = lookup["zona"].fillna("Desconocida")

    shp_zip = obtener(RAW / "taxi_zones.zip", URL_SHAPE)
    # Se descomprime y se lee con pyogrio de forma explícita: en Python 3.8 geopandas 0.13
    # usa fiona por defecto, y las versiones nuevas de fiona no son compatibles con él.
    destino = RAW / "taxi_zones"
    with zipfile.ZipFile(shp_zip) as z:
        shp = next(n for n in z.namelist() if n.endswith(".shp"))
        z.extractall(destino)
    gdf = gpd.read_file(destino / shp, engine="pyogrio")
    # El shapefile tiene LocationID repetidos en unas pocas zonas (polígonos sueltos): disolver.
    gdf = gdf[["LocationID", "geometry"]].dissolve(by="LocationID", as_index=False)
    # Centroides en la proyección original (en pies), luego todo a WGS84.
    cent = gdf.geometry.centroid.to_crs(4326)
    gdf = gdf.to_crs(4326)
    # Simplificación ligera (~20 m) para que el mapa web sea fluido.
    gdf["geometry"] = gdf.geometry.simplify(0.0002, preserve_topology=True)
    gdf["lon"], gdf["lat"] = cent.x.values, cent.y.values
    gdf = gdf.merge(lookup, on="LocationID", how="left")
    return lookup, gdf


def preparar_viajes(mes: str, lookup: pd.DataFrame) -> pd.DataFrame:
    nombre = f"yellow_tripdata_{mes}.parquet"
    ruta = obtener(RAW / nombre, URL_VIAJES.format(mes=mes), [PROYECTO / "data/historical" / nombre])
    cols = [
        "tpep_pickup_datetime", "tpep_dropoff_datetime", "passenger_count", "trip_distance",
        "PULocationID", "DOLocationID", "payment_type", "fare_amount", "tip_amount",
        "tolls_amount", "total_amount",
    ]
    df = pd.read_parquet(ruta, columns=cols)
    n0 = len(df)

    inicio = pd.Timestamp(f"{mes}-01")
    fin = inicio + pd.offsets.MonthBegin(1)
    df["duracion_min"] = (df.tpep_dropoff_datetime - df.tpep_pickup_datetime).dt.total_seconds() / 60
    df["distancia_km"] = df.trip_distance * MILLA_KM
    df["velocidad_kmh"] = df.distancia_km / (df.duracion_min / 60)

    filtro = (
        df.tpep_pickup_datetime.between(inicio, fin, inclusive="left")
        & df.PULocationID.between(1, 263)
        & df.DOLocationID.between(1, 263)
        & df.duracion_min.between(1, 180)
        & df.distancia_km.between(0.1, 150)
        & df.velocidad_kmh.between(1, 110)
        & (df.fare_amount > 0)
        & (df.tip_amount >= 0)
        & (df.total_amount > 0)
    )
    df = df[filtro].copy()

    df["hora"] = df.tpep_pickup_datetime.dt.hour.astype("int8")
    df["dia_semana"] = df.tpep_pickup_datetime.dt.day_of_week.astype("int8")  # 0 = lunes
    df["dia_mes"] = df.tpep_pickup_datetime.dt.day.astype("int8")
    df["propina_pct"] = (df.tip_amount / df.fare_amount * 100).clip(upper=100)
    df["tipo_pago"] = df.payment_type.fillna(0).astype(int).map(TIPOS_PAGO).fillna("Desconocido")
    df["pasajeros"] = df.passenger_count.fillna(0).clip(0, 6).astype("int8")

    # Join con la tabla de zonas (origen y destino).
    z = lookup.set_index("LocationID")
    df["distrito_origen"] = df.PULocationID.map(z.distrito)
    df["zona_origen"] = df.PULocationID.map(z.zona)
    df["distrito_destino"] = df.DOLocationID.map(z.distrito)
    df["zona_destino"] = df.DOLocationID.map(z.zona)

    out = pd.DataFrame({
        "fecha_subida": df.tpep_pickup_datetime,
        "PULocationID": df.PULocationID.astype("int16"),
        "DOLocationID": df.DOLocationID.astype("int16"),
        "distrito_origen": df.distrito_origen.astype("category"),
        "zona_origen": df.zona_origen.astype("category"),
        "distrito_destino": df.distrito_destino.astype("category"),
        "zona_destino": df.zona_destino.astype("category"),
        "hora": df.hora,
        "dia_semana": df.dia_semana,
        "dia_mes": df.dia_mes,
        "pasajeros": df.pasajeros,
        "tipo_pago": df.tipo_pago.astype("category"),
        "duracion_min": df.duracion_min.astype("float32"),
        "distancia_km": df.distancia_km.astype("float32"),
        "velocidad_kmh": df.velocidad_kmh.astype("float32"),
        "tarifa_usd": df.fare_amount.astype("float32"),
        "propina_usd": df.tip_amount.astype("float32"),
        "propina_pct": df.propina_pct.astype("float32"),
        "peajes_usd": df.tolls_amount.astype("float32"),
        "total_usd": df.total_amount.astype("float32"),
    }).reset_index(drop=True)
    print(f"Viajes leídos: {n0:,}  |  válidos tras limpieza: {len(out):,} ({len(out) / n0:.1%})")
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mes", default="2024-01", help="Mes TLC en formato AAAA-MM (por defecto 2024-01)")
    args = ap.parse_args()

    DATA.mkdir(parents=True, exist_ok=True)
    lookup, gdf = cargar_zonas()
    gdf[["LocationID", "distrito", "zona", "geometry"]].to_file(
        DATA / "zonas.geojson", driver="GeoJSON", engine="pyogrio", COORDINATE_PRECISION=5
    )
    gdf[["LocationID", "distrito", "zona", "lon", "lat"]].to_csv(DATA / "zonas.csv", index=False)
    print(f"Zonas en el shapefile: {len(gdf)}")

    viajes = preparar_viajes(args.mes, lookup)
    viajes.to_parquet(DATA / f"viajes_{args.mes}.parquet", index=False)
    print("Listo:", DATA)


if __name__ == "__main__":
    main()
