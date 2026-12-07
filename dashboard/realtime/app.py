"""Dashboard en tiempo real: mapa de NYC con un pin por cada viaje procesado por Flink.

Flujo de datos
--------------
    producer/taxi_producer.py  ->  Kafka  nyc.taxi.trips
        -> Flink (flink/streaming.sql: valida y emite)
            -> Kafka  nyc.taxi.trips.processed   (un mensaje por viaje válido)
            -> Kafka  nyc.taxi.metrics.window    (viajes e importe por zona, ventana de 1 min)
                -> ESTE SERVICIO (consumidor Kafka)
                    -> navegador vía Server-Sent Events (/stream)  ->  mapa MapLibre

El servicio no recalcula lo que hace Flink: solo enriquece cada viaje con el nombre y el
centroide de su zona de origen, mantiene contadores desde que arrancó y reenvía los
mensajes al navegador en lotes cada 250 ms.

Variables de entorno
--------------------
    KAFKA_BOOTSTRAP   kafka:29092 (en Docker) | localhost:9092
    TRIPS_TOPIC       nyc.taxi.trips.processed
    METRICS_TOPIC     nyc.taxi.metrics.window
    START_OFFSET      latest (solo viajes nuevos) | earliest (reproduce el topic completo)
    MODE              kafka | demo  (demo genera viajes sintéticos, sin Kafka ni Flink)
    BASEMAP           osm (OpenStreetMap, sin API key) | none (sin mapa base) |
                      URL de teselas XYZ propia, p. ej. https://servidor/{z}/{x}/{y}.png
    BASEMAP_ATTRIBUTION  atribución cuando BASEMAP es una URL propia
    HOST / PORT       0.0.0.0 / 8060

Ejecutar:  python app.py   y abrir http://localhost:8060
"""
from __future__ import annotations

import csv
import hashlib
import json
import os
import queue
import random
import threading
import time
import uuid
from collections import Counter, deque
from datetime import datetime, timedelta, timezone
from pathlib import Path

from flask import Flask, Response, jsonify, send_from_directory

AQUI = Path(__file__).resolve().parent
STATIC = AQUI / "static"

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TRIPS_TOPIC = os.getenv("TRIPS_TOPIC", "nyc.taxi.trips.processed")
METRICS_TOPIC = os.getenv("METRICS_TOPIC", "nyc.taxi.metrics.window")
START_OFFSET = os.getenv("START_OFFSET", "latest")
MODE = os.getenv("MODE", "kafka").lower()
HOST = os.getenv("HOST", "0.0.0.0")
PORT = int(os.getenv("PORT", "8060"))
BASEMAP = os.getenv("BASEMAP", "osm").strip()
BASEMAP_ATTRIBUTION = os.getenv("BASEMAP_ATTRIBUTION", "")


def config_mapa_base() -> dict:
    """Teselas raster sin API key. (CARTO responde 'API KEY REQUIRED' fuera de dominios autorizados.)"""
    if BASEMAP.lower() == "none":
        return {"tiles": [], "attribution": ""}
    if "{z}" in BASEMAP:
        return {"tiles": [BASEMAP], "attribution": BASEMAP_ATTRIBUTION, "maxzoom": 19}
    return {"tiles": ["https://tile.openstreetmap.org/{z}/{x}/{y}.png"],
            "attribution": '© <a href="https://www.openstreetmap.org/copyright" target="_blank">colaboradores de OpenStreetMap</a>',
            "maxzoom": 19}

RECENT_MAX = 400          # viajes recientes que recibe un navegador al conectarse
PUNTOS_MAX = 20000        # puntos (uno por viaje) que persisten en el mapa; los más antiguos salen primero
BATCH_EVERY_S = 0.25      # frecuencia de envío al navegador
BATCH_MAX = 200           # máximo de viajes por lote (el resto solo suma a los contadores)
WINDOWS_KEPT = 10         # ventanas Flink recordadas
AGG_EVERY_S = 2.0         # frecuencia de envío de los agregados del sunburst (P1, P2, P3)

# --------------------------------------------------------------------------------------
# Zonas: centroide (lon/lat), distrito y nombre. Generado por ../prepare_data.py a partir
# del shapefile oficial de la TLC y copiado en static/ para que el servicio sea autónomo.
# --------------------------------------------------------------------------------------
ZONAS: dict[int, dict] = {}
with open(STATIC / "zonas.csv", encoding="utf-8") as f:
    for r in csv.DictReader(f):
        ZONAS[int(r["LocationID"])] = {
            "zona": r["zona"], "distrito": r["distrito"],
            "lon": float(r["lon"]), "lat": float(r["lat"]),
        }


def _parse_ts(value) -> datetime | None:
    """ISO-8601 con o sin zona horaria ('Z', '+00:00'); sin zona se asume UTC."""
    if not value or not isinstance(value, str):
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00").replace(" ", "T"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _jitter(event_id: str, zona_id: int) -> tuple[float, float]:
    """Desplazamiento determinista (~±250 m) para que los pines de una misma zona no se
    superpongan. Es solo visual: el dato real es la zona, no un punto exacto."""
    h = hashlib.blake2b(f"{event_id}:{zona_id}".encode(), digest_size=4).digest()
    return (h[0] / 255 - 0.5) * 0.006, (h[1] / 255 - 0.5) * 0.0045


# --------------------------------------------------------------------------------------
# Estado compartido
# --------------------------------------------------------------------------------------
class Estado:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.inicio = datetime.now(timezone.utc)
        self.total = 0
        self.importe = 0.0
        self.por_zona: Counter[int] = Counter()
        self.recientes: deque[dict] = deque(maxlen=RECENT_MAX)
        self.puntos: deque[list] = deque(maxlen=PUNTOS_MAX)  # [lon, lat, distrito, t] de cada viaje
        self.llegadas: deque[float] = deque()            # instantes (monotonic) de los últimos 60 s
        self.latencias: deque[float] = deque(maxlen=500)  # productor -> dashboard, ms
        self.lat_flink: deque[float] = deque(maxlen=500)  # productor -> salida de Flink, ms
        self.ventanas: dict[str, dict] = {}               # window_end -> {zona: [viajes, importe]}
        # Agregados para las preguntas de negocio (desde la apertura del servicio)
        self.imp_zona: Counter[int] = Counter()           # P1: importe por zona
        self.dia_hora: Counter[tuple[int, int]] = Counter()  # P2: (día 0=lunes, hora) de la inicio histórica
        self.muestreo: Counter[str] = Counter()           # balanced / random / sequential / desconocido
        self.alpha = None
        self.agg_version = 0
        self.agg_enviado = (-1, 0.0)                      # (versión, instante) del último envío
        self.pendientes: list[dict] = []
        self.descartados_lote = 0
        self.puntos_omitidos: list[list] = []  # puntos de los viajes en ráfaga que no caben en el lote
        self.ventanas_nuevas: list[dict] = []
        self.kafka = {"estado": "iniciando", "detalle": ""}
        self.clientes: list[queue.Queue] = []

    # ---- entrada -----------------------------------------------------------------
    def agregar_viaje(self, ev: dict) -> None:
        zid = ev.get("pu_location_id")
        if zid not in ZONAS:
            return
        z = ZONAS[zid]
        dz = ZONAS.get(ev.get("do_location_id"))
        eid = str(ev.get("event_id") or uuid.uuid4())
        dx, dy = _jitter(eid, zid)
        ahora = datetime.now(timezone.utc)
        ing = _parse_ts(ev.get("ingested_at"))
        proc = _parse_ts(ev.get("processed_at"))
        lat_total = (ahora - ing).total_seconds() * 1000 if ing else None
        lat_flink = (proc - ing).total_seconds() * 1000 if (ing and proc) else None
        importe = float(ev.get("total_amount") or 0.0)
        inicio = _parse_ts(ev.get("pickup_datetime"))   # hora local de NYC escrita sin zona
        viaje = {
            "id": eid,
            "zid": zid, "zona": z["zona"], "distrito": z["distrito"],
            "lon": round(z["lon"] + dx, 6), "lat": round(z["lat"] + dy, 6),
            "destino": dz["zona"] if dz else "Desconocido",
            "destino_distrito": dz["distrito"] if dz else "",
            "inicio": ev.get("pickup_datetime"),
            "importe": round(importe, 2),
            "distancia_km": round(float(ev.get("trip_distance") or 0) * 1.609344, 2),
            "lat_ms": round(lat_total) if lat_total is not None else None,
            "lat_flink_ms": round(lat_flink) if lat_flink is not None else None,
            "t": ahora.timestamp(),
        }
        with self.lock:
            self.total += 1
            self.importe += importe
            self.por_zona[zid] += 1
            self.imp_zona[zid] += importe
            if inicio is not None:
                self.dia_hora[(inicio.weekday(), inicio.hour)] += 1
            self.muestreo[str(ev.get("sampling") or "desconocido")] += 1
            if ev.get("balance_alpha") is not None:
                self.alpha = ev.get("balance_alpha")
            self.agg_version += 1
            self.recientes.append(viaje)
            self.puntos.append([viaje["lon"], viaje["lat"], viaje["distrito"], round(viaje["t"], 1)])
            self.llegadas.append(time.monotonic())
            if lat_total is not None and 0 <= lat_total < 3_600_000:
                self.latencias.append(lat_total)
            if lat_flink is not None and 0 <= lat_flink < 3_600_000:
                self.lat_flink.append(lat_flink)
            if len(self.pendientes) < BATCH_MAX:
                self.pendientes.append(viaje)
            else:
                self.descartados_lote += 1
                if len(self.puntos_omitidos) < PUNTOS_MAX:
                    self.puntos_omitidos.append(self.puntos[-1])

    def agregar_ventana(self, m: dict) -> None:
        zid = m.get("pu_location_id")
        fin = str(m.get("window_end"))
        if zid not in ZONAS:
            return
        with self.lock:
            v = self.ventanas.setdefault(fin, {"inicio": str(m.get("window_start")), "zonas": {}})
            v["zonas"][zid] = [int(m.get("trips") or 0), float(m.get("revenue") or 0.0)]
            for k in sorted(self.ventanas)[:-WINDOWS_KEPT]:
                del self.ventanas[k]
            if fin not in [w["fin"] for w in self.ventanas_nuevas]:
                self.ventanas_nuevas.append({"fin": fin})

    # ---- salida ------------------------------------------------------------------
    def _resumen_ventana(self) -> dict | None:
        if not self.ventanas:
            return None
        fin = max(self.ventanas)
        v = self.ventanas[fin]
        top = sorted(v["zonas"].items(), key=lambda kv: (-kv[1][0], kv[0]))[:5]
        return {
            "inicio": v["inicio"], "fin": fin,
            "viajes": sum(x[0] for x in v["zonas"].values()),
            "importe": round(sum(x[1] for x in v["zonas"].values()), 2),
            "zonas_activas": len(v["zonas"]),
            "top": [{"zid": k, "zona": ZONAS[k]["zona"], "distrito": ZONAS[k]["distrito"],
                     "viajes": x[0], "importe": round(x[1], 2)} for k, x in top],
        }

    def _stats(self) -> dict:
        corte = time.monotonic() - 60
        while self.llegadas and self.llegadas[0] < corte:
            self.llegadas.popleft()
        lat = sorted(self.latencias)
        latf = sorted(self.lat_flink)
        top = self.por_zona.most_common(1)
        return {
            "total": self.total,
            "importe": round(self.importe, 2),
            "por_min": len(self.llegadas),
            "lat_p50": round(lat[len(lat) // 2]) if lat else None,
            "lat_flink_p50": round(latf[len(latf) // 2]) if latf else None,
            "zona_top": ({"zona": ZONAS[top[0][0]]["zona"], "viajes": top[0][1]} if top else None),
            "zonas_activas": len(self.por_zona),
            "desde": self.inicio.isoformat(),
            "kafka": self.kafka,
            "modo": MODE,
        }

    def _agregados(self) -> dict:
        """Datos del sunburst: viajes e importe por zona, viajes por día y hora, muestreo."""
        return {
            "zonas": [{"zid": z, "zona": ZONAS[z]["zona"], "distrito": ZONAS[z]["distrito"],
                       "n": n, "imp": round(self.imp_zona[z], 2)} for z, n in self.por_zona.items()],
            "dia_hora": [[d, h, n] for (d, h), n in self.dia_hora.items()],
            "muestreo": dict(self.muestreo),
            "alpha": self.alpha,
        }

    def snapshot(self) -> dict:
        with self.lock:
            self.agg_enviado = (self.agg_version, time.monotonic())
            return {"stats": self._stats(), "recientes": list(self.recientes), "puntos": list(self.puntos),
                    "por_zona": dict(self.por_zona), "ventana": self._resumen_ventana(),
                    "agg": self._agregados()}

    def tomar_lote(self) -> dict | None:
        with self.lock:
            hay_ventana = bool(self.ventanas_nuevas)
            ver, cuando = self.agg_enviado
            hay_agg = self.agg_version != ver and time.monotonic() - cuando >= AGG_EVERY_S
            if not self.pendientes and not hay_ventana and not hay_agg:
                return None
            lote = {"viajes": self.pendientes, "omitidos": self.descartados_lote,
                    "puntos_omitidos": self.puntos_omitidos,
                    "stats": self._stats(), "por_zona": dict(self.por_zona) if hay_ventana else None,
                    "ventana": self._resumen_ventana() if hay_ventana else None,
                    "agg": self._agregados() if hay_agg else None}
            if hay_agg:
                self.agg_enviado = (self.agg_version, time.monotonic())
            self.pendientes, self.descartados_lote, self.ventanas_nuevas = [], 0, []
            self.puntos_omitidos = []
            return lote

    def estado_kafka(self, estado: str, detalle: str = "") -> None:
        with self.lock:
            cambio = self.kafka != {"estado": estado, "detalle": detalle}
            self.kafka = {"estado": estado, "detalle": detalle}
        if cambio:
            print(f"[kafka] {estado} {detalle}", flush=True)

    # ---- clientes SSE --------------------------------------------------------------
    def suscribir(self) -> queue.Queue:
        q: queue.Queue = queue.Queue(maxsize=200)
        with self.lock:
            self.clientes.append(q)
        return q

    def desuscribir(self, q: queue.Queue) -> None:
        with self.lock:
            if q in self.clientes:
                self.clientes.remove(q)

    def difundir(self, tipo: str, datos: dict) -> None:
        msg = f"event: {tipo}\ndata: {json.dumps(datos, ensure_ascii=False)}\n\n"
        with self.lock:
            clientes = list(self.clientes)
        for q in clientes:
            try:
                q.put_nowait(msg)
            except queue.Full:      # navegador lento: se descarta y se reconectará solo
                self.desuscribir(q)


E = Estado()


# --------------------------------------------------------------------------------------
# Hilos de entrada
# --------------------------------------------------------------------------------------
def consumir_kafka() -> None:
    from confluent_kafka import Consumer, KafkaError, KafkaException

    while True:
        try:
            c = Consumer({
                "bootstrap.servers": BOOTSTRAP,
                # Grupo único: cada instancia del dashboard recibe todos los mensajes.
                "group.id": f"taxi-dashboard-{uuid.uuid4().hex[:8]}",
                "auto.offset.reset": START_OFFSET,
                "enable.auto.commit": False,
                "session.timeout.ms": 10000,
            })
            c.subscribe([TRIPS_TOPIC, METRICS_TOPIC])
            E.estado_kafka("conectando", BOOTSTRAP)
            ultimo = time.monotonic()
            while True:
                msg = c.poll(0.5)
                if msg is None:
                    if E.kafka["estado"] == "conectando" and c.assignment():
                        E.estado_kafka("conectado", f"{TRIPS_TOPIC} · {METRICS_TOPIC}")
                    if time.monotonic() - ultimo > 30 and E.kafka["estado"] == "recibiendo":
                        E.estado_kafka("conectado", "sin mensajes nuevos en 30 s")
                    continue
                if msg.error():
                    code = msg.error().code()
                    if code == KafkaError._PARTITION_EOF:
                        continue
                    if code == KafkaError.UNKNOWN_TOPIC_OR_PART:
                        E.estado_kafka("esperando", f"no existe el topic: {msg.topic()} (ejecute init-kafka)")
                        time.sleep(2)
                        continue
                    E.estado_kafka("error", str(msg.error()))
                    continue
                ultimo = time.monotonic()
                try:
                    datos = json.loads(msg.value())
                except (TypeError, ValueError):
                    continue
                if msg.topic() == TRIPS_TOPIC:
                    E.agregar_viaje(datos)
                    if E.kafka["estado"] != "recibiendo":
                        E.estado_kafka("recibiendo", "viajes procesados por Flink")
                else:
                    E.agregar_ventana(datos)
        except KafkaException as ex:
            E.estado_kafka("error", str(ex))
        except Exception as ex:  # noqa: BLE001 - el hilo nunca debe morir
            E.estado_kafka("error", repr(ex))
        try:
            c.close()
        except Exception:  # noqa: BLE001
            pass
        time.sleep(3)


def generar_demo() -> None:
    """Viajes sintéticos (pesos aproximados al histórico) para probar la interfaz sin Kafka."""
    E.estado_kafka("demo", "viajes sintéticos: no provienen de Kafka ni de Flink")
    ids = list(ZONAS)
    pesos = [40 if ZONAS[i]["distrito"] == "Manhattan" else
             (120 if i in (132, 138) else (3 if ZONAS[i]["distrito"] in ("Queens", "Brooklyn") else 1))
             for i in ids]
    for i, z in [(161, 4), (237, 4), (236, 4), (162, 3), (230, 3), (186, 3)]:
        pesos[ids.index(i)] *= z
    tasa = float(os.getenv("EVENTS_PER_SECOND", "20"))
    ventana: Counter[int] = Counter()
    imp_v: Counter[int] = Counter()
    ini_v = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    # Perfil horario aproximado del histórico (P2): pico a las 18 h, mínimo a las 5 h.
    perfil_h = [3.3, 2.3, 1.6, 1.1, 0.7, 0.8, 1.9, 3.5, 4.4, 4.5, 4.7, 5.0, 5.4, 5.6, 5.9, 6.0, 6.2,
                6.9, 7.2, 6.4, 5.8, 5.6, 5.0, 4.1]
    perfil_d = [0.85, 0.97, 1.07, 1.16, 1.08, 1.12, 0.91]
    while True:
        zid = random.choices(ids, pesos)[0]
        aeropuerto = zid in (132, 138)
        dist = random.uniform(9, 20) if aeropuerto else random.lognormvariate(0.4, 0.6)
        importe = round(8 + dist * 4.2 + random.uniform(0, 6) + (5 if aeropuerto else 0), 2)
        ing = datetime.now(timezone.utc) - timedelta(milliseconds=random.uniform(60, 140))
        dia = random.choices(range(91), [perfil_d[(i % 7)] for i in range(91)])[0]   # 1/1/2024 fue lunes
        reloj = datetime(2024, 1, 1) + timedelta(days=dia, hours=random.choices(range(24), perfil_h)[0],
                                                 minutes=random.randint(0, 59), seconds=random.randint(0, 59))
        E.agregar_viaje({
            "event_id": uuid.uuid4().hex, "ingested_at": ing.isoformat(),
            "processed_at": (ing + timedelta(milliseconds=random.uniform(15, 60))).isoformat(),
            "pickup_datetime": reloj.strftime("%Y-%m-%dT%H:%M:%S"),
            "pu_location_id": zid, "do_location_id": random.choices(ids, pesos)[0],
            "trip_distance": round(dist, 2), "total_amount": importe,
            "sampling": "demo",
        })
        ventana[zid] += 1
        imp_v[zid] += importe
        ahora = datetime.now(timezone.utc)
        if ahora - ini_v >= timedelta(minutes=1):
            fin = ini_v + timedelta(minutes=1)
            for k, n in ventana.items():
                E.agregar_ventana({"window_start": ini_v.strftime("%Y-%m-%d %H:%M:%S"),
                                   "window_end": fin.strftime("%Y-%m-%d %H:%M:%S"),
                                   "pu_location_id": k, "trips": n, "revenue": imp_v[k]})
            ventana.clear()
            imp_v.clear()
            ini_v = fin
        time.sleep(random.expovariate(tasa))


def difusor() -> None:
    while True:
        time.sleep(BATCH_EVERY_S)
        lote = E.tomar_lote()
        if lote:
            E.difundir("lote", lote)


# --------------------------------------------------------------------------------------
# Web
# --------------------------------------------------------------------------------------
app = Flask(__name__, static_folder=str(STATIC), static_url_path="/static")


@app.get("/")
def index():
    return send_from_directory(STATIC, "index.html")


@app.get("/config.js")
def config_js():
    js = f"window.MAPA_BASE = {json.dumps(config_mapa_base(), ensure_ascii=False)};"
    return Response(js, mimetype="application/javascript", headers={"Cache-Control": "no-cache"})


@app.get("/api/snapshot")
def api_snapshot():
    return jsonify(E.snapshot())


@app.get("/api/health")
def api_health():
    return jsonify({"ok": True, "kafka": E.kafka, "modo": MODE, "clientes": len(E.clientes)})


@app.get("/stream")
def stream():
    q = E.suscribir()

    def gen():
        try:
            yield "retry: 2000\n\n"
            while True:
                try:
                    yield q.get(timeout=15)
                except queue.Empty:
                    yield ": ping\n\n"       # mantiene viva la conexión a través de proxies
        finally:
            E.desuscribir(q)

    return Response(gen(), mimetype="text/event-stream",
                    headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


def main() -> None:
    fuente = generar_demo if MODE == "demo" else consumir_kafka
    threading.Thread(target=fuente, daemon=True, name="fuente").start()
    threading.Thread(target=difusor, daemon=True, name="difusor").start()
    print(f"Dashboard en tiempo real: http://{HOST}:{PORT}  (modo={MODE}, kafka={BOOTSTRAP}, mapa base={BASEMAP})", flush=True)
    app.run(host=HOST, port=PORT, threaded=True, debug=False, use_reloader=False)


if __name__ == "__main__":
    main()
