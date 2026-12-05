# Dashboard en tiempo real · Mapa de viajes por zona de origen

Mapa de NYC donde **cada viaje que Flink valida aparece como un pin** en su zona de origen,
con indicadores que se actualizan en vivo. Complementa al dashboard histórico de `dashboard/app.py`
(enero de 2024, vistas enlazadas): este muestra el flujo *streaming* de la arquitectura.

![captura](captura_realtime.png)

## Tema claro / oscuro y sistema visual común

El control **Tema** (arriba a la derecha) cambia toda la interfaz: el mapa base (OSM aclarado u
oscurecido), el sombreado y los contornos de las zonas, los popups, el sunburst y el panel. La
elección se recuerda en el navegador y también se puede forzar con `?tema=oscuro` o `?tema=claro`
en la URL. El dashboard histórico admite el mismo parámetro.

Los dos dashboards usan el **mismo sistema visual**:

| Pieza | Dashboard en tiempo real | Dashboard histórico |
|---|---|---|
| Interfaz (colores de tema, cabecera, indicadores, tarjetas, botones segmentados, avisos, respuestas) | `static/tema.css` | `assets/tema.css` (**archivo idéntico**) |
| Colores del tema para mapa y gráficos | `static/tema.js` | `TEMAS` en `app.py` (mismos valores) |
| Colores de datos | Okabe-Ito por distrito y franja | los mismos, más Okabe-Ito por tipo de pago y Viridis |

Si se modifica `tema.css`, hay que copiarlo en las dos carpetas.



```
producer/taxi_producer.py ──► Kafka  nyc.taxi.trips
                                  │
                                  ▼
                     Flink  (flink/streaming.sql)
                     · filtra zonas 1–263, importe ≥ 0, fecha no nula
                     · ventana tumbling de 1 min por zona
                                  │
              ┌───────────────────┴────────────────────┐
              ▼                                        ▼
 Kafka nyc.taxi.trips.processed          Kafka nyc.taxi.metrics.window
 (1 mensaje por viaje válido)            (viajes e importe por zona y ventana)
              └───────────────────┬────────────────────┘
                                  ▼
          dashboard/realtime/app.py  (consumidor Kafka + Flask)
                                  │  Server-Sent Events, lotes cada 250 ms
                                  ▼
                 Navegador: MapLibre GL · http://<servidor>:8060
```

El dashboard lee lo que **sale de Flink**, no el topic original: un pin significa "viaje
procesado por Flink". Cada instancia usa un grupo de consumidores propio y no interfiere con
`taxi-flink-v2` ni con `taxi-lake-v1`.

## Qué muestra

| Elemento | Detalle |
|---|---|
| **Pin por viaje** | Cae en el centroide de la zona de origen, con color por distrito (Okabe-Ito) y una onda al llegar. Dura 7 s; al hacer clic se ve origen → destino, la hora de recogida histórica, la distancia, el importe y la latencia. |
| **Rastro de 2 min** | Punto que se desvanece en el lugar de cada viaje reciente. Se puede desactivar. |
| **Sombreado por zona** | Intensidad según los viajes acumulados (escala logarítmica). La zona destella al recibir un viaje y el tooltip muestra su conteo. |
| **Indicadores** | Viajes procesados, viajes en los últimos 60 s, importe acumulado e importe medio, zona más activa y latencia mediana productor → pantalla (y productor → Flink). |
| **Última ventana de Flink** | Total y top 5 de zonas de la última ventana de 1 minuto cerrada por Flink (topic `nyc.taxi.metrics.window`). |
| **Últimos viajes** | Lista en vivo, con un viaje nuevo por segundo como máximo para que se pueda leer (el mapa muestra todos). Al hacer clic, el mapa vuela hasta el viaje. |
| **Sunburst de preguntas de negocio** | Tres vistas sobre los viajes recibidos desde la apertura (ver abajo). Clic en un sector para ampliarlo; se actualiza cada 2 s sin perder el zoom. |
| **Respuestas rápidas** | Texto calculado en vivo que responde P1, P2 y P7. Avisa si la muestra es balanceada, aleatoria o secuencial. |

### Sunburst: P1, P2 y P7

| Vista | Anillos (de dentro hacia fuera) | Qué responde |
|---|---|---|
| **P1 · Distritos y zonas** | Distrito → 10 zonas principales + "Otras zonas". Alterna entre **viajes** e **importe (USD)** | Qué distritos y zonas concentran más viajes e ingresos |
| **P2 · Hora y día** | Día de la semana → franja (madrugada, mañana, tarde, noche) → hora | Cómo varía la demanda por día y hora. Usa la **hora de recogida histórica** de cada viaje |
| **P7 · Top 3 por distrito** | Distrito → sus 3 zonas con más viajes. Todos los distritos tienen el mismo ángulo y el hueco representa el resto de zonas | Cuáles son las tres zonas principales de cada distrito y cuánto concentran |

Con el productor en `SAMPLING=balanced` (por defecto), P1 y P7 muestran una distribución
**deliberadamente repartida**, no la real; el panel lo indica. Para responder con datos
representativos, ejecute `docker compose --profile ingest run --rm -e SAMPLING=random producer`.
El campo `sampling` llega al dashboard a través de Flink, por lo que hay que enviar de nuevo
`flink/streaming.sql` después de actualizarlo.

Si llega una ráfaga (por ejemplo, Flink reprocesa el topic desde el inicio), se envían como
máximo 200 pines por lote; el resto se suma a los contadores y se indica en el mapa.

## Puesta en marcha (Docker, desde la raíz del proyecto)

```bash
# 1. Crear los topics nuevos (init-kafka ahora crea 3 topics)
docker compose up -d kafka init-kafka
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list

# 2. Reiniciar Flink y volver a enviar el job (streaming.sql tiene 2 INSERT nuevos)
docker compose build jobmanager taskmanager
docker compose up -d --force-recreate jobmanager taskmanager
docker compose exec jobmanager ./bin/sql-client.sh -f /opt/flink/usrlib/streaming.sql

# 3. Levantar el dashboard y abrir http://localhost:8060  (o http://10.8.0.30:8060)
docker compose up -d --build dashboard-realtime
docker compose logs -f dashboard-realtime

# 4. Generar viajes
docker compose --profile ingest run --rm producer
```

`streaming.sql` se copia en la imagen de Flink, por eso hay que reconstruir `jobmanager`. Si
ya había un job en ejecución, cancélelo en la Flink UI (http://localhost:8081) antes de enviar el
nuevo. Así no quedan dos jobs compitiendo por el único *slot* del TaskManager.

Comprobar que Flink está publicando:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --topic nyc.taxi.trips.processed --max-messages 3
```

## Probar la interfaz sin Kafka ni Flink

El modo demo genera viajes sintéticos y simula las ventanas. Sirve para revisar la interfaz o
para presentar sin la infraestructura levantada. La interfaz muestra "MODO DEMO".

```bash
cd dashboard/realtime
python -m pip install -r requirements.txt
MODE=demo python app.py              # PowerShell:  $env:MODE="demo"; python app.py
```

## Variables de entorno

| Variable | Valor por defecto | Uso |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `localhost:9092` (`kafka:29092` en Docker) | Broker |
| `TRIPS_TOPIC` | `nyc.taxi.trips.processed` | Viajes validados por Flink |
| `METRICS_TOPIC` | `nyc.taxi.metrics.window` | Ventanas de 1 min |
| `START_OFFSET` | `latest` | `earliest` reproduce todo el topic al arrancar |
| `MODE` | `kafka` | `demo` = viajes sintéticos |
| `BASEMAP` | `osm` | `osm` (OpenStreetMap, sin key), `none` o una URL de teselas `https://…/{z}/{x}/{y}.png` |
| `BASEMAP_ATTRIBUTION` | — | Atribución para una URL propia |
| `PORT` | `8060` | Puerto HTTP |

## Notas de interpretación

- La TLC no publica coordenadas, solo la **zona**. El pin se dibuja en el centroide de la zona con
  un desplazamiento visual de unos ±250 m, que es fijo para cada `event_id` y evita que los pines se tapen.
- La hora del viaje en la lista es la **hora de recogida histórica** (2024). Las ventanas son de
  **tiempo de procesamiento** de Flink, igual que en `live_metrics`: miden el ritmo del replay
  (≈ `EVENTS_PER_SECOND` × 60), no la demanda real de 2024.
- Los contadores empiezan al arrancar el servicio. Reiniciar el contenedor los pone a cero.
- La latencia se calcula con `ingested_at` (productor), `processed_at` (Flink) y el reloj del
  dashboard. En Docker todos los contenedores comparten el reloj del host.
- El mapa base son teselas de **OpenStreetMap**, que no requieren API key. No se usa CARTO porque responde
  "API KEY REQUIRED" fuera de sus dominios autorizados. Se puede cambiar con `BASEMAP` (`none` o una URL XYZ
  propia). El mapa base necesita internet en el navegador; sin él, las zonas y los pines se ven sobre un fondo liso. MapLibre GL 4.7.1 (BSD-3) y Plotly.js 2.35.3 (MIT) van incluidos en `static/vendor/`, así que
  no hacen falta CDNs.
- `static/zonas.csv` y `static/zonas.geojson` salen de `../prepare_data.py` (shapefile oficial de la TLC).
  Se copiaron aquí porque `dashboard/data/` está en `.gitignore`.

## Archivos

```
dashboard/realtime/
├── app.py              # consumidor Kafka + Flask (SSE) + modo demo
├── static/
│   ├── index.html      # estructura
│   ├── tema.css        # sistema visual común (idéntico a dashboard/assets/tema.css)
│   ├── tema.js         # tema claro/oscuro: colores para el mapa y el sunburst
│   ├── realtime.js     # mapa, pines, panel
│   ├── negocio.js      # sunburst P1/P2/P7 y respuestas rápidas
│   ├── realtime.css
│   ├── zonas.csv       # centroides lon/lat por LocationID
│   ├── zonas.geojson   # polígonos de las 263 zonas
│   └── vendor/         # MapLibre GL JS 4.7.1 · Plotly.js 2.35.3
├── Dockerfile
└── requirements.txt
```
