# Dashboard de vistas enlazadas · Taxis amarillos de NYC

Proyecto del curso **Visualización de Datos**. Usa el proyecto `nyc-taxi-kafka-flink-spark`
como referencia (mismos archivos TLC y tabla de zonas) sin modificarlo: todo vive en esta
carpeta `dashboard/`.

- **Datos:** viajes de taxis amarillos de la TLC, **enero de 2024** (2.964.624 viajes; 2.829.701 válidos tras la limpieza).
- **Tipo de dato:** multivariado y espacial.
- **Vista obligatoria:** mapa coroplético por zona de taxi (263 zonas del shapefile oficial).

## Cómo ejecutarlo

```powershell
cd dashboard
python -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
.venv\Scripts\python prepare_data.py          # un mes; por defecto 2024-01  (opcional: --mes 2024-03)
.venv\Scripts\python app.py                   # abrir http://127.0.0.1:8050
```

En Linux (Python ≥ 3.8):

```bash
cd dashboard
python3 -m venv .venv && source .venv/bin/activate
python -m pip install -r requirements.txt
python prepare_data.py
HOST=0.0.0.0 PORT=8050 python app.py          # 0.0.0.0 para abrirlo desde otra máquina: http://<ip-del-servidor>:8050
```

Con Docker, desde la raíz del proyecto (servicio `dashboard-static` de `docker-compose.yml`):

```bash
docker compose up -d --build dashboard-static   # abrir http://<ip-del-servidor>:8050
```

El contenedor monta `../data` (Parquet y tabla de zonas del proyecto) y `dashboard/data` (caché).
Si falta `data/viajes_<MES_TLC>.parquet`, ejecuta `prepare_data.py` antes de arrancar; la primera vez
descarga el shapefile de zonas de la TLC, por lo que el servidor necesita salida a internet.
El mapa base es OpenStreetMap (`MAP_STYLE=open-street-map`, valor por defecto también en local).
No requiere API key y se aclara u oscurece según el tema. `MAP_STYLE=carto-positron` sigue
disponible: en el tema oscuro usa `carto-darkmatter`.

`requirements.txt` usa rangos de versiones, no versiones fijas. Está probado con Python 3.8
(dash 4.3.0, plotly 7.1, pandas 2.0.3, geopandas 0.13.2), Python 3.11 y Python 3.14. Si el
servidor tiene un Python más nuevo (`python3.11 --version`), conviene crear el venv con él:
recibe versiones más recientes y con soporte de seguridad, porque Python 3.8 ya no tiene soporte.

`prepare_data.py` reutiliza `../data/historical/yellow_tripdata_2024-01.parquet` y
`../data/reference/taxi_zone_lookup.csv` si existen; si no, los descarga de la página de la TLC.
El shapefile `taxi_zones.zip` se descarga de la misma página
(<https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page>). Las salidas quedan en
`dashboard/data/` (ignorado por git).

## Herramienta elegida: Plotly Dash

- Plotly entrega los eventos que exige el enunciado: **clic** (`clickData`) y **selección con
  rectángulo o lazo** (`selectedData`), también sobre el mapa.
- Dash conecta esos eventos con callbacks de Python, así que el filtrado cruzado se hace con
  pandas/numpy sobre los 2,8 millones de viajes del periodo, no con una muestra.
- El mapa (`Choroplethmap`, MapLibre) no necesita token y acepta el GeoJSON de las zonas.
- Altair/Vega-Lite también enlaza vistas, pero tendría que embeber los datos en el navegador
  (inviable con 2,8 M de filas sin agregar previamente).

## Procesamiento (`prepare_data.py`)

1. **Limpieza:** subida dentro del mes, zonas 1–263, duración 1–180 min, distancia 0,1–150 km,
   velocidad 1–110 km/h, tarifa > 0, propina ≥ 0.
2. **Join con zonas:** `PULocationID` y `DOLocationID` → distrito y nombre de zona
   (`taxi_zone_lookup.csv`); el shapefile se disuelve por `LocationID`, se reproyecta de
   EPSG:2263 (pies) a WGS84 y se simplifica (~20 m) para el mapa web.
3. **Variables derivadas:**

| Variable | Definición | Unidad |
|---|---|---|
| `hora` | hora de subida | h (0–23) |
| `dia_semana` | día de la semana de subida | 0 = lunes … 6 = domingo |
| `duracion_min` | bajada − subida | min |
| `distancia_km` | `trip_distance` × 1,609 | km |
| `velocidad_kmh` | distancia / duración | km/h |
| `propina_pct` | propina / tarifa base × 100 (tope 100 %) | % |
| `tipo_pago` | código TLC → texto | Tarjeta, Efectivo, Otros |

> La TLC solo registra propinas pagadas con tarjeta; en efectivo aparecen como 0 %. Por eso la
> propina media del mapa y de los indicadores se calcula solo con pagos con tarjeta.

## Vistas e interacciones

**Indicadores superiores** (se recalculan con los filtros activos): viajes, **importe total (USD,
suma de `total_amount`, con su % del importe del mes)**, tarifa media, propina media con tarjeta,
distancia, duración y velocidad medias.

Las seis vistas aplican **filtrado cruzado**: cada una se dibuja con los filtros de todas las
demás y resalta su propia selección (contorno negro en el tema claro, blanco en el oscuro). Los indicadores superiores y la línea
"Filtros activos" resumen el estado; **Limpiar filtros** lo reinicia.

| # | Vista | Interacción | Qué filtra en las demás |
|---|---|---|---|
| 1 | **Mapa coroplético por zona** (origen o destino; color: viajes, propina %, velocidad, tarifa o duración) | Control **Selección en el mapa**: *Clic / mover* (clic alterna una zona), **Rectángulo** o *Lazo* (eligen todas las zonas cuyo centro queda dentro) | viajes con origen (o destino) en las zonas elegidas |
| 2 | **Mapa de calor hora × día** (viajes) | **Clic** en una celda (otro clic la quita) | viajes de ese día y franja horaria |
| 3 | **Barras por tipo de pago** (viajes y %) | **Clic** en una barra (alterna) | viajes con ese tipo de pago |
| 4 | **Dispersión distancia vs. duración** (muestra aleatoria de hasta 4.000 viajes del filtro actual) | **Rectángulo o lazo** | el filtro se aplica sobre **todos** los viajes, no solo la muestra (polígono del lazo con `shapely`) |
| 5 | **Histograma de propina (%)** apilado por tipo de pago | **Rectángulo horizontal** (rango, ajustado a clases de 2 puntos) | viajes en ese rango de propina |
| 6 | **Sunburst de preguntas de negocio** + **Respuestas rápidas** (mismas vistas que el dashboard en tiempo real) | Pestañas **P1** (distrito → 10 zonas principales, en viajes o importe), **P2** (día → franja → hora) y **P3** (distrito → top 3 zonas, cada distrito con el mismo ángulo). Clic en un sector para ampliarlo | Solo muestra: refleja **todos** los filtros activos y respeta Origen/Destino |

El menú "Color del mapa" y el selector Origen/Destino solo cambian lo que muestra el mapa; no
se cuentan como vínculo entre vistas. Una selección por rectángulo o lazo en el mapa se quita con
**Limpiar filtros** o con clic en cada zona. Doble clic en la dispersión o el histograma borra su
selección.

Ejemplos para explorar:

- Rectángulo en la dispersión sobre viajes de 15–35 km → el mapa se enciende en JFK y LaGuardia.
- Clic en "Efectivo" → el histograma muestra que esos viajes no tienen propina registrada.
- Clic en la celda "Sábado 1 h" y cambio a "Destino" → el mapa muestra adónde van los viajes de la madrugada del sábado.

## Paleta y textos

- **Categórica:** Okabe-Ito (azul `#0072B2`, bermellón `#D55E00`, verde `#009E73`). Validada con
  un simulador de deuteranopía, protanopía y tritanopía: diferencia mínima ΔE OKLab ≥ 11 entre
  pares y contraste ≥ 3:1 sobre blanco.
- **Secuencial:** Viridis (perceptualmente uniforme, legible con daltonismo y en escala de grises).
  El mapa de viajes usa **escala logarítmica**, porque los aeropuertos y Midtown concentran
  órdenes de magnitud más viajes que el resto.
- **Selección:** contorno negro, para no competir con los colores de los datos.
- **Sistema visual común con el dashboard en tiempo real:** `assets/tema.css` es idéntico a
  `realtime/static/tema.css` (cabecera, indicadores, tarjetas, botones segmentados, avisos,
  respuestas y colores de ambos temas). `TEMAS` en `app.py` tiene los mismos valores que
  `realtime/static/tema.js`. `assets/style.css` solo contiene la distribución propia de este dashboard.
- **Tema claro / oscuro** (control arriba a la derecha; se recuerda en el navegador; también
  `?tema=oscuro` en la URL). Los colores
  de datos son los mismos en ambos temas. En el oscuro, Okabe-Ito tiene contraste ≥ 3,3:1 con el
  fondo, y Viridis omite su 12 % más oscuro para que los valores bajos no se confundan con el fondo.
- **Distritos** (sunburst y respuestas): Manhattan `#0072B2`, Queens `#D55E00`, Brooklyn `#009E73`,
  Bronx `#CC79A7`, Staten Island `#E69F00`, Newark `#56B4E9`. Son los mismos que en el dashboard en tiempo real.
- **Rótulos homologados con el dashboard en tiempo real:** cada tarjeta tiene un título (h2) y un
  subtítulo con la instrucción de uso, fuera del gráfico. Importes como `USD 1.234`, porcentajes
  `12,3 %`, horas `18–19 h`, "recogida / origen / destino" y tooltips con el nombre en negrita
  seguido de `n viajes · % del total`. Formato numérico español (1.234,5) también en los ejes.

## Relación con la clase (Semana 4: quadtrees, bundling, cubos)

Las agregaciones de cada vista usan `numpy.bincount` sobre índices discretos (zona, día×hora,
tipo de pago, clase de propina). Es la idea del **cubo de datos**: contar por celda y luego solo
sumar pedazos. Cada interacción responde en ≈ 0,2 s con los 2,8 M de viajes. Extensiones
posibles: precalcular un cubo zona × hora × día × pago para que el tiempo dependa del tamaño del
cubo y no de las filas, o dibujar los flujos origen-destino con *edge bundling*
(`datashader.bundling.hammer_bundle`).

## Archivos

```
dashboard/
├── prepare_data.py     # descarga/lectura, limpieza, join con zonas, variables derivadas
├── app.py              # dashboard Dash (5 vistas enlazadas)
├── assets/style.css    # maquetación
├── requirements.txt
└── data/               # generado: viajes_2024-01.parquet, zonas.geojson, zonas.csv
```
