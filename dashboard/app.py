"""Dashboard de vistas enlazadas: viajes de taxis amarillos de NYC (TLC).

Cinco vistas enlazadas por filtrado cruzado (crossfilter): cada vista se dibuja
con los filtros de TODAS las demás vistas y resalta su propia selección.

  1. Mapa coroplético por zona  ............ clic (alterna zona) o lazo/rectángulo (varias zonas)
  2. Mapa de calor hora x día  ............. clic en una celda
  3. Barras por tipo de pago  .............. clic en una barra (alterna)
  4. Dispersión distancia vs. duración  .... selección con rectángulo o lazo
  5. Histograma de propina (%)  ............ selección de un rango con rectángulo

Las agregaciones se hacen con numpy.bincount sobre arreglos en memoria
(idea del "cubo de datos": contar por celda y luego sumar pedazos).

Ejecutar:  python app.py   y abrir http://127.0.0.1:8050
"""
from __future__ import annotations

import json
import os
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import shapely
from dash import Dash, Input, Output, Patch, State, ctx, dcc, html, no_update

AQUI = Path(__file__).resolve().parent
DATA = AQUI / "data"
MES = os.environ.get("MES_TLC", "2024-01")
# Estilo del mapa base. "open-street-map" no requiere API key; "carto-positron" puede mostrar
# "API KEY REQUIRED" cuando se abre desde un dominio/IP no autorizado por CARTO.
MAP_STYLE = os.environ.get("MAP_STYLE", "carto-positron")

# --------------------------------------------------------------------------------------
# Paleta (apta para daltonismo)
#  - Categórica: Okabe-Ito (azul, bermellón, verde), validada para deuteranopía,
#    protanopía y tritanopía (ΔE OKLab >= 11 entre pares).
#  - Secuencial: Viridis (perceptualmente uniforme, legible con daltonismo y en gris).
#  - Selección: contorno negro (neutro, no compite con los colores de datos).
# --------------------------------------------------------------------------------------
GRUPOS_PAGO = ["Tarjeta de crédito", "Efectivo", "Otros"]
COLOR_PAGO = {"Tarjeta de crédito": "#0072B2", "Efectivo": "#D55E00", "Otros": "#009E73"}
SECUENCIAL = "Viridis"
COLOR_SEL = "#111111"
DIAS = ["Lunes", "Martes", "Miércoles", "Jueves", "Viernes", "Sábado", "Domingo"]
FUENTE = "Inter, Segoe UI, Roboto, Helvetica, Arial, sans-serif"

# --------------------------------------------------------------------------------------
# Datos
# --------------------------------------------------------------------------------------
_ruta = DATA / f"viajes_{MES}.parquet"
if not _ruta.exists():
    raise SystemExit(f"No existe {_ruta}. Ejecute primero:  python prepare_data.py --mes {MES}")
df = pd.read_parquet(_ruta)
zonas = pd.read_csv(DATA / "zonas.csv").set_index("LocationID")
with open(DATA / "zonas.geojson", encoding="utf-8") as f:
    GEOJSON = json.load(f)

N = len(df)
PU = df.PULocationID.to_numpy(np.int16)
DO = df.DOLocationID.to_numpy(np.int16)
HORA = df.hora.to_numpy(np.int8)
DIA = df.dia_semana.to_numpy(np.int8)
_grupo = df.tipo_pago.astype(str).map({"Tarjeta de crédito": 0, "Efectivo": 1}).fillna(2)
PAGO = _grupo.to_numpy(np.int8)
DIST = df.distancia_km.to_numpy(np.float32)
DUR = df.duracion_min.to_numpy(np.float32)
VEL = df.velocidad_kmh.to_numpy(np.float32)
PROP = df.propina_pct.to_numpy(np.float32)
TARIFA = df.tarifa_usd.to_numpy(np.float32)
TOTAL = df.total_usd.to_numpy(np.float32)
IMPORTE_MES = float(TOTAL.sum(dtype=np.float64))  # importe total (total_amount) del mes, en USD
TARJETA = PAGO == 0

ZONA_IDS = np.array(sorted(zonas.index), dtype=int)
NZ = 264  # LocationID 1..263
PERM = np.random.default_rng(42).permutation(N)  # orden aleatorio fijo para la muestra del gráfico de dispersión
MUESTRA_DISP = 4000
BIN_PROP = 2.0  # ancho de clase del histograma (puntos porcentuales)
NB_PROP = int(100 / BIN_PROP) + 1  # la última clase recoge el valor 100 %
CLASE_PROP = np.minimum((PROP / BIN_PROP).astype(np.int16), NB_PROP - 1)
MIN_VIAJES_MEDIA = 20  # zonas con menos viajes no muestran promedios (muy ruidosos)

METRICAS = {
    "viajes": "Viajes (n.º)",
    "propina": "Propina media con tarjeta (% de la tarifa)",
    "velocidad": "Velocidad media (km/h)",
    "tarifa": "Tarifa media (USD)",
    "duracion": "Duración media (min)",
}

FILTROS_VACIOS = {"zonas": [], "celda": None, "pago": [], "disp": None, "prop": None}


# --------------------------------------------------------------------------------------
# Utilidades de formato (es: miles con punto, decimales con coma)
# --------------------------------------------------------------------------------------
def fmt(x: float, dec: int = 0) -> str:
    if x is None or (isinstance(x, float) and np.isnan(x)):
        return "–"
    s = f"{x:,.{dec}f}"
    return s.replace(",", "_").replace(".", ",").replace("_", ".")


# --------------------------------------------------------------------------------------
# Filtrado cruzado
# --------------------------------------------------------------------------------------
def mascaras(f: dict, modo: str) -> dict[str, np.ndarray]:
    """Una máscara booleana por vista que tiene selección activa."""
    m: dict[str, np.ndarray] = {}
    if f["zonas"]:
        lut = np.zeros(NZ, dtype=bool)
        lut[f["zonas"]] = True
        m["zonas"] = lut[PU if modo == "origen" else DO]
    if f["celda"] is not None:
        d, h = f["celda"]
        m["celda"] = (DIA == d) & (HORA == h)
    if f["pago"]:
        lut = np.zeros(3, dtype=bool)
        lut[f["pago"]] = True
        m["pago"] = lut[PAGO]
    if f["disp"] is not None:
        s = f["disp"]
        xs, ys = np.asarray(s["x"], float), np.asarray(s["y"], float)
        caja = (DIST >= xs.min()) & (DIST <= xs.max()) & (DUR >= ys.min()) & (DUR <= ys.max())
        if s["tipo"] == "lazo":
            idx = np.flatnonzero(caja)
            poli = shapely.Polygon(np.column_stack([xs, ys]))
            dentro = shapely.contains_xy(poli, DIST[idx], DUR[idx])
            caja = np.zeros(N, dtype=bool)
            caja[idx[dentro]] = True
        m["disp"] = caja
    if f["prop"] is not None:
        lo, hi = f["prop"]  # bordes de clase del histograma
        clase = CLASE_PROP
        m["prop"] = (clase >= round(lo / BIN_PROP)) & (clase < round(hi / BIN_PROP))
    return m


def combinar(m: dict[str, np.ndarray], excepto: str | None = None) -> np.ndarray | None:
    res = None
    for k, v in m.items():
        if k == excepto:
            continue
        res = v if res is None else (res & v)
    return res


def sel(arr: np.ndarray, mask: np.ndarray | None) -> np.ndarray:
    return arr if mask is None else arr[mask]


# --------------------------------------------------------------------------------------
# Figuras
# --------------------------------------------------------------------------------------
def layout_base(**kw) -> dict:
    base = dict(
        font=dict(family=FUENTE, size=12, color="#1f2937"),
        paper_bgcolor="white",
        plot_bgcolor="white",
        margin=dict(l=60, r=20, t=50, b=50),
        separators=",.",
        hoverlabel=dict(bgcolor="white", font_size=12, font_family=FUENTE),
        title=dict(x=0.01, xanchor="left", font=dict(size=15)),
    )
    base.update(kw)
    return base


EJE = dict(showgrid=True, gridcolor="#eceff3", zeroline=False, linecolor="#9ca3af", ticks="outside", tickcolor="#9ca3af")


def datos_mapa(f: dict, m: dict, modo: str, metrica: str):
    mask = combinar(m, "zonas")
    loc = sel(PU if modo == "origen" else DO, mask)
    viajes = np.bincount(loc, minlength=NZ).astype(float)
    if metrica == "viajes":
        # Escala logarítmica: los aeropuertos y Midtown concentran órdenes de magnitud más viajes.
        with np.errstate(divide="ignore"):
            z = np.where(viajes > 0, np.log10(np.maximum(viajes, 1)), np.nan)
    else:
        if metrica == "propina":
            t = sel(TARJETA, mask)
            num = np.bincount(loc[t], weights=sel(PROP, mask)[t], minlength=NZ)
            den = np.bincount(loc[t], minlength=NZ).astype(float)
        else:
            var = {"velocidad": VEL, "tarifa": TARIFA, "duracion": DUR}[metrica]
            num = np.bincount(loc, weights=sel(var, mask), minlength=NZ)
            den = viajes
        with np.errstate(invalid="ignore", divide="ignore"):
            z = num / den
        z[den < MIN_VIAJES_MEDIA] = np.nan
    zz = z[ZONA_IDS]
    custom = np.column_stack([
        zonas.loc[ZONA_IDS, "zona"].values,
        zonas.loc[ZONA_IDS, "distrito"].values,
        [fmt(v) for v in viajes[ZONA_IDS]],
    ])
    return zz, custom


def colorbar_mapa(metrica: str, zz: np.ndarray) -> dict:
    cb = dict(title=dict(text=METRICAS[metrica], side="right"), thickness=12, len=0.85,
              tickvals=None, ticktext=None)
    if metrica == "viajes":
        top = int(np.ceil(np.nanmax(zz))) if np.isfinite(zz).any() else 1
        vals = list(range(0, max(top, 1) + 1))
        cb.update(tickvals=vals, ticktext=[fmt(10 ** v) for v in vals],
                  title=dict(text="Viajes (n.º, escala log.)", side="right"))
    return cb


def hover_mapa(metrica: str) -> str:
    if metrica == "viajes":
        return "<b>%{customdata[0]}</b><br>%{customdata[1]}<br>Viajes: %{customdata[2]}<extra></extra>"
    dec = {"viajes": ",.0f", "propina": ",.1f", "velocidad": ",.1f", "tarifa": ",.2f", "duracion": ",.1f"}[metrica]
    return (
        "<b>%{customdata[0]}</b><br>%{customdata[1]}<br>"
        f"{METRICAS[metrica]}: %{{z:{dec}}}<br>Viajes: %{{customdata[2]}}<extra></extra>"
    )


def figura_mapa(f: dict, m: dict, modo: str, metrica: str) -> go.Figure:
    zz, custom = datos_mapa(f, m, modo, metrica)
    fig = go.Figure()
    fig.add_trace(go.Choroplethmap(
        geojson=GEOJSON, featureidkey="properties.LocationID", locations=ZONA_IDS, z=zz,
        customdata=custom, hovertemplate=hover_mapa(metrica), colorscale=SECUENCIAL,
        marker=dict(opacity=0.8, line=dict(width=0.4, color="white")),
        selected=dict(marker=dict(opacity=0.8)), unselected=dict(marker=dict(opacity=0.8)),
        colorbar=colorbar_mapa(metrica, zz),
        name="zonas",
    ))
    # Capa de resaltado: contorno negro de las zonas seleccionadas.
    sel_ids = f["zonas"]
    fig.add_trace(go.Choroplethmap(
        geojson=GEOJSON, featureidkey="properties.LocationID", locations=sel_ids,
        z=[1] * len(sel_ids), colorscale=[[0, "rgba(0,0,0,0)"], [1, "rgba(0,0,0,0)"]], showscale=False,
        marker=dict(line=dict(width=2.5, color=COLOR_SEL)), hoverinfo="skip", name="selección",
    ))
    fig.update_layout(layout_base(
        title=dict(text=titulo_mapa(modo, metrica), x=0.01, font=dict(size=15)),
        map=dict(style=MAP_STYLE, center=dict(lat=40.705, lon=-73.94), zoom=9.4),
        margin=dict(l=0, r=0, t=45, b=0), uirevision="mapa", clickmode="event", dragmode="pan",
    ))
    return fig


def titulo_mapa(modo: str, metrica: str) -> str:
    return f"Mapa por zona de {'origen' if modo == 'origen' else 'destino'}: {METRICAS[metrica].lower()}"


def figura_calor(f: dict, m: dict) -> go.Figure:
    mask = combinar(m, "celda")
    celda = sel(DIA, mask).astype(np.int32) * 24 + sel(HORA, mask)
    z = np.bincount(celda, minlength=7 * 24).reshape(7, 24)
    fig = go.Figure(go.Heatmap(
        z=z, x=list(range(24)), y=DIAS, colorscale=SECUENCIAL, xgap=1, ygap=1,
        colorbar=dict(title=dict(text="Viajes (n.º)", side="right"), thickness=12),
        hovertemplate="%{y}, %{x}:00–%{x}:59 h<br>Viajes: %{z:,.0f}<extra></extra>",
    ))
    shapes = []
    if f["celda"] is not None:
        d, h = f["celda"]
        shapes.append(dict(type="rect", x0=h - 0.5, x1=h + 0.5, y0=d - 0.5, y1=d + 0.5,
                           line=dict(color=COLOR_SEL, width=3), fillcolor="rgba(0,0,0,0)"))
    fig.update_layout(layout_base(
        title=dict(text="Viajes por hora de subida y día de la semana (clic en una celda)", x=0.01),
        xaxis=dict(EJE, title="Hora de subida (h)", dtick=2, showgrid=False),
        yaxis=dict(EJE, title="", autorange="reversed", showgrid=False),
        shapes=shapes, margin=dict(l=80, r=20, t=50, b=45),
    ))
    return fig


def figura_pago(f: dict, m: dict) -> go.Figure:
    mask = combinar(m, "pago")
    pago = sel(PAGO, mask)
    n = np.bincount(pago, minlength=3)
    t = pago == 0
    prop_tar = sel(PROP, mask)[t].mean() if t.any() else np.nan
    total = n.sum()
    activos = set(f["pago"])
    colores = [COLOR_PAGO[g] for g in GRUPOS_PAGO]
    opac = [1.0 if (not activos or i in activos) else 0.3 for i in range(3)]
    texto = [f"{fmt(v)} ({fmt(100 * v / total if total else 0, 1)} %)" for v in n]
    fig = go.Figure(go.Bar(
        x=n, y=GRUPOS_PAGO, orientation="h", marker=dict(color=colores, opacity=opac,
                                                         line=dict(color=[COLOR_SEL if i in activos else "white" for i in range(3)], width=2)),
        text=texto, textposition="outside", cliponaxis=False, textfont=dict(color="#1f2937"),
        hovertemplate="%{y}<br>Viajes: %{x:,.0f}<extra></extra>",
    ))
    fig.update_layout(layout_base(
        title=dict(text="Viajes por tipo de pago (clic para filtrar)", x=0.01),
        xaxis=dict(EJE, title="Viajes (n.º)", range=[0, max(n.max(), 1) * 1.35]),
        yaxis=dict(EJE, title="", autorange="reversed", showgrid=False),
        margin=dict(l=130, r=20, t=50, b=70), bargap=0.35,
        annotations=[dict(x=1, y=-0.42, xref="paper", yref="paper", xanchor="right", showarrow=False,
                          font=dict(size=11, color="#4b5563"),
                          text=f"Propina media con tarjeta: {fmt(prop_tar, 1)} % de la tarifa · "
                               "la TLC no registra propinas en efectivo")],
    ))
    return fig


def figura_dispersion(f: dict, m: dict) -> go.Figure:
    mask = combinar(m, "disp")
    idx = PERM if mask is None else PERM[mask[PERM]]
    total = len(idx)
    idx = idx[:MUESTRA_DISP]
    fig = go.Figure()
    for i, g in enumerate(GRUPOS_PAGO):
        k = idx[PAGO[idx] == i]
        fig.add_trace(go.Scattergl(
            x=DIST[k], y=DUR[k], mode="markers", name=g,
            marker=dict(color=COLOR_PAGO[g], size=6, opacity=0.55, line=dict(width=0)),
            customdata=np.column_stack([VEL[k], PROP[k]]),
            hovertemplate=("Distancia: %{x:.1f} km<br>Duración: %{y:.0f} min<br>"
                           "Velocidad: %{customdata[0]:.1f} km/h<br>Propina: %{customdata[1]:.0f} %"
                           f"<extra>{g}</extra>"),
        ))
    shapes = []
    s = f["disp"]
    if s is not None:
        if s["tipo"] == "caja":
            shapes.append(dict(type="rect", x0=s["x"][0], x1=s["x"][1], y0=s["y"][0], y1=s["y"][1],
                               line=dict(color=COLOR_SEL, width=2, dash="dot"), fillcolor="rgba(0,0,0,0.04)"))
        else:
            path = "M " + " L ".join(f"{x},{y}" for x, y in zip(s["x"], s["y"])) + " Z"
            shapes.append(dict(type="path", path=path, line=dict(color=COLOR_SEL, width=2, dash="dot"),
                               fillcolor="rgba(0,0,0,0.04)"))
    fig.update_layout(layout_base(
        title=dict(text=f"Distancia vs. duración (muestra de {fmt(len(idx))} de {fmt(total)} viajes; "
                        "seleccione con rectángulo o lazo)", x=0.01, font=dict(size=14)),
        xaxis=dict(EJE, title="Distancia del viaje (km)", range=[0, 40]),
        yaxis=dict(EJE, title="Duración del viaje (min)", range=[0, 90]),
        legend=dict(title="Tipo de pago", orientation="h", y=1.0, yanchor="bottom", x=1, xanchor="right"),
        dragmode="select", shapes=shapes, uirevision=json.dumps(f["disp"]), margin=dict(l=60, r=20, t=70, b=50),
    ))
    return fig


def figura_propina(f: dict, m: dict) -> go.Figure:
    mask = combinar(m, "prop")
    clase = sel(CLASE_PROP, mask)
    pago = sel(PAGO, mask)
    x = np.arange(NB_PROP) * BIN_PROP + BIN_PROP / 2
    fig = go.Figure()
    for i, g in enumerate(GRUPOS_PAGO):
        cnt = np.bincount(clase[pago == i], minlength=NB_PROP)
        fig.add_trace(go.Bar(
            x=x, y=cnt, name=g, marker=dict(color=COLOR_PAGO[g], line=dict(width=0.5, color="white")),
            width=BIN_PROP, hovertemplate=f"{g}<br>Propina: %{{x:.0f}} % ± 1<br>Viajes: %{{y:,.0f}}<extra></extra>",
        ))
    shapes = []
    if f["prop"] is not None:
        lo, hi = f["prop"]
        shapes.append(dict(type="rect", xref="x", yref="paper", x0=lo, x1=hi, y0=0, y1=1,
                           line=dict(color=COLOR_SEL, width=2, dash="dot"), fillcolor="rgba(0,0,0,0.05)"))
    fig.update_layout(layout_base(
        title=dict(text="Distribución de la propina (arrastre para elegir un rango)", x=0.01),
        barmode="stack", bargap=0,
        xaxis=dict(EJE, title="Propina (% de la tarifa)", range=[0, 60], ticksuffix=" %"),
        yaxis=dict(EJE, title="Viajes (n.º, escala log.)", type="log", dtick=1),
        legend=dict(title="Tipo de pago", traceorder="normal", orientation="h", y=1.0, yanchor="bottom", x=1, xanchor="right"),
        dragmode="select", selectdirection="h", shapes=shapes, uirevision=json.dumps(f["prop"]),
        margin=dict(l=60, r=20, t=70, b=50),
    ))
    return fig


def kpis(m: dict) -> list:
    mask = combinar(m)
    n = N if mask is None else int(mask.sum())
    t = sel(TARJETA, mask)

    def media(a, msk=None):
        a = sel(a, mask)
        if msk is not None:
            a = a[msk]
        return float(a.mean()) if len(a) else np.nan

    importe = float(sel(TOTAL, mask).sum(dtype=np.float64))
    items = [
        ("Viajes", fmt(n), f"{fmt(100 * n / N, 1)} % del mes"),
        ("Importe total", usd_compacto(importe), f"{fmt(100 * importe / IMPORTE_MES, 1)} % del importe del mes"),
        ("Tarifa media", f"{fmt(media(TARIFA), 2)} USD", f"total medio {fmt(media(TOTAL), 2)} USD"),
        ("Propina media (tarjeta)", f"{fmt(media(PROP, t), 1)} %", "de la tarifa"),
        ("Distancia media", f"{fmt(media(DIST), 1)} km", ""),
        ("Duración media", f"{fmt(media(DUR), 1)} min", ""),
        ("Velocidad media", f"{fmt(media(VEL), 1)} km/h", ""),
    ]
    return [html.Div([html.Div(t_, className="kpi-t"), html.Div(v, className="kpi-v"), html.Div(s, className="kpi-s")],
                     className="kpi") for t_, v, s in items]


def usd_compacto(x: float) -> str:
    """Importe en USD abreviado para un indicador: 76,35 M USD · 812,4 mil USD · 950 USD."""
    if x >= 1e6:
        return f"{fmt(x / 1e6, 2)} M USD"
    if x >= 1e4:
        return f"{fmt(x / 1e3, 1)} mil USD"
    return f"{fmt(x, 0)} USD"


def describir(f: dict, modo: str) -> list:
    partes = []
    if f["zonas"]:
        nombres = [zonas.loc[z, "zona"] for z in f["zonas"][:3]]
        extra = f" y {len(f['zonas']) - 3} más" if len(f["zonas"]) > 3 else ""
        partes.append(f"Zonas de {modo}: {', '.join(nombres)}{extra}")
    if f["celda"] is not None:
        d, h = f["celda"]
        partes.append(f"{DIAS[d]} {h}:00–{h}:59 h")
    if f["pago"]:
        partes.append("Pago: " + ", ".join(GRUPOS_PAGO[i] for i in f["pago"]))
    if f["disp"] is not None:
        s = f["disp"]
        partes.append(f"Dispersión ({'rectángulo' if s['tipo'] == 'caja' else 'lazo'}): "
                      f"{fmt(min(s['x']), 1)}–{fmt(max(s['x']), 1)} km, {fmt(min(s['y']))}–{fmt(max(s['y']))} min")
    if f["prop"] is not None:
        lo, hi = f["prop"]
        partes.append(f"Propina {fmt(lo)}–{fmt(min(hi, 100))} %" + (" (incluye 100 %)" if hi > 100 else ""))
    if not partes:
        return [html.Span("Sin filtros: se muestran todos los viajes del mes.", className="muted")]
    return [html.B("Filtros activos: ")] + [html.Span(p, className="chip") for p in partes]


# --------------------------------------------------------------------------------------
# App
# --------------------------------------------------------------------------------------
app = Dash(__name__, title="Taxis amarillos de NYC · vistas enlazadas",
           external_scripts=["https://cdn.plot.ly/plotly-locale-es-latest.js"])  # textos de la barra de Plotly en español
server = app.server

_m0 = mascaras(FILTROS_VACIOS, "origen")
CONFIG = {"displaylogo": False, "locale": "es", "scrollZoom": True}
_inicio, _fin = df.fecha_subida.min(), df.fecha_subida.max()

app.layout = html.Div([
    html.Header([
        html.H1("Viajes de taxis amarillos de Nueva York"),
        html.P([
            f"Registros TLC de {_inicio:%d/%m/%Y} a {_fin:%d/%m/%Y} · {fmt(N)} viajes válidos. ",
            "Todas las vistas están enlazadas: un clic o una selección en cualquiera filtra a las demás.",
        ]),
    ]),
    html.Div(kpis(_m0), id="kpis", className="kpis"),
    html.Div([
        html.Div([html.Label("Zonas del mapa por"),
                  dcc.RadioItems(id="modo", value="origen", inline=True,
                                 options=[{"label": " Origen (subida)", "value": "origen"},
                                          {"label": " Destino (bajada)", "value": "destino"}])], className="ctrl"),
        html.Div([html.Label("Color del mapa"),
                  dcc.Dropdown(id="metrica", value="viajes", clearable=False, style={"width": "330px"},
                               options=[{"label": v, "value": k} for k, v in METRICAS.items()])], className="ctrl"),
        html.Button("Limpiar filtros", id="limpiar", n_clicks=0, className="btn"),
    ], className="controles"),
    html.Div(describir(FILTROS_VACIOS, "origen"), id="filtros-texto", className="filtros"),
    html.Div([
        html.Div(dcc.Graph(id="mapa", figure=figura_mapa(FILTROS_VACIOS, _m0, "origen", "viajes"),
                           config=CONFIG, style={"height": "100%"}), className="card mapa"),
        html.Div(dcc.Graph(id="calor", figure=figura_calor(FILTROS_VACIOS, _m0), config=CONFIG,
                           style={"height": "100%"}), className="card calor"),
        html.Div(dcc.Graph(id="pago", figure=figura_pago(FILTROS_VACIOS, _m0), config=CONFIG,
                           style={"height": "100%"}), className="card pago"),
        html.Div(dcc.Graph(id="disp", figure=figura_dispersion(FILTROS_VACIOS, _m0), config=CONFIG,
                           style={"height": "100%"}), className="card disp"),
        html.Div(dcc.Graph(id="prop", figure=figura_propina(FILTROS_VACIOS, _m0), config=CONFIG,
                           style={"height": "100%"}), className="card prop"),
    ], className="grid"),
    html.Footer([
        "Fuente: NYC Taxi & Limousine Commission (TLC), Yellow Taxi Trip Records y Taxi Zone Shapefile. ",
        "Limpieza: duración 1–180 min, distancia 0,1–150 km, velocidad 1–110 km/h, tarifa > 0. ",
        "Propina % = propina / tarifa base × 100 (tope 100 %). Paleta: Okabe-Ito y Viridis (aptas para daltonismo). ",
        "Mapa: clic alterna una zona; con la herramienta lazo o rectángulo de la barra del mapa se eligen varias. ",
        "Doble clic en la dispersión o el histograma borra su selección.",
    ]),
    dcc.Store(id="filtros", data=FILTROS_VACIOS),
], className="page")


# ---- 1) Interacciones -> estado de filtros ----------------------------------------------
@app.callback(
    Output("filtros", "data"),
    Output("mapa", "clickData"), Output("calor", "clickData"), Output("pago", "clickData"),
    Input("mapa", "clickData"), Input("mapa", "selectedData"),
    Input("calor", "clickData"), Input("pago", "clickData"),
    Input("disp", "selectedData"), Input("prop", "selectedData"),
    Input("limpiar", "n_clicks"), Input("modo", "value"),
    State("filtros", "data"),
    prevent_initial_call=True,
)
def actualizar_filtros(clic_mapa, sel_mapa, clic_calor, clic_pago, sel_disp, sel_prop, _n, _modo, f):
    f = dict(f)
    disparo = ctx.triggered_id
    prop_disparo = ctx.triggered[0]["prop_id"] if ctx.triggered else ""

    if disparo == "limpiar":
        f = dict(FILTROS_VACIOS)
    elif disparo == "modo":
        f["zonas"] = []  # las zonas elegidas eran de origen (o destino): se reinician
    elif prop_disparo == "mapa.clickData" and clic_mapa:
        z = int(clic_mapa["points"][0]["location"])
        zs = set(f["zonas"])
        zs.symmetric_difference_update({z})
        f["zonas"] = sorted(zs)
    elif prop_disparo == "mapa.selectedData":
        pts = (sel_mapa or {}).get("points", [])
        f["zonas"] = sorted({int(p["location"]) for p in pts if p.get("curveNumber", 0) == 0 and "location" in p})
    elif disparo == "calor" and clic_calor:
        p = clic_calor["points"][0]
        celda = [DIAS.index(p["y"]), int(p["x"])]
        f["celda"] = None if f["celda"] == celda else celda
    elif disparo == "pago" and clic_pago:
        i = GRUPOS_PAGO.index(clic_pago["points"][0]["y"])
        ps = set(f["pago"])
        ps.symmetric_difference_update({i})
        f["pago"] = sorted(ps)
    elif disparo == "disp":
        if sel_disp and sel_disp.get("range"):
            r = sel_disp["range"]
            f["disp"] = {"tipo": "caja", "x": sorted(r["x"]), "y": sorted(r["y"])}
        elif sel_disp and sel_disp.get("lassoPoints"):
            lp = sel_disp["lassoPoints"]
            f["disp"] = {"tipo": "lazo", "x": lp["x"], "y": lp["y"]}
        elif sel_disp is None:
            f["disp"] = None
        else:
            return no_update, None, None, None
    elif disparo == "prop":
        if sel_prop and sel_prop.get("range"):
            lo, hi = sorted(sel_prop["range"]["x"])
            # Ajustar a clases completas del histograma (cada barra = BIN_PROP puntos).
            lo = max(np.floor(lo / BIN_PROP) * BIN_PROP, 0.0)
            hi = min(np.ceil(hi / BIN_PROP) * BIN_PROP, NB_PROP * BIN_PROP)
            f["prop"] = [float(lo), float(max(hi, lo + BIN_PROP))]
        elif sel_prop is None:
            f["prop"] = None
        else:
            return no_update, None, None, None
    else:
        return no_update, None, None, None
    return f, None, None, None


# ---- 2) Estado de filtros -> todas las vistas --------------------------------------------
@app.callback(
    Output("mapa", "figure"), Output("calor", "figure"), Output("pago", "figure"),
    Output("disp", "figure"), Output("prop", "figure"),
    Output("kpis", "children"), Output("filtros-texto", "children"),
    Input("filtros", "data"), Input("metrica", "value"), Input("modo", "value"),
    prevent_initial_call=True,
)
def redibujar(f, metrica, modo):
    m = mascaras(f, modo)
    zz, custom = datos_mapa(f, m, modo, metrica)
    mapa = Patch()  # solo se envían los valores, no el GeoJSON
    mapa["data"][0]["z"] = zz
    mapa["data"][0]["customdata"] = custom
    mapa["data"][0]["hovertemplate"] = hover_mapa(metrica)
    mapa["data"][0]["colorbar"] = colorbar_mapa(metrica, zz)
    mapa["data"][0]["selectedpoints"] = None
    mapa["data"][1]["locations"] = f["zonas"]
    mapa["data"][1]["z"] = [1] * len(f["zonas"])
    mapa["layout"]["title"]["text"] = titulo_mapa(modo, metrica)
    mapa["layout"]["selections"] = []
    return (mapa, figura_calor(f, m), figura_pago(f, m), figura_dispersion(f, m), figura_propina(f, m),
            kpis(m), describir(f, modo))


if __name__ == "__main__":
    # En un servidor remoto: HOST=0.0.0.0 python app.py
    app.run(debug=False, host=os.environ.get("HOST", "127.0.0.1"), port=int(os.environ.get("PORT", 8050)))
