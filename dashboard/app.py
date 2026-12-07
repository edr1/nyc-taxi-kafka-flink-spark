"""Dashboard de vistas enlazadas: viajes de taxis amarillos de NYC (TLC).

Seis vistas enlazadas por filtrado cruzado (crossfilter): cada vista se dibuja
con los filtros de TODAS las demás vistas y resalta su propia selección.

  1. Mapa coroplético por zona  ............ clic (alterna zona) o rectángulo / lazo (varias zonas)
  2. Mapa de calor hora x día  ............. clic en una celda
  3. Barras por tipo de pago  .............. clic en una barra (alterna)
  4. Dispersión distancia vs. duración  .... selección con rectángulo o lazo
  5. Histograma de propina (%)  ............ selección de un rango con rectángulo
  6. Sunburst de preguntas de negocio  ..... P1, P2 y P3 (mismas vistas que el dashboard en
                                             tiempo real), con respuestas rápidas

Formato de rótulos homologado con dashboard/realtime: títulos y subtítulos en el encabezado de
cada tarjeta, importes como "USD 1.234", porcentajes "12,3 %", horas "18–19 h" y tooltips con
el nombre en negrita seguido de "n viajes · % del total".

Tema claro u oscuro (control superior derecho, se recuerda en el navegador; también ?tema=oscuro
en la URL). Colores categóricos Okabe-Ito y secuencial Viridis en ambos temas: aptos para
daltonismo. La interfaz usa assets/tema.css, idéntico al de dashboard/realtime/static/tema.css, y
los colores de TEMAS coinciden con dashboard/realtime/static/tema.js.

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
from dash import Dash, Input, Output, Patch, State, clientside_callback, ctx, dcc, html, no_update
from plotly.colors import sample_colorscale

AQUI = Path(__file__).resolve().parent
DATA = AQUI / "data"
MES = os.environ.get("MES_TLC", "2024-01")
# Mapa base. "open-street-map" (por defecto) no requiere API key y se adapta al tema;
# "carto-positron" puede mostrar "API KEY REQUIRED" desde un dominio/IP no autorizado por CARTO.
MAP_STYLE = os.environ.get("MAP_STYLE", "open-street-map")

# --------------------------------------------------------------------------------------
# Paleta (apta para daltonismo) y temas
#  - Categórica: Okabe-Ito. Tipo de pago: azul, bermellón, verde. Distritos: mismos colores
#    que el dashboard en tiempo real. Contraste >= 3:1 sobre el fondo oscuro.
#  - Secuencial: Viridis (perceptualmente uniforme, legible con daltonismo y en gris). En el
#    tema oscuro se omite el 12 % más oscuro para que los valores bajos no se pierdan en el fondo.
#  - Selección: contorno neutro (negro en claro, blanco en oscuro).
# --------------------------------------------------------------------------------------
GRUPOS_PAGO = ["Tarjeta de crédito", "Efectivo", "Otros"]
COLOR_PAGO = {"Tarjeta de crédito": "#0072B2", "Efectivo": "#D55E00", "Otros": "#009E73"}
COLOR_DISTRITO = {
    "Manhattan": "#0072B2", "Queens": "#D55E00", "Brooklyn": "#009E73",
    "Bronx": "#CC79A7", "Staten Island": "#E69F00", "Aeropuerto de Newark (EWR)": "#56B4E9",
}
ORDEN_DISTRITO = list(COLOR_DISTRITO)
FRANJAS = [  # P2: franjas horarias (mismos colores que el dashboard en tiempo real)
    ("Madrugada", 0, 5, "#0072B2"), ("Mañana", 6, 11, "#E69F00"),
    ("Tarde", 12, 17, "#009E73"), ("Noche", 18, 23, "#CC79A7"),
]
DIAS = ["Lunes", "Martes", "Miércoles", "Jueves", "Viernes", "Sábado", "Domingo"]
FUENTE = "Inter, Segoe UI, Roboto, Helvetica, Arial, sans-serif"

_VIRIDIS_OSCURO = [[i / 10, c] for i, c in enumerate(sample_colorscale("Viridis", np.linspace(0.12, 1, 11)))]
TEMAS = {
    "claro": dict(fondo="#ffffff", pagina="#f4f5f7", texto="#1f2937", sub="#6b7280", rejilla="#eceff3",
                  eje="#9ca3af", sel="#111111", borde_zona="#ffffff", hover="#ffffff", hover_borde="#d1d5db",
                  mezcla="#ffffff", dia="#475569", secuencial="Viridis"),
    "oscuro": dict(fondo="#161b22", pagina="#0d1117", texto="#e6edf3", sub="#9da7b3", rejilla="#262d37",
                   eje="#4b5563", sel="#ffffff", borde_zona="#0d1117", hover="#1f2630", hover_borde="#3b4452",
                   mezcla="#161b22", dia="#64748b", secuencial=_VIRIDIS_OSCURO),
}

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
PROP_USD = df.propina_usd.to_numpy(np.float32)
TARIFA = df.tarifa_usd.to_numpy(np.float32)
TOTAL = df.total_usd.to_numpy(np.float32)
IMPORTE_MES = float(TOTAL.sum(dtype=np.float64))  # importe total (total_amount) del mes, en USD
TARJETA = PAGO == 0

ZONA_IDS = np.array(sorted(zonas.index), dtype=int)
NZ = 264  # LocationID 1..263
NOMBRE_ZONA = zonas["zona"].to_dict()
DISTRITO_ZONA = zonas["distrito"].to_dict()
PERM = np.random.default_rng(42).permutation(N)  # orden aleatorio fijo para la muestra del gráfico de dispersión
MUESTRA_DISP = 4000
BIN_PROP = 2.0  # ancho de clase del histograma (puntos porcentuales)
NB_PROP = int(100 / BIN_PROP) + 1  # la última clase recoge el valor 100 %
CLASE_PROP = np.minimum((PROP / BIN_PROP).astype(np.int16), NB_PROP - 1)
MIN_VIAJES_MEDIA = 20  # zonas con menos viajes no muestran promedios (muy ruidosos)
ZONAS_POR_DISTRITO = 10  # P1: el resto se agrupa en "Otras zonas"

METRICAS = {
    "viajes": "Viajes",
    "propina": "Propina media con tarjeta (% de la tarifa)",
    "velocidad": "Velocidad media (km/h)",
    "tarifa": "Tarifa media (USD)",
    "duracion": "Duración media (min)",
}

FILTROS_VACIOS = {"zonas": [], "celda": None, "pago": [], "disp": None, "prop": None}


# --------------------------------------------------------------------------------------
# Utilidades de formato (es: miles con punto, decimales con coma) — iguales que en realtime
# --------------------------------------------------------------------------------------
def fmt(x: float, dec: int = 0) -> str:
    if x is None or (isinstance(x, float) and np.isnan(x)):
        return "–"
    s = f"{x:,.{dec}f}"
    return s.replace(",", "_").replace(".", ",").replace("_", ".")


def pct(a: float, b: float, dec: int = 1) -> str:
    return f"{fmt(100 * a / b, dec)} %" if b else "–"


def usd(x: float, dec: int = 0) -> str:
    return f"USD {fmt(x, dec)}"


def usd_compacto(x: float) -> str:
    """Importe abreviado para un indicador: USD 76,35 M · USD 812,4 mil · USD 950."""
    if x >= 1e6:
        return f"USD {fmt(x / 1e6, 2)} M"
    if x >= 1e4:
        return f"USD {fmt(x / 1e3, 1)} mil"
    return usd(x)


def horas(h: int) -> str:
    return f"{h}–{h + 1} h"


def corto(d: str) -> str:
    return "Newark (EWR)" if d == "Aeropuerto de Newark (EWR)" else d


def mezclar(hex_: str, destino: str, t: float) -> str:
    """Mezcla un color con el fondo del tema: t = 0 (igual) … 1 (color de fondo)."""
    a = [int(hex_[i:i + 2], 16) for i in (1, 3, 5)]
    b = [int(destino[i:i + 2], 16) for i in (1, 3, 5)]
    return "#" + "".join(f"{round(x + (y - x) * t):02x}" for x, y in zip(a, b))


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
def layout_base(tema: str, **kw) -> dict:
    t = TEMAS[tema]
    base = dict(
        font=dict(family=FUENTE, size=12, color=t["texto"]),
        paper_bgcolor=t["fondo"],
        plot_bgcolor=t["fondo"],
        margin=dict(l=60, r=20, t=16, b=50),
        separators=",.",
        hoverlabel=dict(bgcolor=t["hover"], bordercolor=t["hover_borde"], font=dict(size=12, family=FUENTE, color=t["texto"])),
        legend=dict(font=dict(color=t["texto"])),
        modebar=dict(bgcolor="rgba(0,0,0,0)", color=t["sub"], activecolor=t["texto"]),
    )
    base.update(kw)
    return base


def eje(tema: str, **kw) -> dict:
    t = TEMAS[tema]
    d = dict(showgrid=True, gridcolor=t["rejilla"], zeroline=False, linecolor=t["eje"], ticks="outside",
             tickcolor=t["eje"], title=dict(font=dict(size=12, color=t["sub"])))
    if "title" in kw and isinstance(kw["title"], str):
        kw["title"] = dict(text=kw["title"], font=dict(size=12, color=t["sub"]))
    d.update(kw)
    return d


def estilo_mapa(tema: str):
    """Mapa base sin API key: teselas OSM desaturadas (claro) u oscurecidas (oscuro)."""
    if MAP_STYLE in ("open-street-map", "osm"):
        t = TEMAS[tema]
        paint = ({"raster-saturation": -0.85, "raster-brightness-min": 0.18, "raster-contrast": -0.1}
                 if tema == "claro" else
                 {"raster-saturation": -1, "raster-brightness-max": 0.34, "raster-contrast": 0.15})
        return {
            "version": 8,
            "sources": {"osm": {"type": "raster", "tileSize": 256, "maxzoom": 19,
                                "tiles": ["https://tile.openstreetmap.org/{z}/{x}/{y}.png"],
                                "attribution": "© colaboradores de OpenStreetMap"}},
            "layers": [{"id": "fondo", "type": "background", "paint": {"background-color": t["pagina"]}},
                       {"id": "osm", "type": "raster", "source": "osm", "paint": paint}],
        }
    if MAP_STYLE == "carto-positron" and tema == "oscuro":
        return "carto-darkmatter"
    return MAP_STYLE


def datos_mapa(f: dict, m: dict, modo: str, metrica: str):
    mask = combinar(m, "zonas")
    loc = sel(PU if modo == "origen" else DO, mask)
    viajes = np.bincount(loc, minlength=NZ).astype(float)
    total = viajes.sum()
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
        ZONA_IDS.astype(str),
        [f"{fmt(v)} viajes · {pct(v, total)} del total" for v in viajes[ZONA_IDS]],
        [valor_metrica(metrica, v) for v in zz],
    ])
    return zz, custom


def valor_metrica(metrica: str, v: float) -> str:
    if metrica == "viajes" or not np.isfinite(v):
        return "" if metrica == "viajes" else "sin datos suficientes"
    return {"propina": f"{fmt(v, 1)} %", "velocidad": f"{fmt(v, 1)} km/h",
            "tarifa": usd(v, 2), "duracion": f"{fmt(v, 1)} min"}[metrica]


def colorbar_mapa(metrica: str, zz: np.ndarray, tema: str) -> dict:
    t = TEMAS[tema]
    titulos = {"viajes": "Viajes (escala log.)", "propina": "Propina media (%)", "velocidad": "km/h",
               "tarifa": "Tarifa media (USD)", "duracion": "Duración (min)"}
    cb = dict(title=dict(text=titulos[metrica], side="right", font=dict(size=12, color=t["sub"])),
              thickness=12, len=0.85, tickvals=None, ticktext=None, tickfont=dict(color=t["texto"]),
              outlinewidth=0, ticksuffix=" %" if metrica == "propina" else "",
              tickprefix="USD " if metrica == "tarifa" else "")
    if metrica == "viajes":
        top = int(np.ceil(np.nanmax(zz))) if np.isfinite(zz).any() else 1
        vals = list(range(0, max(top, 1) + 1))
        cb.update(tickvals=vals, ticktext=[fmt(10 ** v) for v in vals])
    return cb


def hover_mapa(metrica: str) -> str:
    linea = "" if metrica == "viajes" else f"{METRICAS[metrica].split(' (')[0]}: %{{customdata[4]}}<br>"
    return "<b>%{customdata[0]}</b><br>%{customdata[1]} · zona %{customdata[2]}<br>" + linea + \
        "%{customdata[3]}<extra></extra>"


def figura_mapa(f: dict, m: dict, modo: str, metrica: str, tema: str, herramienta: str) -> go.Figure:
    t = TEMAS[tema]
    zz, custom = datos_mapa(f, m, modo, metrica)
    fig = go.Figure()
    fig.add_trace(go.Choroplethmap(
        geojson=GEOJSON, featureidkey="properties.LocationID", locations=ZONA_IDS, z=zz,
        customdata=custom, hovertemplate=hover_mapa(metrica), colorscale=t["secuencial"],
        marker=dict(opacity=0.8, line=dict(width=0.4, color=t["borde_zona"])),
        selected=dict(marker=dict(opacity=0.8)), unselected=dict(marker=dict(opacity=0.8)),
        colorbar=colorbar_mapa(metrica, zz, tema),
        name="zonas",
    ))
    # Capa de resaltado de las zonas seleccionadas: contorno blanco sobre un halo oscuro más ancho,
    # visible en ambos temas (también sobre el borde blanco fino de las zonas del tema claro).
    sel_ids = f["zonas"]
    for nombre, ancho, color in (("selección-halo", 5, "#111111"), ("selección", 2.5, "#ffffff")):
        fig.add_trace(go.Choroplethmap(
            geojson=GEOJSON, featureidkey="properties.LocationID", locations=sel_ids,
            z=[1] * len(sel_ids), colorscale=[[0, "rgba(0,0,0,0)"], [1, "rgba(0,0,0,0)"]], showscale=False,
            marker=dict(opacity=1, line=dict(width=ancho, color=color)), hoverinfo="skip", name=nombre,
            # Plotly aplica la selección (clic, rectángulo, lazo) a todas las capas: sin esto atenúa
            # el contorno de las zonas «no seleccionadas» de esta capa y el blanco se ve gris.
            selected=dict(marker=dict(opacity=1)), unselected=dict(marker=dict(opacity=1)),
        ))
    fig.update_layout(layout_base(
        tema,
        map=dict(style=estilo_mapa(tema), center=dict(lat=40.705, lon=-73.94), zoom=9.4),
        margin=dict(l=0, r=0, t=0, b=0), uirevision="mapa", clickmode="event", dragmode=herramienta,
        selectionrevision="mapa",
        # Rectángulo / lazo de selección: contorno blanco grueso y relleno blanco tenue, visible sobre
        # el mapa y el coroplético (Viridis) en ambos temas.
        newselection=dict(line=dict(color="#ffffff", width=3, dash="solid"), mode="immediate"),
        activeselection=dict(fillcolor="#ffffff", opacity=0.18),
    ))
    return fig


def titulo_mapa(modo: str, metrica: str) -> str:
    return f"Mapa por zona de {modo}: {METRICAS[metrica].lower()}"


def figura_calor(f: dict, m: dict, tema: str) -> go.Figure:
    t = TEMAS[tema]
    mask = combinar(m, "celda")
    celda = sel(DIA, mask).astype(np.int32) * 24 + sel(HORA, mask)
    z = np.bincount(celda, minlength=7 * 24).reshape(7, 24)
    total = z.sum()
    custom = np.array([[[f"{DIAS[d]} · {horas(h)}", f"{fmt(z[d, h])} viajes · {pct(z[d, h], total)} del total"]
                        for h in range(24)] for d in range(7)])
    fig = go.Figure(go.Heatmap(
        z=z, x=list(range(24)), y=DIAS, colorscale=t["secuencial"], xgap=1, ygap=1, customdata=custom,
        colorbar=dict(title=dict(text="Viajes", side="right", font=dict(size=12, color=t["sub"])), thickness=12,
                      tickfont=dict(color=t["texto"]), outlinewidth=0, tickformat=",d"),
        hovertemplate="<b>%{customdata[0]}</b><br>%{customdata[1]}<extra></extra>",
    ))
    shapes = []
    if f["celda"] is not None:
        d, h = f["celda"]
        shapes.append(dict(type="rect", x0=h - 0.5, x1=h + 0.5, y0=d - 0.5, y1=d + 0.5,
                           line=dict(color=t["sel"], width=3), fillcolor="rgba(0,0,0,0)"))
    fig.update_layout(layout_base(
        tema,
        xaxis=eje(tema, title="Hora de inicio", dtick=2, showgrid=False, ticksuffix=" h"),
        yaxis=eje(tema, title="", autorange="reversed", showgrid=False),
        shapes=shapes, margin=dict(l=80, r=20, t=10, b=45),
    ))
    return fig


def figura_pago(f: dict, m: dict, tema: str) -> go.Figure:
    t = TEMAS[tema]
    mask = combinar(m, "pago")
    pago = sel(PAGO, mask)
    n = np.bincount(pago, minlength=3)
    total = n.sum()
    activos = set(f["pago"])
    colores = [COLOR_PAGO[g] for g in GRUPOS_PAGO]
    opac = [1.0 if (not activos or i in activos) else 0.3 for i in range(3)]
    texto = [f"{fmt(v)} · {pct(v, total)}" for v in n]
    fig = go.Figure(go.Bar(
        x=n, y=GRUPOS_PAGO, orientation="h",
        marker=dict(color=colores, opacity=opac,
                    line=dict(color=[t["sel"] if i in activos else t["fondo"] for i in range(3)], width=2)),
        text=texto, textposition="outside", cliponaxis=False, textfont=dict(color=t["texto"]),
        customdata=[f"{fmt(v)} viajes · {pct(v, total)} del total" for v in n],
        hovertemplate="<b>%{y}</b><br>%{customdata}<extra></extra>",
    ))
    fig.update_layout(layout_base(
        tema,
        xaxis=eje(tema, title="Viajes", range=[0, max(n.max(), 1) * 1.35], tickformat=",d"),
        yaxis=eje(tema, title="", autorange="reversed", showgrid=False),
        margin=dict(l=130, r=20, t=10, b=45), bargap=0.35,
    ))
    return fig


def nota_pago(m: dict) -> str:
    mask = combinar(m, "pago")
    t = sel(PAGO, mask) == 0
    prop_tar = float(sel(PROP, mask)[t].mean()) if t.any() else np.nan
    return (f"Propina media con tarjeta: {fmt(prop_tar, 1)} % de la tarifa · "
            "la TLC no registra propinas en efectivo")


def figura_dispersion(f: dict, m: dict, tema: str) -> tuple[go.Figure, str]:
    t = TEMAS[tema]
    mask = combinar(m, "disp")
    idx = PERM if mask is None else PERM[mask[PERM]]
    total = len(idx)
    idx = idx[:MUESTRA_DISP]
    fig = go.Figure()
    for i, g in enumerate(GRUPOS_PAGO):
        k = idx[PAGO[idx] == i]
        fig.add_trace(go.Scattergl(
            x=DIST[k], y=DUR[k], mode="markers", name=g,
            marker=dict(color=COLOR_PAGO[g], size=6, opacity=0.6, line=dict(width=0)),
            customdata=np.column_stack([VEL[k], PROP[k]]),
            hovertemplate=(f"<b>{g}</b><br>%{{x:,.1f}} km · %{{y:,.0f}} min<br>"
                           "Velocidad %{customdata[0]:,.1f} km/h · propina %{customdata[1]:,.0f} %<extra></extra>"),
        ))
    shapes = []
    s = f["disp"]
    relleno = "rgba(0,0,0,0.04)" if tema == "claro" else "rgba(255,255,255,0.06)"
    if s is not None:
        if s["tipo"] == "caja":
            shapes.append(dict(type="rect", x0=s["x"][0], x1=s["x"][1], y0=s["y"][0], y1=s["y"][1],
                               line=dict(color=t["sel"], width=2, dash="dot"), fillcolor=relleno))
        else:
            path = "M " + " L ".join(f"{x},{y}" for x, y in zip(s["x"], s["y"])) + " Z"
            shapes.append(dict(type="path", path=path, line=dict(color=t["sel"], width=2, dash="dot"),
                               fillcolor=relleno))
    fig.update_layout(layout_base(
        tema,
        xaxis=eje(tema, title="Distancia (km)", range=[0, 40]),
        yaxis=eje(tema, title="Duración (min)", range=[0, 90]),
        legend=dict(title=dict(text="Tipo de pago"), orientation="h", y=1.0, yanchor="bottom", x=1, xanchor="right",
                    font=dict(color=t["texto"])),
        dragmode="select", shapes=shapes, uirevision=json.dumps(f["disp"]), margin=dict(l=60, r=20, t=30, b=50),
    ))
    sub = (f"Muestra de {fmt(len(idx))} de {fmt(total)} viajes · seleccione con rectángulo o lazo · "
           "doble clic para borrar")
    return fig, sub


def figura_propina(f: dict, m: dict, tema: str) -> go.Figure:
    t = TEMAS[tema]
    mask = combinar(m, "prop")
    clase = sel(CLASE_PROP, mask)
    pago = sel(PAGO, mask)
    x = np.arange(NB_PROP) * BIN_PROP + BIN_PROP / 2
    rango = [f"{fmt(v - 1)}–{fmt(v + 1)} %" for v in x]
    fig = go.Figure()
    for i, g in enumerate(GRUPOS_PAGO):
        cnt = np.bincount(clase[pago == i], minlength=NB_PROP)
        fig.add_trace(go.Bar(
            x=x, y=cnt, name=g, marker=dict(color=COLOR_PAGO[g], line=dict(width=0.5, color=t["fondo"])),
            width=BIN_PROP, customdata=rango,
            hovertemplate=f"<b>{g}</b><br>Propina %{{customdata}}<br>%{{y:,.0f}} viajes<extra></extra>",
        ))
    shapes = []
    if f["prop"] is not None:
        lo, hi = f["prop"]
        shapes.append(dict(type="rect", xref="x", yref="paper", x0=lo, x1=hi, y0=0, y1=1,
                           line=dict(color=t["sel"], width=2, dash="dot"),
                           fillcolor="rgba(0,0,0,0.05)" if tema == "claro" else "rgba(255,255,255,0.07)"))
    fig.update_layout(layout_base(
        tema,
        barmode="stack", bargap=0,
        xaxis=eje(tema, title="Propina (% de la tarifa)", range=[0, 60], ticksuffix=" %"),
        yaxis=eje(tema, title="Viajes (escala log.)", type="log", dtick=1, tickformat=",d"),
        legend=dict(title=dict(text="Tipo de pago"), traceorder="normal", orientation="h", y=1.0, yanchor="bottom",
                    x=1, xanchor="right", font=dict(color=t["texto"])),
        dragmode="select", selectdirection="h", shapes=shapes, uirevision=json.dumps(f["prop"]),
        margin=dict(l=60, r=20, t=30, b=50),
    ))
    return fig


# --------------------------------------------------------------------------------------
# Sunburst de preguntas de negocio (mismas vistas que dashboard/realtime/static/negocio.js)
# --------------------------------------------------------------------------------------
SB_TITULOS = {
    "p1": "P1 · Distrito → zona de {modo} (las 10 zonas principales de cada distrito) · {metrica} · clic = seleccionar en el mapa",
    "p2": "P2 · Día de la semana → franja horaria → hora de inicio",
    "p3": "P3 · Distrito → sus 3 zonas con más viajes · cada distrito con el mismo ángulo; el hueco = resto de zonas",
}


def agregados(m: dict, modo: str):
    mask = combinar(m)
    loc = sel(PU if modo == "origen" else DO, mask)
    n = np.bincount(loc, minlength=NZ)
    imp = np.bincount(loc, weights=sel(TOTAL, mask).astype(np.float64), minlength=NZ)
    dh = np.bincount(sel(DIA, mask).astype(np.int32) * 24 + sel(HORA, mask), minlength=7 * 24).reshape(7, 24)
    por_distrito: dict[str, list[int]] = {}
    for z in ZONA_IDS:
        if n[z]:
            por_distrito.setdefault(DISTRITO_ZONA[z], []).append(int(z))
    orden = [d for d in ORDEN_DISTRITO if d in por_distrito] + [d for d in por_distrito if d not in ORDEN_DISTRITO]
    return n, imp, dh, [(d, por_distrito[d]) for d in orden]


def _sunburst(ids, labels, parents, values, colors, custom, texttemplate, hover, tema, maxdepth=2):
    t = TEMAS[tema]
    fig = go.Figure(go.Sunburst(
        ids=ids, labels=labels, parents=parents, values=values, customdata=custom,
        branchvalues="total", sort=False, maxdepth=maxdepth, insidetextorientation="radial",
        marker=dict(colors=colors, line=dict(color=t["fondo"], width=1)),
        texttemplate=texttemplate, hovertemplate=hover, leaf=dict(opacity=1),
        textfont=dict(family=FUENTE, size=12),
    ))
    fig.update_layout(layout_base(tema, margin=dict(l=4, r=4, t=4, b=4), uniformtext=dict(minsize=9, mode="hide")))
    return fig


def zonas_p1(zs: list[int], v: np.ndarray) -> list[int]:
    """Zonas de un distrito en el orden del sunburst P1 (mayor a menor; empate por id)."""
    return sorted(zs, key=lambda z: (-v[z], z))


def sin_zonas(m: dict) -> dict:
    return {k: v for k, v in m.items() if k != "zonas"}


def zonas_de_sector(sector_id: str, m: dict, modo: str, metrica: str) -> list[int]:
    """Zonas que representa un sector del sunburst P1: d:<distrito> (todas las zonas del distrito),
    z:<id> (esa zona) u o:<distrito> (las «Otras zonas» del distrito)."""
    tipo, _, valor = sector_id.partition(":")
    if tipo == "z":
        return [int(valor)]
    if tipo == "d":
        return [int(z) for z in ZONA_IDS if DISTRITO_ZONA[z] == valor]
    if tipo == "o":
        n, imp, _dh, distritos = agregados(sin_zonas(m), modo)
        v = n if metrica == "n" else imp
        zs = dict(distritos).get(valor, [])
        return sorted(zonas_p1(zs, v)[ZONAS_POR_DISTRITO:])
    return []


def figura_sunburst(m: dict, modo: str, vista: str, metrica: str, tema: str, sel_zonas=()) -> go.Figure:
    t = TEMAS[tema]
    n, imp, dh, distritos = agregados(m, modo)
    ids, labels, parents, values, colors, custom = [], [], [], [], [], []
    if not n.sum():
        fig = go.Figure()
        fig.update_layout(layout_base(tema, xaxis=dict(visible=False), yaxis=dict(visible=False),
                                      annotations=[dict(text="Sin viajes con los filtros actuales", showarrow=False,
                                                        font=dict(color=t["sub"], size=14))]))
        return fig

    if vista == "p1":
        # P1 no se filtra por las zonas elegidas (las elige él mismo): las resalta y atenúa el resto.
        v = n if metrica == "n" else imp
        sel = set(sel_zonas)
        tenue = lambda c, zs_: mezclar(c, t["mezcla"], 0.82) if sel and not sel.intersection(zs_) else None  # noqa: E731
        for d, zs in distritos:
            c = COLOR_DISTRITO.get(d, "#6b7280")
            did = f"d:{d}"
            ids.append(did); labels.append(corto(d)); parents.append(""); values.append(float(v[zs].sum()))
            colors.append(tenue(c, zs) or c); custom.append([fmt(n[zs].sum()), usd(imp[zs].sum())])
            orden = zonas_p1(zs, v)
            for i, z in enumerate(orden[:ZONAS_POR_DISTRITO]):
                ids.append(f"z:{z}"); labels.append(NOMBRE_ZONA[z]); parents.append(did); values.append(float(v[z]))
                colors.append(tenue(c, [z]) or mezclar(c, t["mezcla"], 0.25 + 0.04 * i)); custom.append([fmt(n[z]), usd(imp[z])])
            resto = orden[ZONAS_POR_DISTRITO:]
            if resto:
                ids.append(f"o:{d}"); labels.append(f"Otras {len(resto)} zonas"); parents.append(did)
                values.append(float(v[resto].sum())); colors.append(tenue(c, resto) or mezclar(c, t["mezcla"], 0.75))
                custom.append([fmt(n[resto].sum()), usd(imp[resto].sum())])
        quien = "viajes" if metrica == "n" else "importe"
        return _sunburst(ids, labels, parents, values, colors, custom, "%{label}<br>%{percentRoot:.1%}",
                         "<b>%{label}</b><br>%{customdata[0]} viajes · %{customdata[1]}<br>"
                         f"%{{percentRoot:.1%}} del total de {quien}<br>%{{percentParent:.1%}} de %{{parent}}<extra></extra>",
                         tema)

    if vista == "p2":
        for d, dia in enumerate(DIAS):
            if not dh[d].sum():
                continue
            did = f"d{d}"
            ids.append(did); labels.append(dia); parents.append(""); values.append(int(dh[d].sum()))
            colors.append(t["dia"]); custom.append(dia)
            for nombre, h0, h1, c in FRANJAS:
                vf = int(dh[d, h0:h1 + 1].sum())
                if not vf:
                    continue
                fid = f"{did}:{nombre}"
                ids.append(fid); labels.append(nombre); parents.append(did); values.append(vf)
                colors.append(c); custom.append(f"{dia} · {nombre.lower()} ({h0}–{h1} h)")
                for h in range(h0, h1 + 1):
                    if dh[d, h]:
                        ids.append(f"{fid}:{h}"); labels.append(f"{h} h"); parents.append(fid)
                        values.append(int(dh[d, h])); colors.append(mezclar(c, t["mezcla"], 0.45))
                        custom.append(f"{dia} · {horas(h)}")
        return _sunburst(ids, labels, parents, values, colors, custom, "%{label}<br>%{percentRoot:.1%}",
                         "<b>%{customdata}</b><br>%{value:,.0f} viajes<br>%{percentRoot:.1%} del total<br>"
                         "%{percentParent:.1%} de %{parent}<extra></extra>", tema, maxdepth=3)

    # P3: cada distrito ocupa el mismo ángulo (100 unidades); sus 3 zonas, su % dentro del distrito.
    for d, zs in distritos:
        c = COLOR_DISTRITO.get(d, "#6b7280")
        nd = int(n[zs].sum())
        did = f"d:{d}"
        ids.append(did); labels.append(corto(d)); parents.append(""); values.append(100.0); colors.append(c)
        custom.append([fmt(nd), "total del distrito", "100,0 %"])
        for i, z in enumerate(sorted(zs, key=lambda z: (-n[z], z))[:3]):
            ids.append(f"z:{z}"); labels.append(f"{i + 1}º {NOMBRE_ZONA[z]}"); parents.append(did)
            values.append(100.0 * n[z] / nd); colors.append(mezclar(c, t["mezcla"], 0.15 + 0.22 * i))
            custom.append([fmt(n[z]), f"{i + 1}º de {corto(d)}", pct(n[z], nd)])
    return _sunburst(ids, labels, parents, values, colors, custom, "%{label}<br>%{customdata[0]} viajes",
                     "<b>%{label}</b><br>%{customdata[0]} viajes (%{customdata[1]})<br>"
                     "%{customdata[2]} del distrito<extra></extra>", tema)


def respuestas(m: dict, modo: str) -> list:
    """Texto que responde P1, P2 y P3 con los filtros actuales (mismo formato que realtime)."""
    n, imp, dh, distritos = agregados(m, modo)
    N_, I_ = int(n.sum()), float(imp.sum())
    if not N_:
        return [html.P("Sin viajes con los filtros actuales.", className="muted")]
    punto = lambda d: html.I(style={"background": COLOR_DISTRITO.get(d, "#6b7280")})  # noqa: E731
    dist = [(d, int(n[zs].sum()), float(imp[zs].sum()), zs) for d, zs in distritos]
    dn = sorted(dist, key=lambda x: -x[1])
    di = sorted(dist, key=lambda x: -x[2])
    zn = int(np.argmax(n))
    zi = int(np.argmax(imp))
    p1 = [html.Li([punto(dn[0][0]), html.B(corto(dn[0][0])), " concentra el ", html.B(pct(dn[0][1], N_)),
                   " de los viajes y el ", html.B(pct(dn[0][2], I_)), " del importe."])]
    if di[0][0] != dn[0][0]:
        p1.append(html.Li([punto(di[0][0]), "Por importe lidera ", html.B(corto(di[0][0])), f" ({pct(di[0][2], I_)})."]))
    p1 += [
        html.Li(["Zona con más viajes: ", html.B(NOMBRE_ZONA[zn]),
                 f" ({corto(DISTRITO_ZONA[zn])}, {fmt(n[zn])} · {pct(n[zn], N_)})."]),
        html.Li(["Zona con más importe: ", html.B(NOMBRE_ZONA[zi]), f" ({usd(imp[zi])} · {pct(imp[zi], I_)})."]),
        html.Li("Ranking de distritos: " + " · ".join(f"{corto(d)} {pct(v, N_)}" for d, v, _, _ in dn),
                className="muted"),
    ]
    D, H = dh.sum(axis=1), dh.sum(axis=0)
    T = int(D.sum())
    dmax, dmin, hmax, hmin = int(D.argmax()), int(D.argmin()), int(H.argmax()), int(H.argmin())
    franjas = sorted(((nombre, h0, h1, int(H[h0:h1 + 1].sum())) for nombre, h0, h1, _ in FRANJAS), key=lambda x: -x[3])
    pd_, ph_ = np.unravel_index(int(dh.argmax()), dh.shape)
    p2 = [
        html.Li(["Día con más viajes: ", html.B(DIAS[dmax]), f" ({pct(D[dmax], T)}); el de menos: {DIAS[dmin]} ({pct(D[dmin], T)})."]),
        html.Li(["Hora pico: ", html.B(horas(hmax)), f" ({pct(H[hmax], T)}); la más baja: {horas(hmin)} ({pct(H[hmin], T)})."]),
        html.Li(["Franja más activa: ", html.B(f"{franjas[0][0]} ({franjas[0][1]}–{franjas[0][2]} h)"),
                 f", con el {pct(franjas[0][3], T)} de los viajes."]),
        html.Li(["Combinación día × hora con más viajes: ", html.B(f"{DIAS[pd_].lower()} a las {ph_} h"),
                 f" ({fmt(dh[pd_, ph_])})."]),
    ]
    p3 = []
    for d, nd, _, zs in dist:
        top = sorted(zs, key=lambda z: (-n[z], z))[:3]
        p3.append(html.Li([
            punto(d), html.B(corto(d)), html.Span(f" (top 3 = {pct(n[top].sum(), nd)} del distrito)", className="muted"),
            html.Br(),
            html.Span(" · ".join(f"{i + 1}. {NOMBRE_ZONA[z]} ({fmt(n[z])})" for i, z in enumerate(top)), className="top3"),
        ]))
    return [
        html.Div(f"Basado en {fmt(N_)} viajes del periodo con los filtros actuales · {usd(I_)}", className="sub"),
        html.H3("P1 · ¿Qué distritos y zonas concentran más viajes e ingresos?"), html.Ul(p1),
        html.H3("P2 · ¿Cómo varía la demanda según la hora y el día de la semana?"), html.Ul(p2),
        html.H3("P3 · ¿Cuáles son las tres zonas con más viajes en cada distrito?"), html.Ul(p3, className="p3"),
    ]


# --------------------------------------------------------------------------------------
# Indicadores y texto de filtros
# --------------------------------------------------------------------------------------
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
        ("Viajes", fmt(n), f"{pct(n, N)} del periodo"),
        ("Importe total", usd_compacto(importe), f"{pct(importe, IMPORTE_MES)} del importe del periodo"),
        ("Tarifa media", usd(media(TARIFA), 2), f"importe medio {usd(media(TOTAL), 2)}"),
        ("Propina media (tarjeta)", f"{fmt(media(PROP, t), 1)} %", f"de la tarifa · {usd(media(PROP_USD, t), 2)} de media"),
        ("Distancia media", f"{fmt(media(DIST), 1)} km", "por viaje"),
        ("Duración media", f"{fmt(media(DUR), 1)} min", "por viaje"),
        ("Velocidad media", f"{fmt(media(VEL), 1)} km/h", "por viaje"),
    ]
    return [html.Div([html.Div(t_, className="kpi-t"), html.Div(v, className="kpi-v"), html.Div(s, className="kpi-s")],
                     className="kpi") for t_, v, s in items]


def describir(f: dict, modo: str) -> list:
    partes = []
    if f["zonas"]:
        nombres = [NOMBRE_ZONA[z] for z in f["zonas"][:3]]
        extra = f" y {len(f['zonas']) - 3} más" if len(f["zonas"]) > 3 else ""
        partes.append(f"Zonas de {modo}: {', '.join(nombres)}{extra}")
    if f["celda"] is not None:
        d, h = f["celda"]
        partes.append(f"{DIAS[d]} · {horas(h)}")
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
        return [html.Span("Sin filtros: se muestran todos los viajes del periodo.", className="muted")]
    return [html.B("Filtros activos: ")] + [html.Span(p, className="chip") for p in partes]


def tarjeta(id_: str, clase: str, titulo, sub, figura: go.Figure, id_titulo=None, id_sub=None, pie=None) -> html.Div:
    hijos = [
        html.Div([html.H2(titulo, id=id_titulo) if id_titulo else html.H2(titulo),
                  html.Div(sub, className="sub", id=id_sub) if id_sub else html.Div(sub, className="sub")],
                 className="card-cab"),
        html.Div(dcc.Graph(id=id_, figure=figura, config=CONFIG, style={"height": "100%"}), className="card-graf"),
    ]
    if pie is not None:
        hijos.append(pie)
    return html.Div(hijos, className=f"card {clase}")


# --------------------------------------------------------------------------------------
# App
# --------------------------------------------------------------------------------------
app = Dash(__name__, title="Taxis amarillos de NYC · vistas enlazadas",
           external_scripts=["https://cdn.plot.ly/plotly-locale-es-latest.js"])  # textos de la barra de Plotly en español
server = app.server

_m0 = mascaras(FILTROS_VACIOS, "origen")
CONFIG = {"displaylogo": False, "locale": "es", "scrollZoom": True}
_inicio, _fin = df.fecha_subida.min(), df.fecha_subida.max()
_disp0, _disp_sub0 = figura_dispersion(FILTROS_VACIOS, _m0, "claro")

app.layout = html.Div([
    dcc.Location(id="url", refresh=False),
    html.Header([
        html.Div([
            html.H1("Viajes de taxis amarillos de Nueva York · histórico"),
            html.P([
                f"Registros TLC de {_inicio:%d/%m/%Y} a {_fin:%d/%m/%Y} · {fmt(N)} viajes válidos. ",
                "Todas las vistas están enlazadas: un clic o una selección en cualquiera filtra a las demás.",
            ]),
        ]),
        html.Div(html.Div([html.Span("Tema", className="tema-lbl"),
                           dcc.RadioItems(id="tema", value="claro", inline=True, persistence=True,
                                          persistence_type="local", className="seg",
                                          options=[{"label": "Claro", "value": "claro"},
                                                   {"label": "Oscuro", "value": "oscuro"}])], className="tema"),
                 className="cab-der"),
    ], className="cabecera"),
    html.Div(kpis(_m0), id="kpis", className="kpis"),
    html.Div([
        html.Div([html.Label("Zonas del mapa por"),
                  dcc.RadioItems(id="modo", value="origen", inline=True, className="seg",
                                 options=[{"label": "Origen (inicio)", "value": "origen"},
                                          {"label": "Destino (llegada)", "value": "destino"}])], className="ctrl"),
        html.Div([html.Label("Color del mapa"),
                  dcc.Dropdown(id="metrica", value="viajes", clearable=False, searchable=False, style={"width": "330px"},
                               options=[{"label": v, "value": k} for k, v in METRICAS.items()])], className="ctrl"),
        html.Div([html.Label("Selección en el mapa"),
                  dcc.RadioItems(id="herramienta", value="pan", inline=True, className="seg",
                                 options=[{"label": "Clic / mover", "value": "pan"},
                                          {"label": "Rectángulo", "value": "select"},
                                          {"label": "Lazo", "value": "lasso"}])], className="ctrl"),
        html.Button("Limpiar filtros", id="limpiar", n_clicks=0, className="btn"),
    ], className="controles"),
    html.Div(describir(FILTROS_VACIOS, "origen"), id="filtros-texto", className="filtros"),
    html.Div([
        tarjeta("mapa", "mapa", titulo_mapa("origen", "viajes"),
                "Clic en una zona para filtrarla · con «Rectángulo» o «Lazo» se eligen varias zonas a la vez",
                figura_mapa(FILTROS_VACIOS, _m0, "origen", "viajes", "claro", "pan"), id_titulo="mapa-titulo"),
        tarjeta("calor", "calor", "Viajes por hora y día de la semana",
                "Hora de inicio · clic en una celda para filtrar", figura_calor(FILTROS_VACIOS, _m0, "claro")),
        tarjeta("pago", "pago", "Viajes por tipo de pago", "Clic en una barra para filtrar",
                figura_pago(FILTROS_VACIOS, _m0, "claro"),
                pie=html.Div(nota_pago(_m0), id="pago-nota", className="sub pie")),
        tarjeta("disp", "disp", "Distancia vs. duración", _disp_sub0, _disp0, id_sub="disp-sub"),
        tarjeta("prop", "prop", "Distribución de la propina",
                "Arrastre para elegir un rango · doble clic para borrar", figura_propina(FILTROS_VACIOS, _m0, "claro")),
        html.Div([
            html.Div([
                html.H2("Preguntas de negocio"),
                dcc.RadioItems(id="sb-vista", value="p1", inline=True, className="seg tabs",
                               options=[{"label": "P1 · Distritos y zonas", "value": "p1"},
                                        {"label": "P2 · Hora y día", "value": "p2"},
                                        {"label": "P3 · Top 3 por distrito", "value": "p3"}]),
                dcc.RadioItems(id="sb-metrica", value="n", inline=True, className="seg",
                               options=[{"label": "Viajes", "value": "n"}, {"label": "Importe (USD)", "value": "imp"}]),
                html.Button("Ver todo", id="sb-reset", n_clicks=0, className="btn btn-sm",
                            title="P1: quitar la selección del mapa · P2 y P3: volver al anillo completo", style={"marginLeft": "auto"}),
            ], className="card-cab sb-cab"),
            html.Div("", id="sb-titulo", className="sub sb-titulo"),
            html.Div(dcc.Graph(id="sunburst", config={**CONFIG, "displayModeBar": False}, style={"height": "100%"},
                               figure=figura_sunburst(_m0, "origen", "p1", "n", "claro")), className="card-graf"),
            html.Div("P1: clic en un distrito o una zona para seleccionarlo en el mapa (otro clic lo quita) · P2 y P3: clic para ampliar",
                     className="sub pie"),
        ], className="card sb"),
        html.Div([html.H2("Respuestas rápidas"),
                  html.Div(respuestas(_m0, "origen"), id="respuestas")], className="card resp"),
    ], className="grid"),
    dcc.Store(id="filtros", data=FILTROS_VACIOS),
], className="page tema-claro", id="pagina")


# ---- 0) Tema: <html data-tema="..."> activa las variables CSS de tema.css -------------------
clientside_callback(
    """function(tema) {
        document.documentElement.dataset.tema = tema;
        return "page tema-" + tema;
    }""",
    Output("pagina", "className"), Input("tema", "value"),
)

# ?tema=oscuro|claro en la URL (mismo parámetro que el dashboard en tiempo real)
clientside_callback(
    """function(search) {
        const t = new URLSearchParams(search || "").get("tema");
        return (t === "oscuro" || t === "claro") ? t : window.dash_clientside.no_update;
    }""",
    Output("tema", "value"), Input("url", "search"),
)


# ---- 1) Interacciones -> estado de filtros ----------------------------------------------
@app.callback(
    Output("filtros", "data"),
    Output("mapa", "clickData"), Output("calor", "clickData"), Output("pago", "clickData"),
    Output("sunburst", "clickData"),
    Input("mapa", "clickData"), Input("mapa", "selectedData"),
    Input("calor", "clickData"), Input("pago", "clickData"),
    Input("disp", "selectedData"), Input("prop", "selectedData"),
    Input("limpiar", "n_clicks"), Input("modo", "value"), Input("sunburst", "clickData"),
    Input("sb-reset", "n_clicks"),
    State("filtros", "data"), State("sb-vista", "value"), State("sb-metrica", "value"),
    prevent_initial_call=True,
)
def actualizar_filtros(clic_mapa, sel_mapa, clic_calor, clic_pago, sel_disp, sel_prop, _n, modo, clic_sb, _reset,
                       f, vista, metrica):
    f = dict(f)
    disparo = ctx.triggered_id
    prop_disparo = ctx.triggered[0]["prop_id"] if ctx.triggered else ""

    if disparo == "limpiar":
        f = dict(FILTROS_VACIOS)
    elif disparo == "modo":
        f["zonas"] = []  # las zonas elegidas eran de origen (o destino): se reinician
    elif disparo == "sb-reset":
        # «Ver todo» en P1 (donde el clic selecciona en vez de ampliar): quita la selección de zonas.
        if vista != "p1" or not f["zonas"]:
            return no_update, None, None, None, None
        f["zonas"] = []
    elif disparo == "sunburst":
        # P1: un distrito selecciona todas sus zonas en el mapa; una zona, esa zona; «Otras zonas»,
        # las zonas agrupadas ahí. Un segundo clic en el mismo sector quita la selección.
        sector = ((clic_sb or {}).get("points") or [{}])[0].get("id")
        if vista != "p1" or not sector:
            return no_update, None, None, None, None
        zs = zonas_de_sector(sector, mascaras(f, modo), modo, metrica)
        f["zonas"] = [] if sorted(f["zonas"]) == zs else zs
    elif prop_disparo == "mapa.clickData" and clic_mapa:
        z = int(clic_mapa["points"][0]["location"])
        zs = set(f["zonas"])
        zs.symmetric_difference_update({z})
        f["zonas"] = sorted(zs)
    elif prop_disparo == "mapa.selectedData":
        pts = (sel_mapa or {}).get("points", [])
        zs = sorted({int(p["location"]) for p in pts if p.get("curveNumber", 0) == 0 and "location" in p})
        # Al redibujar, Plotly emite una selección vacía (o nula): se ignora para no borrar
        # las zonas recién elegidas. Para quitarlas: clic en cada zona o «Limpiar filtros».
        if not zs:
            return no_update, None, None, None, None
        f["zonas"] = zs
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
            return no_update, None, None, None, None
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
            return no_update, None, None, None, None
    else:
        return no_update, None, None, None, None
    return f, None, None, None, None


# ---- 2) Estado de filtros -> vistas ------------------------------------------------------
@app.callback(
    Output("mapa", "figure"), Output("calor", "figure"), Output("pago", "figure"),
    Output("disp", "figure"), Output("prop", "figure"),
    Output("kpis", "children"), Output("filtros-texto", "children"),
    Output("mapa-titulo", "children"), Output("disp-sub", "children"), Output("pago-nota", "children"),
    Input("filtros", "data"), Input("metrica", "value"), Input("modo", "value"), Input("tema", "value"),
    State("herramienta", "value"),
)
def redibujar(f, metrica, modo, tema, herramienta):
    m = mascaras(f, modo)
    if ctx.triggered_id == "tema" or ctx.triggered_id is None:
        mapa = figura_mapa(f, m, modo, metrica, tema, herramienta)  # cambia el estilo base: figura completa
    else:
        zz, custom = datos_mapa(f, m, modo, metrica)
        mapa = Patch()  # solo se envían los valores, no el GeoJSON
        mapa["data"][0]["z"] = zz
        mapa["data"][0]["customdata"] = custom
        mapa["data"][0]["hovertemplate"] = hover_mapa(metrica)
        mapa["data"][0]["colorbar"] = colorbar_mapa(metrica, zz, tema)
        mapa["data"][0]["selectedpoints"] = None
        for i in (1, 2):  # halo y contorno de la selección
            mapa["data"][i]["locations"] = f["zonas"]
            mapa["data"][i]["z"] = [1] * len(f["zonas"])
            mapa["data"][i]["selectedpoints"] = None
        mapa["layout"]["selections"] = []
    disp, disp_sub = figura_dispersion(f, m, tema)
    return (mapa, figura_calor(f, m, tema), figura_pago(f, m, tema), disp, figura_propina(f, m, tema),
            kpis(m), describir(f, modo), titulo_mapa(modo, metrica), disp_sub, nota_pago(m))


# ---- 3) Herramienta de selección del mapa (clic/mover, rectángulo, lazo) --------------------
@app.callback(Output("mapa", "figure", allow_duplicate=True), Input("herramienta", "value"), prevent_initial_call=True)
def cambiar_herramienta(herramienta):
    p = Patch()
    p["layout"]["dragmode"] = herramienta
    return p


# ---- 4) Sunburst de preguntas de negocio + respuestas rápidas ------------------------------
@app.callback(
    Output("sunburst", "figure"), Output("respuestas", "children"), Output("sb-titulo", "children"),
    Output("sb-metrica", "style"),
    Input("filtros", "data"), Input("modo", "value"), Input("tema", "value"),
    Input("sb-vista", "value"), Input("sb-metrica", "value"), Input("sb-reset", "n_clicks"),
)
def redibujar_sunburst(f, modo, tema, vista, metrica, _reset):
    m = mascaras(f, modo)
    if vista == "p1":
        fig = figura_sunburst(sin_zonas(m), modo, vista, metrica, tema, sel_zonas=f["zonas"])
    else:
        fig = figura_sunburst(m, modo, vista, metrica, tema)
    titulo = SB_TITULOS[vista].format(modo=modo, metrica="viajes" if metrica == "n" else "importe (USD)")
    estilo = {"visibility": "visible" if vista == "p1" else "hidden"}
    return fig, respuestas(m, modo), titulo, estilo


if __name__ == "__main__":
    # En un servidor remoto: HOST=0.0.0.0 python app.py
    app.run(debug=False, host=os.environ.get("HOST", "127.0.0.1"), port=int(os.environ.get("PORT", 8050)))
