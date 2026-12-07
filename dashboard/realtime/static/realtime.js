/* Dashboard en tiempo real: un pin por cada viaje que Flink publica en Kafka.
   Recibe lotes por Server-Sent Events (/stream) desde app.py. */
(() => {
  "use strict";

  // Okabe-Ito (apta para daltonismo), un color por distrito de la zona de origen.
  const COLOR = {
    "Manhattan": "#0072B2", "Queens": "#D55E00", "Brooklyn": "#009E73",
    "Bronx": "#CC79A7", "Staten Island": "#E69F00", "Aeropuerto de Newark (EWR)": "#56B4E9",
  };
  const colorDe = d => COLOR[d] || "#6b7280";
  const PIN_VIDA_MS = 7000;     // tiempo que un pin permanece en el mapa
  const PINES_MAX = 120;        // pines simultáneos (los más antiguos salen antes)
  const RECIENTE_S = 120;       // los puntos de los últimos 2 min se ven más grandes; después quedan fijos
  const PUNTOS_MAX = 20000;     // puntos que persisten en el mapa (uno por viaje; igual que PUNTOS_MAX en app.py)
  const FEED_MAX = 14;
  const FEED_CADA_MS = 1000;    // la lista muestra como máximo un viaje nuevo por segundo (legible)

  const nf = new Intl.NumberFormat("es-ES");
  const nf2 = new Intl.NumberFormat("es-ES", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  const usd = v => "USD " + nf.format(Math.round(v));
  const $ = id => document.getElementById(id);
  const esc = s => String(s ?? "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

  let pausado = false;
  let porZona = {};
  let maxZona = 1;
  const puntos = [];            // [lon, lat, distrito, t] de cada viaje: persisten en el mapa
  let puntosCambiaron = true;
  const agregarPuntos = ps => {
    if (!ps || !ps.length) return;
    puntos.push(...ps);
    if (puntos.length > PUNTOS_MAX) puntos.splice(0, puntos.length - PUNTOS_MAX);
    puntosCambiaron = true;
  };
  const pines = [];             // {marker, el, t}
  let mapaListo = false;
  const colaInicial = [];

  // ---------------------------------------------------------------- mapa
  // Mapa base raster sin API key (por defecto OpenStreetMap); se configura con BASEMAP en app.py.
  const MB = window.MAPA_BASE || { tiles: [], attribution: "" };
  const C0 = Tema.colores();
  const estilo = {
    version: 8,
    sources: {},
    layers: [{ id: "fondo", type: "background", paint: { "background-color": C0.pagina } }],
  };
  if (MB.tiles && MB.tiles.length) {
    estilo.sources.base = { type: "raster", tileSize: 256, tiles: MB.tiles, maxzoom: MB.maxzoom || 19, attribution: MB.attribution };
    // Teselas desaturadas (tema claro) u oscurecidas (tema oscuro) para que los pines destaquen.
    estilo.layers.push({ id: "base", type: "raster", source: "base", paint: { ...C0.raster, "raster-opacity": 0.95 } });
  }
  const map = new maplibregl.Map({
    container: "mapa",
    style: estilo,
    bounds: [[-74.26, 40.49], [-73.70, 40.92]],
    fitBoundsOptions: { padding: 20 },
    attributionControl: { compact: true },
  });
  map.addControl(new maplibregl.NavigationControl({ showCompass: false }), "top-right");

  map.on("load", async () => {
    const geo = await fetch("/static/zonas.geojson").then(r => r.json());
    map.addSource("zonas", { type: "geojson", data: geo, promoteId: "LocationID" });
    map.addLayer({
      id: "zonas-relleno", type: "fill", source: "zonas",
      paint: {
        "fill-color": C0.sombraZona,
        "fill-opacity": ["interpolate", ["linear"], ["coalesce", ["feature-state", "r"], 0], 0, 0, 1, C0.sombraMax],
      },
    });
    map.addLayer({
      id: "zonas-borde", type: "line", source: "zonas",
      paint: {
        "line-color": ["case", ["boolean", ["feature-state", "flash"], false], C0.sel, C0.bordeZona],
        "line-width": ["case", ["boolean", ["feature-state", "flash"], false], 2.2, 0.4],
        "line-opacity": ["case", ["boolean", ["feature-state", "flash"], false], 1, 0.55],
      },
    });
    // Zonas seleccionadas desde el sunburst P1: contorno blanco sobre halo oscuro (igual que el histórico).
    for (const [id, color, ancho] of [["zonas-sel-halo", "#111111", 5], ["zonas-sel", "#ffffff", 2.5]]) {
      map.addLayer({
        id, type: "line", source: "zonas",
        paint: { "line-color": color, "line-width": ancho,
                 "line-opacity": ["case", ["any", ["boolean", ["feature-state", "sel"], false],
                                                  ["boolean", ["feature-state", "foco"], false]], 1, 0] },
      });
    }
    zonasGeo = geo.features;
    map.addSource("rastro", { type: "geojson", data: { type: "FeatureCollection", features: [] } });
    map.addLayer({
      id: "rastro", type: "circle", source: "rastro",
      paint: {
        "circle-color": ["get", "c"],
        // a = antigüedad relativa (0 = recién llegado, 1 = 2 min o más): se encoge y queda fijo, sin desaparecer.
        "circle-radius": ["interpolate", ["linear"], ["zoom"],
          10, ["interpolate", ["linear"], ["get", "a"], 0, 4.5, 1, 2.2],
          14, ["interpolate", ["linear"], ["get", "a"], 0, 7, 1, 4]],
        "circle-opacity": ["interpolate", ["linear"], ["get", "a"], 0, 0.95, 1, 0.7],
        "circle-stroke-color": C0.contornoPunto, "circle-stroke-width": 0.5,
      },
    });

    // Tooltip de zona
    const tip = new maplibregl.Popup({ closeButton: false, closeOnClick: false, offset: 8 });
    map.on("mousemove", "zonas-relleno", e => {
      const p = e.features[0].properties;
      const n = porZona[p.LocationID] || 0;
      map.getCanvas().style.cursor = "crosshair";
      tip.setLngLat(e.lngLat).setHTML(
        `<b>${esc(p.zona)}</b><br>${esc(p.distrito)} · zona ${p.LocationID}<br>${nf.format(n)} viajes desde la apertura`
      ).addTo(map);
    });
    map.on("mouseleave", "zonas-relleno", () => { map.getCanvas().style.cursor = ""; tip.remove(); });

    mapaListo = true;
    pintarZonas();
    colaInicial.splice(0).forEach(fn => fn());
  });

  // Cambio de tema: se actualizan las propiedades de pintura sin recrear el mapa.
  Tema.alCambiar((_t, C) => {
    if (!map.isStyleLoaded() && !mapaListo) return;
    map.setPaintProperty("fondo", "background-color", C.pagina);
    if (map.getLayer("base")) for (const [k, v] of Object.entries(C.raster)) map.setPaintProperty("base", k, v);
    if (!mapaListo) return;
    map.setPaintProperty("zonas-relleno", "fill-color", C.sombraZona);
    map.setPaintProperty("zonas-relleno", "fill-opacity",
      ["interpolate", ["linear"], ["coalesce", ["feature-state", "r"], 0], 0, 0, 1, C.sombraMax]);
    map.setPaintProperty("zonas-borde", "line-color", ["case", ["boolean", ["feature-state", "flash"], false], C.sel, C.bordeZona]);
    map.setPaintProperty("rastro", "circle-stroke-color", C.contornoPunto);
  });

  function pintarZonas() {
    if (!mapaListo) return;
    maxZona = Math.max(1, ...Object.values(porZona));
    const lmax = Math.log1p(maxZona);
    for (const [zid, n] of Object.entries(porZona)) {
      map.setFeatureState({ source: "zonas", id: Number(zid) }, { r: Math.log1p(n) / lmax });
    }
  }

  // ---------------------------------------------------------------- selección desde el sunburst (P1)
  // Un distrito selecciona todas sus zonas, una zona solo esa zona; otro clic en el mismo sector la quita.
  let zonasGeo = [];
  let seleccion = { clave: null, zids: new Set() };
  const chip = document.createElement("span");
  chip.className = "sel-chip";
  chip.hidden = true;
  chip.innerHTML = '<span>Selección: <b></b></span><button class="btn btn-sm" type="button">Quitar</button>';
  document.querySelector(".mapa-ctrl").appendChild(chip);
  chip.querySelector("button").onclick = () => limpiarSeleccion();

  function marcar(zids, valor) {
    if (!mapaListo) return;
    zids.forEach(z => map.setFeatureState({ source: "zonas", id: z }, { sel: valor }));
  }

  function encuadrar(zids) {
    let o = 180, s = 90, e = -180, n = -90;
    const recorrer = c => {
      if (typeof c[0] === "number") { o = Math.min(o, c[0]); e = Math.max(e, c[0]); s = Math.min(s, c[1]); n = Math.max(n, c[1]); }
      else c.forEach(recorrer);
    };
    zonasGeo.filter(f => zids.has(f.properties.LocationID)).forEach(f => recorrer(f.geometry.coordinates));
    if (e > o) map.fitBounds([[o, s], [e, n]], { padding: 60, maxZoom: 13.5, duration: 700 });
  }

  function limpiarSeleccion() {
    marcar(seleccion.zids, false);
    seleccion = { clave: null, zids: new Set() };
    chip.hidden = true;
    if (window.Negocio) Negocio.redibujar();
  }

  function alternarSeleccion(clave, zids, etiqueta) {
    if (!zids.length || seleccion.clave === clave) { limpiarSeleccion(); return; }
    marcar(seleccion.zids, false);
    seleccion = { clave, zids: new Set(zids) };
    marcar(seleccion.zids, true);
    chip.querySelector("b").textContent = `${etiqueta} (${zids.length} ${zids.length === 1 ? "zona" : "zonas"})`;
    chip.hidden = false;
    encuadrar(seleccion.zids);
    if (window.Negocio) Negocio.redibujar();
  }

  window.MapaSel = {
    alternar: alternarSeleccion,
    limpiar: limpiarSeleccion,
    zonas: () => seleccion.zids,
    zonasDeDistrito: d => zonasGeo.filter(f => f.properties.distrito === d).map(f => f.properties.LocationID),
  };

  function destello(zid) {
    map.setFeatureState({ source: "zonas", id: zid }, { flash: true });
    setTimeout(() => map.setFeatureState({ source: "zonas", id: zid }, { flash: false }), 650);
  }

  function svgPin(c) {
    return `<svg width="22" height="30" viewBox="0 0 22 30"><path d="M11 29s9-9.6 9-17A9 9 0 0 0 2 12c0 7.4 9 17 9 17z"
      fill="${c}" stroke="#fff" stroke-width="1.6"/><circle cx="11" cy="11.5" r="3.4" fill="#fff"/></svg>`;
  }

  function popupViaje(v) {
    const lat = v.lat_ms != null ? `${nf.format(v.lat_ms)} ms` : "—";
    return `<b>${esc(v.zona)}</b> <span style="color:${colorDe(v.distrito)}">●</span> ${esc(v.distrito)}<br>
      → ${esc(v.destino)}${v.destino_distrito ? " (" + esc(v.destino_distrito) + ")" : ""}<br>
      Inicio (histórico): ${esc(fmtFecha(v.inicio))}<br>
      ${nf2.format(v.distancia_km)} km · <b>USD ${nf2.format(v.importe)}</b><br>
      <span style="color:#6b7280">Latencia productor → pantalla: ${lat}</span>`;
  }

  function soltarPin(v) {
    const c = colorDe(v.distrito);
    const el = document.createElement("div");
    el.className = "pin-marcador";          // MapLibre posiciona este elemento con transform
    el.innerHTML = `<div class="pin" style="--c:${c}">${svgPin(c)}<span class="onda"></span></div>`;
    const marker = new maplibregl.Marker({ element: el, anchor: "bottom" })
      .setLngLat([v.lon, v.lat])
      .setPopup(new maplibregl.Popup({ offset: 26, closeButton: false }).setHTML(popupViaje(v)))
      .addTo(map);
    pines.push({ marker, el, t: performance.now() });
    while (pines.length > PINES_MAX) quitarPin(pines.shift(), true);
    destello(v.zid);
  }

  function quitarPin(p, inmediato) {
    if (inmediato) { p.marker.remove(); return; }
    p.el.firstElementChild.classList.add("sale");
    setTimeout(() => p.marker.remove(), 600);
  }

  // Envejece los pines (efímeros) y redibuja los puntos (persistentes: uno por viaje).
  let hayRecientes = true;
  setInterval(() => {
    const ahora = performance.now();
    while (pines.length && ahora - pines[0].t > PIN_VIDA_MS) quitarPin(pines.shift(), false);
    if (!mapaListo || !(puntosCambiaron || hayRecientes)) return;
    const tnow = Date.now() / 1000;
    hayRecientes = puntos.length > 0 && tnow - puntos[puntos.length - 1][3] < RECIENTE_S;
    puntosCambiaron = false;
    map.getSource("rastro").setData({
      type: "FeatureCollection",
      features: puntos.map(([lon, lat, d, t]) => ({
        type: "Feature", geometry: { type: "Point", coordinates: [lon, lat] },
        properties: { c: colorDe(d), a: Math.min(1, Math.max(0, (tnow - t) / RECIENTE_S)) },
      })),
    });
  }, 1000);

  // ---------------------------------------------------------------- panel
  function fmtFecha(s) {
    if (!s) return "—";
    const m = String(s).match(/^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})/);
    return m ? `${m[3]}/${m[2]}/${m[1]} ${m[4]}:${m[5]}` : s;
  }

  function pintarStats(s) {
    $("k-total").textContent = nf.format(s.total);
    $("k-min").textContent = nf.format(s.por_min);
    $("k-imp").textContent = usd(s.importe);
    $("k-ticket").textContent = s.total ? `importe medio USD ${nf2.format(s.importe / s.total)}` : "importe medio —";
    $("k-zona").textContent = s.zona_top ? s.zona_top.zona : "—";
    $("k-zona").title = s.zona_top ? s.zona_top.zona : "";
    $("k-zonas").textContent = s.zona_top
      ? `${nf.format(s.zona_top.viajes)} viajes · ${s.zonas_activas} zonas con actividad`
      : "0 zonas con actividad";
    $("k-lat").textContent = s.lat_p50 != null ? `${nf.format(s.lat_p50)} ms` : "—";
    $("k-latf").textContent = s.lat_flink_p50 != null
      ? `productor → pantalla · hasta Flink: ${nf.format(s.lat_flink_p50)} ms`
      : "productor → pantalla";
    const d = new Date(s.desde);
    $("k-desde").textContent = `desde ${d.toLocaleTimeString("es-ES", { hour: "2-digit", minute: "2-digit" })}`;
    pintarEstado(s.kafka, s.modo);
  }

  function pintarEstado(k, modo) {
    const caja = $("estado");
    const cls = { recibiendo: "ok", conectado: "ok", demo: "demo", esperando: "espera", conectando: "espera", iniciando: "espera", error: "error" };
    caja.className = "estado " + (cls[k.estado] || "espera");
    const txt = {
      recibiendo: "Recibiendo de Flink", conectado: "Conectado a Kafka", demo: "MODO DEMO (datos sintéticos)",
      esperando: "Esperando topic", conectando: "Conectando a Kafka", iniciando: "Iniciando", error: "Error de Kafka",
    }[k.estado] || k.estado;
    $("estado-txt").textContent = txt;
    caja.title = k.detalle || "";
  }

  function pintarVentana(w) {
    if (!w) return;
    const hhmm = s => (String(s).match(/(\d{2}:\d{2})(:\d{2})?/) || [, s])[1];
    $("v-rango").textContent = `${hhmm(w.inicio)}–${hhmm(w.fin)} (hora del servidor Flink) · tumbling de 1 min`;
    $("v-res").innerHTML = `<b>${nf.format(w.viajes)}</b> viajes · <b>${usd(w.importe)}</b> · ${w.zonas_activas} zonas`;
    const max = Math.max(1, ...w.top.map(t => t.viajes));
    $("v-top").innerHTML = w.top.map(t => `
      <li><span>${esc(t.zona)} <span style="color:#6b7280">· ${esc(t.distrito)}</span></span>
      <span class="n">${nf.format(t.viajes)}</span>
      <span class="barra"><span style="width:${(100 * t.viajes / max).toFixed(1)}%;background:${colorDe(t.distrito)}"></span></span></li>`).join("");
  }

  let ultimoFeed = 0;
  // Clic en un viaje de la lista: resalta su zona de origen (contorno blanco), la encuadra y abre el detalle.
  let foco = null;
  const popupFoco = new maplibregl.Popup({ offset: 10, closeButton: true, closeOnClick: false });
  popupFoco.on("close", () => quitarFoco());
  function quitarFoco() {
    if (foco != null && mapaListo) map.setFeatureState({ source: "zonas", id: foco }, { foco: false });
    foco = null;
  }
  function enfocarViaje(v) {
    if (!mapaListo) return;
    if (foco !== v.zid) quitarFoco();
    foco = v.zid;
    map.setFeatureState({ source: "zonas", id: v.zid }, { foco: true });
    encuadrar(new Set([v.zid]));
    popupFoco.setLngLat([v.lon, v.lat]).setHTML(popupViaje(v)).addTo(map);
  }

  function agregarFeedLegible(v) {
    const ahora = performance.now();
    if (ahora - ultimoFeed < FEED_CADA_MS) return;
    ultimoFeed = ahora;
    agregarFeed(v);
  }

  function agregarFeed(v) {
    const li = document.createElement("li");
    li.innerHTML = `<i style="background:${colorDe(v.distrito)}"></i>
      <span class="ruta">${esc(v.zona)} → ${esc(v.destino)}</span><span class="imp">USD ${nf2.format(v.importe)}</span>
      <span class="det">${esc(fmtFecha(v.inicio))} · ${nf2.format(v.distancia_km)} km · ${esc(v.distrito)}</span>`;
    li.onclick = () => enfocarViaje(v);
    li.style.cursor = "pointer";
    const ul = $("feed");
    ul.prepend(li);
    while (ul.children.length > FEED_MAX) ul.lastChild.remove();
  }

  // Leyenda
  $("leyenda").innerHTML = "<b>Distrito de origen</b>" +
    Object.entries(COLOR).map(([d, c]) => `<div><i style="background:${c}"></i>${d.replace("Aeropuerto de Newark (EWR)", "Newark (EWR)")}</div>`).join("");

  // Controles
  $("b-pausa").onclick = e => {
    pausado = !pausado;
    e.currentTarget.textContent = pausado ? "Reanudar pines" : "Pausar pines";
    e.currentTarget.classList.toggle("activo", pausado);
  };
  $("c-rastro").onchange = e => {
    if (mapaListo) map.setLayoutProperty("rastro", "visibility", e.target.checked ? "visible" : "none");
  };
  $("c-sombra").onchange = e => {
    if (mapaListo) map.setLayoutProperty("zonas-relleno", "visibility", e.target.checked ? "visible" : "none");
  };

  // ---------------------------------------------------------------- datos
  function procesarLote(l) {
    pintarStats(l.stats);
    if (l.ventana) pintarVentana(l.ventana);
    if (l.agg && window.Negocio) Negocio.actualizar(l.agg);
    $("omitidos").style.display = l.omitidos ? "block" : "none";
    if (l.omitidos) $("omitidos").textContent = `+${nf.format(l.omitidos)} viajes en ráfaga (contados, sin pin)`;
    agregarPuntos(l.puntos_omitidos);   // los viajes de una ráfaga no traen pin, pero sí su punto
    if (!l.viajes.length) return;
    for (const v of l.viajes) porZona[v.zid] = (porZona[v.zid] || 0) + 1;
    agregarPuntos(l.viajes.map(v => [v.lon, v.lat, v.distrito, v.t]));
    if (l.por_zona) porZona = Object.fromEntries(Object.entries(l.por_zona).map(([k, n]) => [k, n]));
    // Los agregados ya incluyen los viajes de este lote: reemplazan el conteo incremental.
    if (l.agg) porZona = Object.fromEntries(l.agg.zonas.map(z => [z.zid, z.n]));
    const aplicar = () => {
      pintarZonas();
      if (pausado) return;
      // Reparte los pines del lote a lo largo de los 250 ms para que el flujo se vea continuo.
      const paso = 250 / l.viajes.length;
      l.viajes.forEach((v, i) => setTimeout(() => { soltarPin(v); agregarFeedLegible(v); }, i * paso));
    };
    mapaListo ? aplicar() : colaInicial.push(aplicar);
  }

  async function iniciar() {
    try {
      const s = await fetch("/api/snapshot").then(r => r.json());
      porZona = s.por_zona || {};
      agregarPuntos(s.puntos || s.recientes.map(v => [v.lon, v.lat, v.distrito, v.t]));
      pintarStats(s.stats);
      pintarVentana(s.ventana);
      if (s.agg && window.Negocio) Negocio.actualizar(s.agg);
      s.recientes.slice(-FEED_MAX).forEach(agregarFeed);
      mapaListo ? pintarZonas() : colaInicial.push(pintarZonas);
    } catch (e) {
      $("estado-txt").textContent = "Sin conexión con el servicio";
    }
    const es = new EventSource("/stream");
    es.addEventListener("lote", ev => procesarLote(JSON.parse(ev.data)));
    es.onerror = () => { $("estado").className = "estado error"; $("estado-txt").textContent = "Reconectando con el servicio…"; };
  }
  iniciar();
})();
