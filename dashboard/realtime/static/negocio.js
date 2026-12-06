/* Sunburst de preguntas de negocio (P1, P2, P3) sobre los viajes recibidos desde la apertura.
   Lo alimenta realtime.js con los agregados que envía app.py cada ~2 s: Negocio.actualizar(agg). */
window.Negocio = (() => {
  "use strict";

  const COLOR_DISTRITO = {
    "Manhattan": "#0072B2", "Queens": "#D55E00", "Brooklyn": "#009E73",
    "Bronx": "#CC79A7", "Staten Island": "#E69F00", "Aeropuerto de Newark (EWR)": "#56B4E9",
  };
  const ORDEN_DISTRITO = Object.keys(COLOR_DISTRITO);
  const CORTO = d => d === "Aeropuerto de Newark (EWR)" ? "Newark (EWR)" : d;
  const DIAS = ["Lunes", "Martes", "Miércoles", "Jueves", "Viernes", "Sábado", "Domingo"];
  const FRANJAS = [
    { id: "madrugada", nombre: "Madrugada (0–5 h)", desde: 0, hasta: 5, color: "#0072B2" },
    { id: "manana", nombre: "Mañana (6–11 h)", desde: 6, hasta: 11, color: "#E69F00" },
    { id: "tarde", nombre: "Tarde (12–17 h)", desde: 12, hasta: 17, color: "#009E73" },
    { id: "noche", nombre: "Noche (18–23 h)", desde: 18, hasta: 23, color: "#CC79A7" },
  ];
  const franjaDe = h => FRANJAS.find(f => h >= f.desde && h <= f.hasta);
  const ZONAS_POR_DISTRITO = 10;   // P1: el resto se agrupa en "Otras zonas"

  const nf = new Intl.NumberFormat("es-ES");
  const pct = (a, b) => b ? new Intl.NumberFormat("es-ES", { style: "percent", minimumFractionDigits: 1, maximumFractionDigits: 1 }).format(a / b) : "—";
  const usd = v => "USD " + nf.format(Math.round(v));
  const esc = s => String(s ?? "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  const $ = id => document.getElementById(id);

  // Mezcla con el fondo del tema: t = 0 (igual) … 1 (color de fondo). Igual que mezclar() en app.py.
  function aclarar(hex, t) {
    const a = parseInt(hex.slice(1), 16), b = parseInt(Tema.colores().mezcla.slice(1), 16);
    const ca = [a >> 16, (a >> 8) & 255, a & 255], cb = [b >> 16, (b >> 8) & 255, b & 255];
    return `rgb(${ca.map((v, i) => Math.round(v + (cb[i] - v) * t)).join(",")})`;
  }

  let vista = "p1";
  let metrica = "n";            // n = viajes, imp = importe (solo P1)
  const nivel = { p1: "", p2: "", p3: "" };
  let ultimo = null;

  // ------------------------------------------------------------------ figuras
  function porDistrito(zonas) {
    const g = {};
    for (const z of zonas) (g[z.distrito] ||= []).push(z);
    return ORDEN_DISTRITO.filter(d => g[d]).map(d => ({ distrito: d, zonas: g[d] }))
      .concat(Object.keys(g).filter(d => !ORDEN_DISTRITO.includes(d)).map(d => ({ distrito: d, zonas: g[d] })));
  }

  // Orden de las zonas de un distrito en P1 (mayor a menor; empate por id), igual que en el histórico.
  const ordenP1 = zonas => zonas.slice().sort((a, b) => (b[metrica] - a[metrica]) || (a.zid - b.zid));

  // Clic en un sector de P1 → selección en el mapa: d:<distrito> todas sus zonas, z:<id> esa zona,
  // o:<distrito> las «Otras zonas» agrupadas. Otro clic en el mismo sector la quita.
  function seleccionarSector(pt) {
    if (!pt || !pt.id || !window.MapaSel) return;
    const i = pt.id.indexOf(":"), tipo = pt.id.slice(0, i), valor = pt.id.slice(i + 1);
    let zids = [], etiqueta = "";
    if (tipo === "z") { zids = [Number(valor)]; etiqueta = pt.label; }
    else if (tipo === "d") { zids = MapaSel.zonasDeDistrito(valor); etiqueta = CORTO(valor); }
    else if (tipo === "o" && ultimo) {
      zids = ordenP1(ultimo.zonas.filter(z => z.distrito === valor)).slice(ZONAS_POR_DISTRITO).map(z => z.zid);
      etiqueta = `Otras zonas de ${CORTO(valor)}`;
    }
    MapaSel.alternar(pt.id, zids, etiqueta);
  }

  function trazaP1(agg) {
    const ids = [], labels = [], parents = [], values = [], colors = [], custom = [];
    const total = agg.zonas.reduce((a, z) => a + z[metrica], 0);
    // Zonas seleccionadas en el mapa desde este sunburst: se resaltan y el resto se atenúa.
    const sel = window.MapaSel ? MapaSel.zonas() : new Set();
    const tenue = (c, zs) => (sel.size && !zs.some(z => sel.has(z.zid)) ? aclarar(c, 0.82) : null);
    for (const { distrito, zonas } of porDistrito(agg.zonas)) {
      const c = COLOR_DISTRITO[distrito] || "#6b7280";
      const vd = zonas.reduce((a, z) => a + z[metrica], 0);
      const nd = zonas.reduce((a, z) => a + z.n, 0);
      const id = "d:" + distrito;
      ids.push(id); labels.push(CORTO(distrito)); parents.push(""); values.push(vd); colors.push(tenue(c, zonas) || c);
      custom.push([nd, zonas.reduce((a, z) => a + z.imp, 0), "distrito"]);
      const orden = ordenP1(zonas);
      orden.slice(0, ZONAS_POR_DISTRITO).forEach((z, i) => {
        ids.push("z:" + z.zid); labels.push(z.zona); parents.push(id); values.push(z[metrica]);
        colors.push(tenue(c, [z]) || aclarar(c, 0.25 + 0.04 * i)); custom.push([z.n, z.imp, "zona"]);
      });
      const resto = orden.slice(ZONAS_POR_DISTRITO);
      if (resto.length) {
        ids.push("o:" + distrito); labels.push(`Otras ${resto.length} zonas`); parents.push(id);
        values.push(resto.reduce((a, z) => a + z[metrica], 0)); colors.push(tenue(c, resto) || aclarar(c, 0.75));
        custom.push([resto.reduce((a, z) => a + z.n, 0), resto.reduce((a, z) => a + z.imp, 0), "resto"]);
      }
    }
    return {
      ids, labels, parents, values, customdata: custom, marker: { colors, line: { color: Tema.colores().fondo, width: 1 } },
      texttemplate: "%{label}<br>%{percentRoot:.1%}",
      hovertemplate: "<b>%{label}</b><br>%{customdata[0]:,.0f} viajes · USD %{customdata[1]:,.0f}<br>" +
        `%{percentRoot:.1%} del total de ${metrica === "n" ? "viajes" : "importe"}<br>%{percentParent:.1%} de %{parent}<extra></extra>`,
      _total: total,
    };
  }

  function trazaP2(agg) {
    const ids = [], labels = [], parents = [], values = [], colors = [];
    const m = {};
    for (const [d, h, n] of agg.dia_hora) m[d * 24 + h] = n;
    DIAS.forEach((dia, d) => {
      let vd = 0;
      const did = "d" + d;
      const hijos = [];
      for (const f of FRANJAS) {
        let vf = 0;
        const fid = `${did}:${f.id}`;
        const horas = [];
        for (let h = f.desde; h <= f.hasta; h++) {
          const n = m[d * 24 + h] || 0;
          if (n) horas.push([`${fid}:${h}`, `${h} h`, fid, n, aclarar(f.color, 0.45)]);
          vf += n;
        }
        if (vf) hijos.push([fid, f.nombre.split(" (")[0], did, vf, f.color], ...horas);
        vd += vf;
      }
      if (!vd) return;
      ids.push(did); labels.push(dia); parents.push(""); values.push(vd); colors.push(Tema.colores().dia);
      for (const [i, l, p, v, c] of hijos) { ids.push(i); labels.push(l); parents.push(p); values.push(v); colors.push(c); }
    });
    return {
      ids, labels, parents, values, marker: { colors, line: { color: Tema.colores().fondo, width: 1 } },
      texttemplate: "%{label}<br>%{percentRoot:.1%}",
      hovertemplate: "<b>%{label}</b> · %{parent}<br>%{value:,.0f} viajes<br>%{percentRoot:.1%} del total<br>" +
        "%{percentParent:.1%} de %{parent}<extra></extra>",
    };
  }

  function trazaP7(agg) {
    // Cada distrito ocupa el mismo ángulo (100 unidades) para que todos se lean, también los de
    // poca demanda; sus 3 zonas ocupan su % dentro del distrito y el hueco es el resto de zonas.
    const ids = [], labels = [], parents = [], values = [], colors = [], custom = [];
    for (const { distrito, zonas } of porDistrito(agg.zonas)) {
      const c = COLOR_DISTRITO[distrito] || "#6b7280";
      const nd = zonas.reduce((a, z) => a + z.n, 0);
      const id = "d:" + distrito;
      ids.push(id); labels.push(CORTO(distrito)); parents.push(""); values.push(100); colors.push(c);
      custom.push([nd, "total del distrito", 1]);
      zonas.slice().sort((a, b) => b.n - a.n || a.zid - b.zid).slice(0, 3).forEach((z, i) => {
        ids.push("z:" + z.zid); labels.push(`${i + 1}º ${z.zona}`); parents.push(id);
        values.push(100 * z.n / nd); colors.push(aclarar(c, 0.15 + 0.22 * i));
        custom.push([z.n, `${i + 1}º de ${CORTO(distrito)}`, z.n / nd]);
      });
    }
    return {
      ids, labels, parents, values, customdata: custom, marker: { colors, line: { color: Tema.colores().fondo, width: 1 } },
      texttemplate: "%{label}<br>%{customdata[0]:,.0f} viajes",
      hovertemplate: "<b>%{label}</b><br>%{customdata[0]:,.0f} viajes (%{customdata[1]})<br>" +
        "%{customdata[2]:.1%} del distrito<extra></extra>",
    };
  }

  const TITULOS = {
    p1: "P1 · Distrito → zona de origen (las 10 zonas principales de cada distrito) · clic = seleccionar en el mapa",
    p2: "P2 · Día de la semana → franja horaria → hora de inicio",
    p3: "P3 · Distrito → sus 3 zonas con más viajes · cada distrito con el mismo ángulo; el hueco = resto de zonas",
  };

  function dibujar() {
    if (!ultimo || !window.Plotly) return;
    const el = $("sunburst");
    const sinDatos = !ultimo.zonas.length;
    $("sb-vacio").style.display = sinDatos ? "flex" : "none";
    if (sinDatos) return;
    const t = vista === "p1" ? trazaP1(ultimo) : vista === "p2" ? trazaP2(ultimo) : trazaP7(ultimo);
    delete t._total;
    Object.assign(t, {
      type: "sunburst", branchvalues: "total", sort: false, maxdepth: vista === "p2" ? 3 : 2,
      level: nivel[vista], insidetextorientation: "radial",
      textfont: { family: "Inter, Segoe UI, Roboto, Helvetica, Arial, sans-serif", size: 12 },
      leaf: { opacity: 1 },
    });
    $("sb-titulo").textContent = TITULOS[vista] + (vista === "p1" ? ` · ${metrica === "n" ? "viajes" : "importe (USD)"}` : "");
    const C = Tema.colores();
    Plotly.react(el, [t], {
      margin: { l: 4, r: 4, t: 4, b: 4 }, separators: ",.", paper_bgcolor: C.fondo,
      font: { family: "Inter, Segoe UI, Roboto, Helvetica, Arial, sans-serif", color: C.texto },
      uniformtext: { minsize: 9, mode: "hide" },
      uirevision: vista + metrica,
      hoverlabel: { bgcolor: C.hover, bordercolor: C.hoverBorde, font: { size: 12, color: C.texto } },
    }, { displayModeBar: false, responsive: true, locale: "es" });
    if (!el._clicEnlazado) {
      // Recordar el nivel ampliado para que la actualización periódica no deshaga el zoom.
      el.on("plotly_sunburstclick", ev => {
        if (vista === "p1" && window.MapaSel) {   // P1: el clic selecciona en el mapa en lugar de ampliar
          seleccionarSector(ev.points && ev.points[0]);
          return false;
        }
        nivel[vista] = ev.nextLevel || "";
      });
      el._clicEnlazado = true;
    }
  }

  // ------------------------------------------------------------------ respuestas
  function respuestas(agg) {
    const zonas = agg.zonas;
    const N = zonas.reduce((a, z) => a + z.n, 0);
    const I = zonas.reduce((a, z) => a + z.imp, 0);
    if (!N) return;
    const dist = porDistrito(zonas).map(({ distrito, zonas: zs }) => ({
      distrito, n: zs.reduce((a, z) => a + z.n, 0), imp: zs.reduce((a, z) => a + z.imp, 0), zonas: zs,
    }));
    const dn = dist.slice().sort((a, b) => b.n - a.n);
    const di = dist.slice().sort((a, b) => b.imp - a.imp);
    const zn = zonas.slice().sort((a, b) => b.n - a.n)[0];
    const zi = zonas.slice().sort((a, b) => b.imp - a.imp)[0];
    const sw = d => `<i style="background:${COLOR_DISTRITO[d] || "#6b7280"}"></i>`;
    $("r-p1").innerHTML = `
      <li>${sw(dn[0].distrito)}<b>${esc(CORTO(dn[0].distrito))}</b> concentra el <b>${pct(dn[0].n, N)}</b> de los viajes
        y el <b>${pct(dn[0].imp, I)}</b> del importe.</li>
      ${di[0].distrito !== dn[0].distrito ? `<li>${sw(di[0].distrito)}Por importe lidera <b>${esc(CORTO(di[0].distrito))}</b> (${pct(di[0].imp, I)}).</li>` : ""}
      <li>Zona con más viajes: <b>${esc(zn.zona)}</b> (${esc(CORTO(zn.distrito))}, ${nf.format(zn.n)} · ${pct(zn.n, N)}).</li>
      <li>Zona con más importe: <b>${esc(zi.zona)}</b> (${usd(zi.imp)} · ${pct(zi.imp, I)}).</li>
      <li class="muted">Ranking de distritos: ${dn.map(d => `${esc(CORTO(d.distrito))} ${pct(d.n, N)}`).join(" · ")}</li>`;

    const dh = agg.dia_hora;
    const D = Array(7).fill(0), H = Array(24).fill(0);
    let pico = null;
    for (const [d, h, n] of dh) { D[d] += n; H[h] += n; if (!pico || n > pico[2]) pico = [d, h, n]; }
    const T = D.reduce((a, b) => a + b, 0);
    if (T) {
      const dMax = D.indexOf(Math.max(...D)), dMin = D.indexOf(Math.min(...D));
      const hMax = H.indexOf(Math.max(...H)), hMin = H.indexOf(Math.min(...H));
      const F = FRANJAS.map(f => ({ f, n: H.slice(f.desde, f.hasta + 1).reduce((a, b) => a + b, 0) })).sort((a, b) => b.n - a.n);
      $("r-p2").innerHTML = `
        <li>Día con más viajes: <b>${DIAS[dMax]}</b> (${pct(D[dMax], T)}); el de menos: ${DIAS[dMin]} (${pct(D[dMin], T)}).</li>
        <li>Hora pico: <b>${hMax}–${hMax + 1} h</b> (${pct(H[hMax], T)}); la más baja: ${hMin}–${hMin + 1} h (${pct(H[hMin], T)}).</li>
        <li>Franja más activa: <b>${F[0].f.nombre}</b>, con el ${pct(F[0].n, T)} de los viajes.</li>
        <li>Combinación día × hora con más viajes: <b>${DIAS[pico[0]].toLowerCase()} a las ${pico[1]} h</b> (${nf.format(pico[2])}).</li>`;
    }

    $("r-p3").innerHTML = dist.map(d => {
      const top = d.zonas.slice().sort((a, b) => b.n - a.n || a.zid - b.zid).slice(0, 3);
      const share = top.reduce((a, z) => a + z.n, 0);
      return `<li>${sw(d.distrito)}<b>${esc(CORTO(d.distrito))}</b> <span class="muted">(top 3 = ${pct(share, d.n)} del distrito)</span><br>
        <span class="top3">${top.map((z, i) => `${i + 1}. ${esc(z.zona)} (${nf.format(z.n)})`).join(" · ")}</span></li>`;
    }).join("");

    const m = agg.muestreo || {};
    const tipos = Object.keys(m);
    let aviso = "", cls = "";
    if (m.balanced) {
      const a = agg.alpha != null ? ` α = ${String(agg.alpha).replace(".", ",")}` : "";
      aviso = `Muestra <b>balanceada</b>${a}: sobrerrepresenta las zonas de baja demanda a propósito. ` +
        `Los porcentajes de P1 y P3 no representan la demanda real; para eso, ejecute el productor con <code>SAMPLING=random</code>.`;
      cls = "alerta";
    } else if (m.random && tipos.length === 1) {
      aviso = "Muestra <b>aleatoria</b> de viajes reales del trimestre: los porcentajes son representativos.";
      cls = "ok";
    } else if (m.sequential && tipos.length === 1) {
      aviso = "Lectura <b>secuencial</b>: primeros registros de enero (Año Nuevo); no representa el trimestre.";
      cls = "alerta";
    } else if (m.demo) {
      aviso = "<b>Modo demo</b>: viajes sintéticos.";
      cls = "alerta";
    } else if (m.desconocido) {
      aviso = "No se conoce el muestreo de estos eventos: vuelva a enviar <code>flink/streaming.sql</code> para propagar el campo <code>sampling</code>.";
      cls = "neutro";
    }
    //$("r-aviso").className = "aviso " + cls;
    //$("r-aviso").innerHTML = aviso;
    $("r-base").textContent = `Basado en ${nf.format(N)} viajes recibidos desde la apertura del dashboard · ${usd(I)}`;
  }

  // ------------------------------------------------------------------ controles
  function enlazar() {
    document.querySelectorAll("[data-vista]").forEach(b => b.onclick = () => {
      vista = b.dataset.vista;
      document.querySelectorAll("[data-vista]").forEach(x => x.classList.toggle("activo", x === b));
      $("sb-metrica").style.visibility = vista === "p1" ? "visible" : "hidden";
      dibujar();
    });
    document.querySelectorAll("input[name=sb-metrica]").forEach(r => r.onchange = () => {
      metrica = r.value; nivel.p1 = ""; dibujar();
    });
    $("sb-reset").onclick = () => {
      // En P1 el clic selecciona zonas en el mapa (no amplía): «Ver todo» quita esa selección.
      if (vista === "p1" && window.MapaSel) MapaSel.limpiar();
      nivel[vista] = ""; dibujar();
    };
  }
  enlazar();
  Tema.alCambiar(() => dibujar());

  return {
    redibujar: () => dibujar(),
    actualizar(agg) {
      ultimo = agg;
      dibujar();
      respuestas(agg);
    },
  };
})();
