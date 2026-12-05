/* Tema claro / oscuro del dashboard en tiempo real.
   Los valores coinciden con TEMAS de dashboard/app.py (dashboard histórico), para que los dos
   dashboards se vean iguales. La interfaz usa las variables CSS de tema.css; este archivo da los
   colores que necesitan el mapa (MapLibre) y el sunburst (Plotly), que no leen CSS. */
window.Tema = (() => {
  "use strict";
  const COLORES = {
    claro: {
      fondo: "#ffffff", pagina: "#f4f5f7", texto: "#1f2937", sub: "#6b7280", sel: "#111111",
      hover: "#ffffff", hoverBorde: "#d1d5db", mezcla: "#ffffff", dia: "#475569",
      sombraZona: "#1e3a5f", sombraMax: 0.5, bordeZona: "#64748b", contornoPunto: "#ffffff",
      // Teselas OSM desaturadas y aclaradas (igual que estilo_mapa() en app.py)
      raster: { "raster-saturation": -0.85, "raster-brightness-min": 0.18, "raster-brightness-max": 1, "raster-contrast": -0.1 },
    },
    oscuro: {
      fondo: "#161b22", pagina: "#0d1117", texto: "#e6edf3", sub: "#9da7b3", sel: "#ffffff",
      hover: "#1f2630", hoverBorde: "#3b4452", mezcla: "#161b22", dia: "#64748b",
      sombraZona: "#9db7d6", sombraMax: 0.38, bordeZona: "#6b7686", contornoPunto: "#0d1117",
      // Teselas OSM en gris oscuro
      raster: { "raster-saturation": -1, "raster-brightness-min": 0, "raster-brightness-max": 0.34, "raster-contrast": 0.15 },
    },
  };
  const oyentes = [];
  let actual = document.documentElement.dataset.tema === "oscuro" ? "oscuro" : "claro";

  function marcarControl() {
    document.querySelectorAll('#tema input[name="tema"]').forEach(i => { i.checked = i.value === actual; });
  }

  function aplicar(t) {
    if (t !== "claro" && t !== "oscuro") return;
    actual = t;
    document.documentElement.dataset.tema = t;
    try { localStorage.setItem("tema", t); } catch (e) { /* almacenamiento no disponible */ }
    marcarControl();
    oyentes.forEach(fn => { try { fn(t, COLORES[t]); } catch (e) { console.error(e); } });
  }

  function iniciar() {
    marcarControl();
    document.querySelectorAll('#tema input[name="tema"]').forEach(i => i.addEventListener("change", () => aplicar(i.value)));
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", iniciar);
  else iniciar();

  return {
    actual: () => actual,
    colores: () => COLORES[actual],
    alCambiar: fn => oyentes.push(fn),
    aplicar,
  };
})();
