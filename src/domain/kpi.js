// Funciones puras para el cálculo de KPIs (testeables sin Redis).

// Percentil p (0-100) de una lista de números. Método "nearest-rank".
export function percentil(valores, p) {
  if (!valores || valores.length === 0) return null;
  const ordenados = [...valores].sort((a, b) => a - b);
  const rank = Math.ceil((p / 100) * ordenados.length);
  const idx = Math.min(ordenados.length - 1, Math.max(0, rank - 1));
  return ordenados[idx];
}

export function tasaPct(numerador, denominador) {
  if (!denominador) return 'N/A';
  return ((numerador / denominador) * 100).toFixed(1) + '%';
}

// La fecha (YYYY-MM-DD) que forma la clave del hash de KPIs diarios.
export function claveDia(ts = Date.now()) {
  return new Date(ts).toISOString().split('T')[0];
}
