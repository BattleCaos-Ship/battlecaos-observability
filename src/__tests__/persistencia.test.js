import { describe, it, expect } from 'vitest';
import { persistirPartida } from '../persistencia.js';

// Colección Mongo SIMULADA que respeta la semántica real de updateOne+upsert+$setOnInsert:
// - filtro por { codigo }: si ya existe un doc con ese codigo → NO inserta ni pisa (idempotente).
// - si no existe → inserta aplicando $setOnInsert. Modela el índice único sobre `codigo`.
function fakePartidas() {
  const porCodigo = new Map();
  return {
    porCodigo,
    async updateOne(filtro, update, opts) {
      const key = filtro.codigo;
      if (porCodigo.has(key)) return { matchedCount: 1, upsertedCount: 0 }; // ya existe → no duplica
      if (opts?.upsert) { porCodigo.set(key, { ...update.$setOnInsert }); return { matchedCount: 0, upsertedCount: 1 }; }
      return { matchedCount: 0, upsertedCount: 0 };
    },
    countDocuments(f = {}) { return f.codigo != null ? (porCodigo.has(f.codigo) ? 1 : 0) : porCodigo.size; },
  };
}

const gameEnded = (codigo, extra = {}) => ({
  type: 'GameEnded', source: 'game', timestamp: 1000,
  data: { codigo, winner: 'A', modo: '1v1', duracion: 42000, ...extra },
});

describe('persistirPartida — idempotencia', () => {
  it('reentregar el MISMO GameEnded NO duplica la fila', async () => {
    const p = fakePartidas();
    await persistirPartida(p, gameEnded('ABC123'));
    await persistirPartida(p, gameEnded('ABC123')); // reentrega (Kafka at-least-once)
    await persistirPartida(p, gameEnded('ABC123')); // tercera vez, por si acaso
    expect(p.countDocuments({ codigo: 'ABC123' })).toBe(1);
    expect(p.porCodigo.size).toBe(1);
  });

  it('la reentrega NO pisa los datos de la primera inserción ($setOnInsert)', async () => {
    const p = fakePartidas();
    await persistirPartida(p, gameEnded('XYZ', { winner: 'A' }));
    await persistirPartida(p, gameEnded('XYZ', { winner: 'B' })); // dato distinto en la reentrega
    expect(p.porCodigo.get('XYZ').winner).toBe('A'); // gana la PRIMERA (setOnInsert)
  });

  it('partidas con codigo distinto SÍ crean filas separadas', async () => {
    const p = fakePartidas();
    await persistirPartida(p, gameEnded('SALA1'));
    await persistirPartida(p, gameEnded('SALA2'));
    expect(p.porCodigo.size).toBe(2);
  });

  it('usa upsert por codigo con los campos esperados', async () => {
    const p = fakePartidas();
    await persistirPartida(p, gameEnded('K9'));
    const doc = p.porCodigo.get('K9');
    expect(doc).toMatchObject({ codigo: 'K9', winner: 'A', modo: '1v1', duracionMs: 42000, terminadaEn: 1000 });
  });
});
