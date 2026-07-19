import { describe, it, expect } from 'vitest';
import { percentil, tasaPct, claveDia } from '../kpi.js';

describe('percentil', () => {
  it('null si no hay datos', () => expect(percentil([], 95)).toBeNull());
  it('P95 de 1..100 es 95', () => {
    const v = Array.from({ length: 100 }, (_, i) => i + 1);
    expect(percentil(v, 95)).toBe(95);
  });
  it('P50 (mediana aprox) de 1..10', () => {
    expect(percentil([1, 2, 3, 4, 5, 6, 7, 8, 9, 10], 50)).toBe(5);
  });
  it('un solo valor', () => expect(percentil([42], 95)).toBe(42));
});

describe('tasaPct', () => {
  it('N/A si denominador 0', () => expect(tasaPct(3, 0)).toBe('N/A'));
  it('calcula porcentaje con 1 decimal', () => expect(tasaPct(2, 3)).toBe('66.7%'));
  it('100%', () => expect(tasaPct(5, 5)).toBe('100.0%'));
});

describe('claveDia', () => {
  it('formato YYYY-MM-DD', () => {
    expect(claveDia(Date.UTC(2026, 6, 6))).toBe('2026-07-06');
  });
});
