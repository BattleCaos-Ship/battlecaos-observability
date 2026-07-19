# battlecaos-observability

Servicio de observabilidad de dominio de **BattleCaos-Ship** (DOMF1201-1203). Sin HTTP.

- **DOMF1201** Audit trail: guarda cada evento en `audit:{codigo}` (List, últimos 1000).
- **DOMF1202** Métricas: latencia de disparos en `metrics:latencia:shots`, pico de salas en `metrics:pico:salas`.
- **DOMF1203** KPIs de negocio en `stats:kpi:{YYYY-MM-DD}` (games_started/ended, disconnections/reconnections)
  y contadores globales `stats:games:*`.

Consume `evt.game`, `evt.room`, `evt.chat`, `evt.bot`, `evt.timer`. El Gateway lee estas claves en `GET /kpis`.

## Arranque

```bash
cp .env.example .env
npm install
npm run dev
```

Requiere Redis y Kafka (ver `levantar-todo.ps1` en la raíz del workspace).
