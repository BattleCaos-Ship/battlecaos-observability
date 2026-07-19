import 'dotenv/config';
import { createRedis } from './redis.js';
import { createMongo } from './mongo.js';
import { createConsumer } from './kafka.js';
import { log } from './logger.js';
import { startObservability, conCorrelation, correlationActual, instrumentar, trackConsumer, configurarSlowQueries } from './observability.js';
import { claveDia } from './domain/kpi.js';
import { persistirPartida } from './persistencia.js';

const redis = createRedis();
await redis.connect();

// Mongo: historial durable de partidas. Opcional — si no está disponible, el servicio sigue
// (KPIs y auditoría en Redis funcionan igual) y solo se pierde el historial.
let partidas = null;
let mongoDb = null;
try {
  ({ partidas, db: mongoDb } = await createMongo());
} catch (err) {
  log.warn(`MONGO NO DISPONIBLE — sin historial de partidas. (${err.message})`);
}

// Trazado distribuido por correlationId: devuelve la línea de tiempo de un evento a
// través de TODOS los servicios (los eventos se indexan en Redis en procesar()).
const TRACE_TTL_SEG = 60 * 60; // 1 h

// TTL del audit trail por sala. Sin esto, `audit:{codigo}` (hasta 1000 eventos por sala) se
// acumulaba PARA SIEMPRE — crecía con el total histórico de partidas, no con las concurrentes,
// agotando la memoria de Redis a largo plazo. La sala misma vive máx. 6 h; 24 h de audit deja
// margen para un post-mortem y luego se limpia solo.
const AUDIT_TTL_SEG = 60 * 60 * 24; // 24 h

// TTL del hash de KPIs diario. Sin esto, `stats:kpi:{YYYY-MM-DD}` acumulaba un hash por día
// PARA SIEMPRE. 90 días cubre cualquier reporte razonable y luego se limpia solo.
const KPI_TTL_SEG = 60 * 60 * 24 * 90; // 90 días
// Incrementa un contador del KPI diario y le refresca el TTL en el mismo paso.
const bumpKpi = async (dia, campo) => {
  await redis.hincrby(`stats:kpi:${dia}`, campo, 1);
  await redis.expire(`stats:kpi:${dia}`, KPI_TTL_SEG);
};

async function traceLookup(cid) {
  if (!cid) return [];
  const raw = await redis.lrange(`trace:${cid}`, 0, 199);
  return raw.map((r) => JSON.parse(r)).sort((a, b) => a.ts - b.ts);
}

// Observabilidad (/health, /metrics, /trace/:cid) — salud de Redis (primario+respaldo) + Mongo.
startObservability({ port: process.env.OBS_PORT ?? 9100, redis, mongo: mongoDb, traceLookup });

// Slow-query logging (solo aquí — la config de Redis/Mongo es global): activa SLOWLOG de
// Redis (>10ms) y profiler de Mongo (>100ms), y expone redis_slowlog_len en /metrics.
await configurarSlowQueries(redis, { redisSlowMs: 10, mongoSlowMs: 100, mongoDb });

// Consume TODOS los canales de eventos del sistema.
const TOPICS = ['evt.game', 'evt.room', 'evt.chat', 'evt.bot', 'evt.timer'];
const consumer = createConsumer('obs-group');
  trackConsumer(consumer); // salud del consumer -> kafka_consumer_up + /health
await consumer.connect();
await consumer.subscribe({ topics: TOPICS, fromBeginning: false });
log.info(`suscrito a ${TOPICS.join(', ')}`);

await consumer.run({
  eachMessage: async ({ message }) => {
    const msg = JSON.parse(message.value.toString());
    await conCorrelation(msg.correlationId, async () => {
      try {
        await instrumentar(msg.type ?? 'evt', async () => procesar(msg))();
      } catch (err) {
        log.error(`evento no procesado — ${err.message} [cid=${correlationActual()}]`);
      }
    });
  },
});

async function procesar(msg) {
  const codigo = msg.data?.codigo;

  // ── DOMF1201: Audit trail por sala ──────────────────────────────────────────
  if (codigo) {
    await redis.lpush(`audit:${codigo}`, JSON.stringify({ ...msg, receivedAt: Date.now() }));
    await redis.ltrim(`audit:${codigo}`, 0, 999);  // últimos 1000 eventos por sala
    await redis.expire(`audit:${codigo}`, AUDIT_TTL_SEG); // TTL deslizante → la sala inactiva se limpia sola
  }

  // ── Trazado distribuido: indexar el evento por su correlationId ─────────────
  // Reconstruye el camino de una request (chat:mensaje → gateway → room → game → ...)
  // consultando GET /trace/:cid. Es el trazado distribuido "gratis" que aprovecha el
  // correlationId ya propagado, sin el peso de un backend OTel.
  if (msg.correlationId) {
    const span = { ts: msg.timestamp ?? Date.now(), source: msg.source ?? '?', type: msg.type, codigo: codigo ?? null };
    await redis.rpush(`trace:${msg.correlationId}`, JSON.stringify(span));
    await redis.expire(`trace:${msg.correlationId}`, TRACE_TTL_SEG);
  }

  const dia = claveDia();

  // ── DOMF1203: KPIs de negocio ───────────────────────────────────────────────
  switch (msg.type) {
    case 'GameStarted':
      await bumpKpi(dia, 'games_started');
      await redis.incr('stats:games:started');
      await actualizarPicoSalas();
      break;
    case 'GameEnded':
      await bumpKpi(dia, 'games_ended');
      await redis.incr('stats:games:ended');
      // Historial DURABLE: el resumen de la partida queda en Mongo (el estado vivo en Redis
      // expira por TTL). Falla suave: un error de Mongo no debe tumbar los KPIs.
      if (partidas) {
        try {
          // upsert IDEMPOTENTE por `codigo` (ver persistencia.js): si Kafka reentrega GameEnded,
          // no se duplica la fila. Con test en persistencia.test.js.
          await persistirPartida(partidas, msg);
        } catch (err) {
          log.warn('no se pudo persistir la partida en Mongo —', err.message);
        }
      }
      break;
    case 'PlayerDisconnectedFromRoom':
      await bumpKpi(dia, 'disconnections');
      break;
    case 'PlayerReconnected':
      await bumpKpi(dia, 'reconnections');
      break;
    case 'ShotFired': {
      // DOMF1202: latencia de resolución (tiempo entre que game emitió y ahora).
      const latencia = Date.now() - (msg.timestamp ?? Date.now());
      if (latencia >= 0 && latencia < 60000) {
        await redis.lpush('metrics:latencia:shots', latencia);
        await redis.ltrim('metrics:latencia:shots', 0, 999);
      }
      break;
    }
    default:
      break;
  }

  log.debug(`${msg.type} @ ${codigo ?? 'global'}`);
}

// DOMF1202: pico de salas concurrentes. Cuenta el conjunto `salas:activas` (que mantiene el
// servicio room con SADD/SREM) vía SCARD — O(1). Antes escaneaba KEYS 'sala:*' (O(N)) en CADA
// evento, bloqueando Redis en carga alta.
async function actualizarPicoSalas() {
  try {
    const salas = await redis.scard('salas:activas');
    const pico = parseInt((await redis.get('metrics:pico:salas')) ?? '0');
    if (salas > pico) await redis.set('metrics:pico:salas', salas);
  } catch (err) {
    log.warn('no se pudo actualizar pico de salas —', err.message);
  }
}

log.info('observability service iniciado');
