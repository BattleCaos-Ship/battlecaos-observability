import 'dotenv/config';
import { createRedis } from './redis.js';
import { createMongo } from './mongo.js';
import { createConsumer } from './kafka.js';
import { log } from './logger.js';
import { claveDia } from './domain/kpi.js';

const redis = createRedis();
await redis.connect();

// Mongo: historial durable de partidas. Opcional — si no está disponible, el servicio sigue
// (KPIs y auditoría en Redis funcionan igual) y solo se pierde el historial.
let partidas = null;
try {
  ({ partidas } = await createMongo());
} catch (err) {
  log.warn(`MONGO NO DISPONIBLE — sin historial de partidas. (${err.message})`);
}

// Consume TODOS los canales de eventos del sistema.
const TOPICS = ['evt.game', 'evt.room', 'evt.chat', 'evt.bot', 'evt.timer'];
const consumer = createConsumer('obs-group');
await consumer.connect();
await consumer.subscribe({ topics: TOPICS, fromBeginning: false });
log.info(`suscrito a ${TOPICS.join(', ')}`);

await consumer.run({
  eachMessage: async ({ message }) => {
    try {
      const msg = JSON.parse(message.value.toString());
      await procesar(msg);
    } catch (err) {
      log.error('evento no procesado —', err.message);
    }
  },
});

async function procesar(msg) {
  const codigo = msg.data?.codigo;

  // ── DOMF1201: Audit trail por sala ──────────────────────────────────────────
  if (codigo) {
    await redis.lpush(`audit:${codigo}`, JSON.stringify({ ...msg, receivedAt: Date.now() }));
    await redis.ltrim(`audit:${codigo}`, 0, 999); // últimos 1000 eventos por sala
  }

  const dia = claveDia();

  // ── DOMF1203: KPIs de negocio ───────────────────────────────────────────────
  switch (msg.type) {
    case 'GameStarted':
      await redis.hincrby(`stats:kpi:${dia}`, 'games_started', 1);
      await redis.incr('stats:games:started');
      await actualizarPicoSalas();
      break;
    case 'GameEnded':
      await redis.hincrby(`stats:kpi:${dia}`, 'games_ended', 1);
      await redis.incr('stats:games:ended');
      // Historial DURABLE: el resumen de la partida queda en Mongo (el estado vivo en Redis
      // expira por TTL). Falla suave: un error de Mongo no debe tumbar los KPIs.
      if (partidas) {
        try {
          await partidas.insertOne({
            codigo:      codigo ?? null,
            winner:      msg.data?.winner ?? null,
            modo:        msg.data?.modo ?? null,
            duracionMs:  msg.data?.duracion ?? null,
            terminadaEn: msg.timestamp ?? Date.now(),
          });
        } catch (err) {
          log.warn('no se pudo persistir la partida en Mongo —', err.message);
        }
      }
      break;
    case 'PlayerDisconnectedFromRoom':
      await redis.hincrby(`stats:kpi:${dia}`, 'disconnections', 1);
      break;
    case 'PlayerReconnected':
      await redis.hincrby(`stats:kpi:${dia}`, 'reconnections', 1);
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
