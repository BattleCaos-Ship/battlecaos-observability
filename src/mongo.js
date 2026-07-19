import dns from 'node:dns';
import { MongoClient } from 'mongodb';
import { log } from './logger.js';

// Conecta con tolerancia al resolver DNS de Node en Windows: el esquema mongodb+srv://
// necesita una consulta SRV y el resolver interno de Node (c-ares) a veces falla con el DNS
// del sistema aunque nslookup funcione ('querySrv ECONNREFUSED'). Si pasa, se reintenta una
// vez forzando DNS públicos (Google/Cloudflare) para el proceso.
async function conectar(url) {
  try {
    const client = new MongoClient(url, { serverSelectionTimeoutMS: 4000 });
    await client.connect();
    return client;
  } catch (err) {
    if (!/querySrv|ESERVFAIL|EREFUSED/i.test(String(err?.message ?? err))) throw err;
    log.warn('resolución SRV falló con el DNS del sistema — reintentando con DNS públicos (8.8.8.8)');
    dns.setServers(['8.8.8.8', '1.1.1.1']);
    const client = new MongoClient(url, { serverSelectionTimeoutMS: 8000 });
    await client.connect();
    return client;
  }
}

// ── MongoDB: HISTORIAL DURABLE de partidas (Fase 2 del plan de escalabilidad) ──
// El estado vivo de una partida es efímero (Redis, con TTL). Al terminar (GameEnded),
// este servicio persiste el resumen en Mongo: consultable para historial/ranking/reportes
// sin cargar el camino caliente del juego. Índices pensados para "partidas de un modo,
// recientes primero" y búsqueda por código.

export async function createMongo() {
  const url = process.env.MONGO_URL;
  if (!url) throw new Error('MONGO_URL no definida — configura el connection string de Atlas en el .env');
  const dbName = process.env.MONGO_DB ?? 'battlecaos';

  const client = await conectar(url);
  const db = client.db(dbName);

  const partidas = db.collection('partidas');
  await partidas.createIndex({ terminadaEn: -1 });
  await partidas.createIndex({ modo: 1, terminadaEn: -1 });
  // ÍNDICE ÚNICO por código: garantiza idempotencia ante redelivery de Kafka
  // (at-least-once) — la MISMA partida terminada nunca se duplica en el historial.
  await partidas.createIndex({ codigo: 1 }, { unique: true });

  log.info(`mongo conectado — db: ${dbName}`);
  return { client, db, partidas };
}
