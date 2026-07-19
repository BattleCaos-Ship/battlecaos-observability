// Persistencia durable de partidas en Mongo — extraída aparte para poder testear su idempotencia.
//
// IDEMPOTENTE por diseño: `updateOne` con filtro por `codigo` + `$setOnInsert` + `upsert:true`.
// Si Kafka reentrega el mismo GameEnded (at-least-once), la fila NO se duplica: en la 2ª entrega
// el documento ya existe, el filtro lo encuentra y `$setOnInsert` no aplica (solo inserta). Junto
// con el índice único sobre `codigo` (mongo.js), garantiza una sola fila por partida.
export async function persistirPartida(partidas, msg) {
  const codigo = msg?.data?.codigo ?? null;
  return partidas.updateOne(
    { codigo },
    {
      $setOnInsert: {
        codigo,
        winner:      msg?.data?.winner ?? null,
        modo:        msg?.data?.modo ?? null,
        duracionMs:  msg?.data?.duracion ?? null,
        terminadaEn: msg?.timestamp ?? Date.now(),
      },
    },
    { upsert: true },
  );
}
