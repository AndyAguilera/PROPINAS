// Propinas · Beraza y Cia — guardado en la nube (Vercel Function + Upstash Redis). Sin dependencias.
// Variables de entorno en Vercel:
//   KV_REST_API_URL / KV_REST_API_TOKEN  (las crea solas la base Upstash Redis al conectarla al proyecto)
//   CLAVE_ADMIN  contraseña del usuario ADMINISTRADOR (acceso total)
//   CLAVE_PLAYA  contraseña del usuario PLAYA (compartido: solo arma paquetes de efectivo)
//
// Las propinas se guardan como movimientos que nunca se borran (lista propinas:ev):
//   alta: { id, t:'alta', f, p, c, ts, por:'PLAYA'|'ADMIN', quien }
//   corr: { id, t:'corr', ref, f, p, pAntes, c, antes, ts, por:'ADMIN', quien, motivo }
// La fecha y hora las pone el servidor (hora de Argentina). PLAYA solo puede cargar en el día de hoy.
//
// Paquetes de efectivo armados (lista propinas:pq). Suman a la caja de propinas (no son pagos) y quedan
// pendientes hasta que el administrador los aprueba o los corrige.
//   paq: { id, t:'paq', n, f, turno:'M'|'T'|'N', ts, items:[{p,nombre,c}], total, por, quien }
//   obs: { id, t:'obs', ref, n, accion:'ok'|'corr'|'obs'|'anular', ts, quien, texto, cambios?:[{p,antes,c}] }
//   'anular': el paquete queda con su número (la numeración sigue correlativa) pero deja de sumar a la caja.
const crypto = require('crypto');

// Acepta cualquier prefijo que ponga Vercel al conectar la base (KV_, STORAGE_, etc.).
const pref = (() => { const env = process.env; if (env.KV_REST_API_URL && env.KV_REST_API_TOKEN) return 'KV'; if (env.UPSTASH_REDIS_REST_URL) return 'UPSTASH_REDIS';
  const k = Object.keys(env).find(x => /_REST_API_URL$/.test(x) && env[x.replace(/_URL$/, '_TOKEN')]); return k ? k.replace(/_REST_API_URL$/, '') : 'KV'; })();
const URL_R = (process.env[pref + '_REST_API_URL'] || process.env.UPSTASH_REDIS_REST_URL || '').replace(/\/$/, '');
const TOK_R = process.env[pref + '_REST_API_TOKEN'] || process.env.UPSTASH_REDIS_REST_TOKEN || '';
const CLAVES = { admin: process.env.CLAVE_ADMIN || '', playa: process.env.CLAVE_PLAYA || '' };
const K = { datos: 'propinas:datos', rev: 'propinas:rev', cambio: 'propinas:cambio', respHoy: 'propinas:respaldo:ultimo',
  emp: 'propinas:emp', ev: 'propinas:ev', ids: 'propinas:ids', c: 'propinas:c', tot: 'propinas:tot', pq: 'propinas:pq', pqseq: 'propinas:pqseq',
  pqdia: 'propinas:pqdia', pqdiaOk: 'propinas:pqdia:ok', caja: 'propinas:caja',
  pub: 'propinas:pub', recibi: 'propinas:recibi', respIdx: 'propinas:respaldos' }; // pub: últimos pagos para PLAYA · recibi: "recibí mi sobre" · respIdx: índice de respaldos
const firmaK = en => 'propinas:firma:' + en; // pqdia: total de paquetes por fecha (con correcciones y anulaciones) para el acumulado de PLAYA
const dia = f => 'propinas:dia:' + f, evd = f => 'propinas:evd:' + f;
/** Parte de la caja que no son propinas (saldo inicial + arqueos − entregas) y el resto que quedó en la última entrega. Lo publica el administrador para PLAYA. */
function resumenCaja(d) {
  const cj = (d && d.caja && d.caja.PLAYA) || {}, inicial = Number(cj.inicial) || 0;
  const aj = ((d && d.arqueos) || []).reduce((a, x) => a + (Number(x.c) || 0), 0);
  const ents = ((d && d.entregas) || []).filter(e => !e.anulada);
  const ent = ents.reduce((a, e) => a + (Number(e.total) || 0), 0), u = ents[ents.length - 1];
  const regs = ((d && d.regalos) || []).filter(r => !r.anulado && r.origen !== 'aparte');
  const rg = regs.reduce((a, r) => a + (Number(r.c) || 0), 0), reg = regs.filter(r => !u || String(r.cr) >= String(u.cr || '')).reduce((a, r) => a + (Number(r.c) || 0), 0);
  return { base: inicial + aj - ent - rg, inicial, reg, ult: u ? { n: u.n, f: u.f, resto: Number(u.cajaDespues) || 0 } : null };
}
/** Lo que PLAYA puede ver de los pagos: los últimos 8 (sin anulados), con importe y días de cada uno. */
function publicoPagos(d) {
  const ents = ((d && d.entregas) || []).filter(e => !e.anulada && (!e.s || e.s === 'PLAYA')).slice(-8);
  return { entregas: ents.map(e => ({ id: e.id, n: e.n, f: e.f, d: e.d || '', h: e.h || '', cr: e.cr || '', total: e.total, items: (e.items || []).map(i => ({ p: i.p, c: i.c, dias: i.dias || 0 })) })) };
}
/** Total vigente por fecha de los paquetes: aplica correcciones y anulaciones del administrador. */
function totalesPorDia(lst) {
  const paqs = {}, out = {};
  lst.forEach(x => { if (x.t === 'paq') { const m = {}; x.items.forEach(i => { m[i.p] = i.c; }); paqs[x.id] = { f: x.f, m }; } });
  lst.forEach(o => { const q = o.t === 'obs' && paqs[o.ref]; if (!q) return; if (o.p) q.m[o.p] = o.c; (o.cambios || []).forEach(c => { q.m[c.p] = c.c; }); if (o.accion === 'anular') Object.keys(q.m).forEach(p => { q.m[p] = 0; }); });
  Object.keys(paqs).forEach(id => { const q = paqs[id]; out[q.f] = (out[q.f] || 0) + Object.keys(q.m).reduce((a, p) => a + q.m[p], 0); });
  return out;
}
const MAX_FALLOS = 10, VENTANA = 900;          // 10 contraseñas mal en 15 minutos bloquean esa conexión
const MAX_CARGA = 100000000;                   // $1.000.000 por carga (en centavos)

async function redis(cmds) {
  const r = await fetch(URL_R + '/pipeline', { method: 'POST', headers: { Authorization: 'Bearer ' + TOK_R, 'Content-Type': 'application/json' }, body: JSON.stringify(cmds) });
  if (!r.ok) throw new Error('Base de datos: error ' + r.status);
  const j = await r.json();
  return j.map(x => { if (x && x.error) throw new Error('Base de datos: ' + x.error); return x ? x.result : null; });
}
function igual(a, b) { return crypto.timingSafeEqual(crypto.createHash('sha256').update(String(a)).digest(), crypto.createHash('sha256').update(String(b)).digest()); }
function rolDe(usuario, clave) {
  if (!clave) return '';
  const u = String(usuario || '').toLowerCase();
  if ((u === 'admin' || u === '') && CLAVES.admin && igual(clave, CLAVES.admin)) return 'admin';
  if ((u === 'playa' || u === '') && CLAVES.playa && igual(clave, CLAVES.playa)) return 'playa';
  return '';
}
function enviar(res, st, obj) { obj.ahora = ahoraAR(); res.statusCode = st; res.setHeader('Content-Type', 'application/json; charset=utf-8'); res.setHeader('Cache-Control', 'no-store'); res.end(JSON.stringify(obj)); }
async function leerCuerpo(req) {
  const b = req.body;
  if (b !== undefined && b !== null && b !== '') { if (typeof b === 'string') return JSON.parse(b); if (Buffer.isBuffer(b)) return JSON.parse(b.toString('utf8')); return b; }
  const partes = []; for await (const ch of req) partes.push(ch);
  const t = Buffer.concat(partes).toString('utf8'); return t ? JSON.parse(t) : {};
}
function hashObj(h) { const o = {}; for (let i = 0; i < (h || []).length; i += 2) o[h[i]] = h[i + 1]; return o; }
const ar = () => new Date(Date.now() - 3 * 3600 * 1000).toISOString();
const hoyAR = () => ar().slice(0, 10);
const ahoraAR = () => ar().slice(0, 19).replace('T', ' ');
/** Turno actual (hora Argentina): Mañana 06:30–14:30, Tarde 14:30–22:30, Noche 22:30–06:30 con la fecha del día que empieza a las 00:00. */
function turnoAR() {
  const a = ar(), min = Number(a.slice(11, 13)) * 60 + Number(a.slice(14, 16)), f0 = a.slice(0, 10);
  if (min >= 1350) return { turno: 'N', f: new Date(Date.parse(f0 + 'T12:00:00Z') + 86400000).toISOString().slice(0, 10) };
  return { turno: min < 390 ? 'N' : min < 870 ? 'M' : 'T', f: f0 };
}
const esFecha = f => /^\d{4}-\d{2}-\d{2}$/.test(f || '');
const esId = x => typeof x === 'string' && /^[\w|\-.:]{1,80}$/.test(x);
const hash = arr => { const o = {}; for (let i = 0; arr && i < arr.length; i += 2) o[arr[i]] = arr[i + 1]; return o; };
const num = o => { const r = {}; Object.keys(o).forEach(k => { r[k] = Number(o[k]); }); return r; };


/* ---------- VALORES: conteo de billetes por turno (PLAYA y FULL). Usuario "valores", SIN contraseña: lo usan los chicos en la estación.
 * Solo puede leer y escribir las rendiciones (propinas:valores); no ve ni toca nada de las propinas. */
const VAL = 'propinas:valores', VALCFG = 'propinas:valores:cfg';
const DEN_V = [10, 20, 50, 100, 200, 500, 1000, 2000, 10000, 20000], TURN_V = { M: 'Mañana', T: 'Tarde', N: 'Noche' }, SECT_V = { PLAYA: 'Playa', FULL: 'Full' };
const pesos = c => (c < 0 ? '-$ ' : '$ ') + Math.floor(Math.abs(c) / 100).toString().replace(/\B(?=(\d{3})+(?!\d))/g, '.') + (Math.abs(c) % 100 ? ',' + String(Math.abs(c) % 100).padStart(2, '0') : '');
const efectivoV = r => DEN_V.reduce((a, b) => a + b * 100 * ((r.cant || {})[b] || 0), 0), totalV = r => efectivoV(r) + (r.tr || 0) + (r.ga || 0);
function limpiarV(b) {
  if (!b || typeof b !== 'object' || !esId(b.id)) return { error: 'Datos inválidos.' };
  if (!SECT_V[b.sector]) return { error: 'Elegí el sector: Playa o Full.' };
  if (!esFecha(b.fecha)) return { error: 'Fecha inválida.' };
  if (!TURN_V[b.turno]) return { error: 'Elegí el turno.' };
  const cant = {};
  for (const d of DEN_V) { const n = Number((b.cant || {})[d] || 0); if (!(n >= 0) || Math.round(n) !== n || n > 999999) return { error: 'Cantidad de billetes inválida.' }; if (n) cant[d] = n; }
  const tr = Number(b.tr || 0), ga = Number(b.ga || 0);
  if (!(tr >= 0) || !(ga >= 0) || Math.round(tr) !== tr || Math.round(ga) !== ga || tr > 1e12 || ga > 1e12) return { error: 'Importe inválido.' };
  const r = { sector: b.sector, estacion: String(b.estacion || '').trim().slice(0, 40), fecha: b.fecha, turno: b.turno, resp: String(b.resp || '').trim().slice(0, 40), cant, tr, ga, det: String(b.det || '').trim().slice(0, 120) };
  if (!DEN_V.some(d => cant[d]) && !tr && !ga) return { error: 'Cargá al menos un importe.' };
  return { r };
}
function cambiosV(r, n) {
  const c = [];
  if (r.fecha !== n.fecha) c.push('Fecha ' + r.fecha.split('-').reverse().join('/') + ' → ' + n.fecha.split('-').reverse().join('/'));
  if (r.turno !== n.turno) c.push('Turno ' + TURN_V[r.turno] + ' → ' + TURN_V[n.turno]);
  if (r.sector !== n.sector) c.push('Sector ' + SECT_V[r.sector] + ' → ' + SECT_V[n.sector]);
  if ((r.resp || '') !== n.resp) c.push('Responsable ' + (r.resp || '—') + ' → ' + (n.resp || '—'));
  if ((r.estacion || '') !== n.estacion) c.push('Estación ' + (r.estacion || '—') + ' → ' + n.estacion);
  DEN_V.forEach(b => { const x = (r.cant || {})[b] || 0, y = n.cant[b] || 0; if (x !== y) c.push(pesos(b * 100).replace('$ ', '$') + ': ' + x + ' → ' + y + ' billetes'); });
  if ((r.tr || 0) !== n.tr) c.push('Transferencias ' + pesos(r.tr || 0) + ' → ' + pesos(n.tr));
  if ((r.ga || 0) !== n.ga) c.push('Gastos ' + pesos(r.ga || 0) + ' → ' + pesos(n.ga));
  if ((r.det || '') !== n.det) c.push('Detalle de gastos cambiado');
  const t0 = totalV(r), t1 = totalV(n); if (t0 !== t1) c.push('Total ' + pesos(t0) + ' → ' + pesos(t1));
  return c;
}
async function manejarValores(req, res, q, op) {
  if (req.method === 'GET') {
    const [h, cfg] = await redis([['HGETALL', VAL], ['GET', VALCFG]]);
    const desde = q.has('todo') ? '' : new Date(Date.now() - 3 * 3600000 - 200 * 86400000).toISOString().slice(0, 10);
    const lst = []; for (let i = 1; i < (h || []).length; i += 2) { try { const r = JSON.parse(h[i]); if (!desde || r.fecha >= desde) lst.push(r); } catch (e) { /* ignora */ } }
    return enviar(res, 200, { rol: 'valores', valores: lst, estacion: cfg || 'YPF Alberti', todo: !desde, total: (h || []).length / 2 });
  }
  if (req.method !== 'POST') return enviar(res, 405, { error: 'Método no permitido.' });
  const b = await leerCuerpo(req), ts = ahoraAR(), quien = 'Usuario VALORES';
  if (op === 'valor') {
    const [act, cfg] = await redis([['HGET', VAL, b.id], ['GET', VALCFG]]);
    const prev = act ? JSON.parse(act) : null, tf = turnoAR();
    // fecha, turno y estación no los elige el usuario: nueva = los de la hora de Argentina; corrección = los de la rendición original
    Object.assign(b, prev ? { fecha: prev.fecha, turno: prev.turno, sector: prev.sector, estacion: prev.estacion } : { fecha: tf.f, turno: tf.turno, estacion: cfg || 'YPF Alberti' });
    const l = limpiarV(b); if (l.error) return enviar(res, 400, { error: l.error });
    if (!act) {
      const r = Object.assign({ id: b.id, creado: ts, quien, ed: 0, hist: [] }, l.r);
      const [nuevo] = await redis([['HSETNX', VAL, b.id, JSON.stringify(r)]]);
      if (!nuevo) { const [ya] = await redis([['HGET', VAL, b.id]]); return enviar(res, 200, { valor: JSON.parse(ya), dup: true }); }
      return enviar(res, 200, { valor: r, nuevo: true });
    }
    const r = prev;
    if (r.borrado) return enviar(res, 400, { error: 'Esa rendición está borrada.' });
    if (String(b.base || '') !== String(r.mod || r.creado)) return enviar(res, 409, { error: 'Otra computadora modificó esta rendición mientras la editabas. Se recargó con lo último: revisala y volvé a corregir.', valor: r });
    const c = cambiosV(r, l.r);
    if (!c.length) return enviar(res, 200, { valor: r, sinCambios: true });
    r.hist = r.hist || []; r.hist.push({ ts, quien, cambios: c, antes: { cant: r.cant, tr: r.tr, ga: r.ga, total: totalV(r) } });
    Object.assign(r, l.r); r.ed = (r.ed || 0) + 1; r.mod = ts;
    await redis([['HSET', VAL, r.id, JSON.stringify(r)]]);
    return enviar(res, 200, { valor: r });
  }
  if (op === 'valborrar') {
    if (!esId(b.id)) return enviar(res, 400, { error: 'Datos inválidos.' });
    const [act] = await redis([['HGET', VAL, b.id]]); if (!act) return enviar(res, 404, { error: 'La rendición no existe.' });
    const r = JSON.parse(act); if (r.borrado) return enviar(res, 200, { valor: r });
    r.borrado = ts; r.borradoPor = quien; r.borradoMotivo = String(b.motivo || '').trim().slice(0, 200); r.mod = ts;
    await redis([['HSET', VAL, r.id, JSON.stringify(r)]]);
    return enviar(res, 200, { valor: r });
  }
  return enviar(res, 400, { error: 'Operación desconocida.' });
}

module.exports = async function handler(req, res) {
  try {
    const q = new URL(req.url, 'http://local').searchParams;
    const lista = !!(URL_R && TOK_R && CLAVES.admin);
    if (q.has('ping')) return enviar(res, 200, { nube: lista, playa: !!CLAVES.playa, valores: true });
    if (!lista) return enviar(res, 503, { error: 'La nube no está configurada: falta conectar la base Upstash Redis o cargar CLAVE_ADMIN en Vercel.' });

    const ip = String(req.headers['x-forwarded-for'] || req.headers['x-real-ip'] || '').split(',')[0].trim() || 'sin-ip';
    let clave = ''; try { clave = req.headers['x-clave'] ? decodeURIComponent(String(req.headers['x-clave'])) : ''; } catch (e) { clave = ''; }
    if (String(req.headers['x-usuario'] || '').toLowerCase() === 'valores') return manejarValores(req, res, q, q.get('op') || ''); // sin contraseña
    const usuario = String(req.headers['x-usuario'] || '').toLowerCase() === 'playa' ? 'playa' : 'admin';
    // sin contraseña no se toca la base (así nadie de afuera gasta el cupo gratis)
    if (!clave) return enviar(res, 401, { error: 'Usuario o contraseña incorrectos.' });
    const kf = 'propinas:fallos:' + usuario + ':' + ip; // el bloqueo es por usuario: un error en ADMIN no deja afuera a PLAYA
    const [fallos] = await redis([['GET', kf]]);
    if (Number(fallos) >= MAX_FALLOS) return enviar(res, 429, { error: 'Demasiados intentos fallidos. Probá de nuevo en 15 minutos.' });
    const rol = rolDe(usuario, clave);
    if (!rol) { await redis([['INCR', kf], ['EXPIRE', kf, VENTANA]]); return enviar(res, 401, { error: 'Usuario o contraseña incorrectos.' }); }
    const op = q.get('op') || '';

    /* ---------- lectura */
    if (req.method === 'GET') {
      if (rol === 'playa') {
        // PLAYA solo recibe los empleados habilitados y los paquetes del día del turno actual y del anterior (nada de propinas ni acumulados)
        const tf = turnoAR();
        const r = await redis([['GET', K.emp], ['LRANGE', K.pq, -150, -1], ['GET', K.pqdiaOk], ['HGETALL', K.pqdia], ['GET', K.caja], ['HGETALL', K.tot], ['GET', K.pub], ['HGETALL', K.recibi]]);
        let acum = {};
        if (r[2] === '1') { const h = r[3] || []; for (let i = 0; i < h.length; i += 2) acum[h[i]] = Number(h[i + 1]) || 0; }
        else { // primera vez (o después de importar): se arma el acumulado por fecha con todos los paquetes
          acum = totalesPorDia(((await redis([['LRANGE', K.pq, 0, -1]]))[0] || []).map(x => JSON.parse(x)));
          const fs = Object.keys(acum);
          await redis([['DEL', K.pqdia]].concat(fs.length ? [['HSET', K.pqdia].concat([].concat.apply([], fs.map(f => [f, String(acum[f])])))] : []).concat([['SET', K.pqdiaOk, '1']]));
        }
        // saldo en caja = saldo inicial + propinas (paquetes y cargas viejas) + arqueos − entregas: incluye el resto que quedó de la última entrega
        let cj = r[4] ? JSON.parse(r[4]) : null;
        if (!cj) { const [d] = await redis([['GET', K.datos]]); cj = resumenCaja(d ? JSON.parse(d) : null); await redis([['SET', K.caja, JSON.stringify(cj)]]); }
        const tt = r[5] || []; let sumTot = 0; for (let i = 1; i < tt.length; i += 2) sumTot += Number(tt[i]) || 0;
        const sumPq = Object.keys(acum).reduce((a, f) => a + (acum[f] || 0), 0);
        const caja = { saldo: cj.base + sumTot + sumPq, inicial: cj.inicial, ult: cj.ult, reg: cj.reg || 0 };
        const desde = new Date(Date.parse(tf.f + 'T12:00:00Z') - 400 * 86400000).toISOString().slice(0, 10);
        Object.keys(acum).forEach(f => { if (f < desde || !acum[f]) delete acum[f]; });
        const lst = (r[1] || []).map(x => JSON.parse(x)), anul = new Set(lst.filter(x => x.t === 'obs' && x.accion === 'anular').map(x => x.ref));
        const ayer = new Date(Date.parse(tf.f + 'T12:00:00Z') - 86400000).toISOString().slice(0, 10); // también el día anterior: para el reporte del turno que acaba de terminar
        const paquetes = lst.filter(x => x.t === 'paq' && (x.f === tf.f || x.f === ayer) && !anul.has(x.id)); // los anulados no se muestran en la playa
        let emp = r[0] ? JSON.parse(r[0]) : null;
        if (!emp) { const [d] = await redis([['GET', K.datos]]); const x = d ? JSON.parse(d) : null; emp = { empresa: (x && x.config && x.config.empresa && x.config.empresa.nombre) || '', empleados: ((x && x.empleados) || []).filter(m => m.activo && m.s === 'PLAYA').map(m => ({ id: m.id, nombre: m.nombre, legajo: m.legajo || '' })) }; }
        let pub = r[6] ? JSON.parse(r[6]) : null;
        if (!pub) { const [d] = await redis([['GET', K.datos]]); pub = publicoPagos(d ? JSON.parse(d) : null); await redis([['SET', K.pub, JSON.stringify(pub)]]); }
        return enviar(res, 200, { rol, hoy: tf.f, turno: tf.turno, empresa: emp.empresa, empleados: emp.empleados, tot: {}, dia: {}, cargas: [], paquetes, acum, caja, pagos: pub.entregas, recibi: hashObj(r[7]) });
      }
      if (op === 'valores') return manejarValores(req, res, q, op);
      if (op === 'firmas') { const en = String(q.get('en') || ''); if (!esId(en)) return enviar(res, 400, { error: 'Datos inválidos.' }); const [h] = await redis([['HGETALL', firmaK(en)]]); return enviar(res, 200, { firmas: hashObj(h) }); }
      if (op === 'respaldos') {
        const [h] = await redis([['HGETALL', K.respIdx]]); const idx = hashObj(h), ks = Object.keys(idx).sort().reverse();
        const ex = ks.length ? (await redis(ks.map(k => ['EXISTS', 'propinas:respaldo:' + k]))) : [];
        return enviar(res, 200, { respaldos: ks.map((k, i) => ({ k, tipo: idx[k] === 's' ? 'semanal' : 'diario', f: k.replace('sem:', ''), ok: !!ex[i] })).filter(x => x.ok) });
      }
      if (op === 'respaldo') { const k = String(q.get('k') || ''); if (!/^(sem:)?\d{4}-\d{2}-\d{2}$/.test(k)) return enviar(res, 400, { error: 'Datos inválidos.' }); const [t] = await redis([['GET', 'propinas:respaldo:' + k]]); if (!t) return enviar(res, 404, { error: 'Ese respaldo ya no existe.' }); return enviar(res, 200, { datos: JSON.parse(t) }); }
      const desde = Math.max(0, parseInt(q.get('desde') || '0', 10) || 0);
      if (q.has('meta')) { const r = await redis([['MGET', K.rev, K.cambio], ['LLEN', K.ev], ['LLEN', K.pq]]); return enviar(res, 200, { rol, rev: Number(r[0][0] || 0), cambio: r[0][1] || '', n: r[1], npq: r[2] }); }
      const desdePq = Math.max(0, parseInt(q.get('desdePq') || '0', 10) || 0);
      const conDoc = q.get('doc') !== '0';
      const cmds = [['MGET', K.rev, K.cambio], ['LLEN', K.ev], ['LRANGE', K.ev, desde, -1], ['EXISTS', K.emp], ['LLEN', K.pq], ['LRANGE', K.pq, desdePq, -1], ['HGETALL', K.recibi]];
      if (conDoc) cmds.push(['GET', K.datos]);
      const r = await redis(cmds);
      const out = { rol, rev: Number(r[0][0] || 0), cambio: r[0][1] || '', n: r[1], desde, eventos: (r[2] || []).map(x => JSON.parse(x)), emp: !!r[3], npq: r[4], desdePq, paquetes: (r[5] || []).map(x => JSON.parse(x)), hoy: hoyAR(), recibi: hashObj(r[6]) };
      if (conDoc) out.datos = r[7] ? JSON.parse(r[7]) : null;
      return enviar(res, 200, out);
    }

    if (req.method !== 'PUT' && req.method !== 'POST') { res.setHeader('Allow', 'GET, PUT, POST'); return enviar(res, 405, { error: 'Método no permitido.' }); }
    const b = await leerCuerpo(req);

    /* ---------- nueva propina (solo ADMIN: PLAYA únicamente arma paquetes) */
    if (op === 'carga' && rol === 'playa') return enviar(res, 403, { error: 'El usuario PLAYA solo arma paquetes. Las propinas las carga el administrador.' });
    if (op === 'carga') {
      const c = Number(b.c);
      if (!esId(b.id) || !esId(b.p)) return enviar(res, 400, { error: 'Datos inválidos.' });
      if (!(c > 0) || Math.round(c) !== c || c > MAX_CARGA) return enviar(res, 400, { error: 'Importe inválido.' });
      const f = rol === 'playa' ? hoyAR() : (esFecha(b.f) ? b.f : hoyAR());
      if (rol === 'playa') {
        const [e] = await redis([['GET', K.emp]]);
        const lista = e ? JSON.parse(e).empleados : [];
        if (!lista.some(x => x.id === b.p)) return enviar(res, 400, { error: 'El empleado no está habilitado.' });
      }
      const [nuevo] = await redis([['HSETNX', K.ids, b.id, '1']]);
      if (!nuevo) { const [n] = await redis([['LLEN', K.ev]]); return enviar(res, 200, { dup: true, n }); }
      const ev = { id: b.id, t: 'alta', f, p: b.p, c, ts: ahoraAR(), por: rol === 'playa' ? 'PLAYA' : 'ADMIN', quien: rol === 'playa' ? 'PLAYA' : String(b.quien || 'Administrador').slice(0, 60) };
      const r = await redis([['RPUSH', K.ev, JSON.stringify(ev)], ['HSET', K.c, ev.id, JSON.stringify({ p: ev.p, f, c })], ['HINCRBY', K.tot, ev.p, c], ['HINCRBY', dia(f), ev.p, c], ['RPUSH', evd(f), JSON.stringify(ev)]]);
      return enviar(res, 200, { ev, n: r[0] });
    }

    /* ---------- paquete de efectivo armado (ADMIN o PLAYA). No es un pago. */
    if (op === 'paquete') {
      if (rol === 'playa') { const tf = turnoAR(); b.turno = tf.turno; b.f = tf.f; } // PLAYA no elige: fecha y turno salen de la hora de Argentina
      if (!esId(b.id) || !['M', 'T', 'N'].includes(b.turno)) return enviar(res, 400, { error: 'Elegí el turno.' });
      const hoy = hoyAR();
      const manana = new Date(Date.parse(hoy + 'T12:00:00Z') + 86400000).toISOString().slice(0, 10);
      if (!esFecha(b.f) || b.f > manana) return enviar(res, 400, { error: 'Fecha inválida.' }); // la noche (desde 22:30) ya va con la fecha de mañana
      if (rol === 'playa' && b.f < new Date(Date.parse(hoy + 'T12:00:00Z') - 3 * 86400000).toISOString().slice(0, 10)) return enviar(res, 400, { error: 'Solo se pueden armar paquetes de los últimos 3 días.' });
      const items = Array.isArray(b.items) ? b.items : [];
      if (!items.length) return enviar(res, 400, { error: 'Agregá al menos un empleado.' });
      const [e] = await redis([['GET', K.emp]]);
      const lista = e ? JSON.parse(e).empleados : [], vistos = {};
      const limpios = [];
      for (const it of items) {
        if (!it || typeof it !== 'object') return enviar(res, 400, { error: 'Datos inválidos.' });
        const c = Number(it.c);
        if (!esId(it.p) || vistos[it.p]) return enviar(res, 400, { error: 'Empleado repetido o inválido.' });
        vistos[it.p] = 1;
        if (!(c > 0) || Math.round(c) !== c || c > MAX_CARGA) return enviar(res, 400, { error: 'Importe inválido.' });
        const m = lista.find(x => x.id === it.p);
        if (rol === 'playa' && !m) return enviar(res, 400, { error: 'Hay un empleado que no está habilitado.' });
        limpios.push({ p: it.p, nombre: m ? m.nombre : String(it.nombre || '').slice(0, 80), c });
      }
      const [nuevo] = await redis([['HSETNX', K.ids, b.id, '1']]);
      if (!nuevo) { // reintento del mismo paquete (por ejemplo, se cortó internet): se devuelve el ya guardado
        const ya = (((await redis([['LRANGE', K.pq, -300, -1]]))[0]) || []).map(x => JSON.parse(x)).find(x => x.t === 'paq' && x.id === b.id);
        if (ya) return enviar(res, 200, { paq: ya, dup: true });
      }
      const [n] = await redis([['INCR', K.pqseq]]);
      const paq = { id: b.id, t: 'paq', n, f: b.f, turno: b.turno, ts: ahoraAR(), items: limpios, total: limpios.reduce((a, x) => a + x.c, 0), por: rol === 'playa' ? 'PLAYA' : 'ADMIN', quien: rol === 'playa' ? 'Usuario PLAYA' : String(b.quien || 'Administrador').slice(0, 60) };
      const r = await redis([['RPUSH', K.pq, JSON.stringify(paq)], ['HINCRBY', K.pqdia, paq.f, paq.total]]);
      return enviar(res, 200, { paq, npq: r[0] });
    }

    /* ---------- "recibí mi sobre": el empleado confirma y firma en la PC (PLAYA o ADMIN). Queda una sola vez por pago. */
    if (op === 'recibi') {
      if (!esId(b.en) || !esId(b.p)) return enviar(res, 400, { error: 'Datos inválidos.' });
      const firma = String(b.firma || '');
      if (!/^data:image\/(png|jpeg|webp);base64,[A-Za-z0-9+/=]+$/.test(firma) || firma.length > 120000) return enviar(res, 400, { error: 'Falta la firma.' });
      const [pb] = await redis([['GET', K.pub]]); const pub = pb ? JSON.parse(pb) : { entregas: [] };
      const en = pub.entregas.find(e => e.id === b.en), it = en && en.items.find(i => i.p === b.p);
      if (!it) return enviar(res, 404, { error: 'Ese pago no existe o ya no está publicado.' });
      const key = b.en + '|' + b.p, ts = ahoraAR();
      const [nuevo] = await redis([['HSETNX', K.recibi, key, ts]]);
      if (!nuevo) { const [ya] = await redis([['HGET', K.recibi, key]]); return enviar(res, 200, { ts: ya, dup: true }); }
      await redis([['HSET', firmaK(b.en), b.p, firma], ['EXPIRE', firmaK(b.en), 34560000]]);
      return enviar(res, 200, { ts });
    }

    if (rol !== 'admin') return enviar(res, 403, { error: 'El usuario PLAYA solo puede cargar propinas nuevas. Para corregir, pedíselo al administrador.' });

    /* ---------- corrección (solo ADMIN): el original no se borra, se agrega el cambio */
    if (op === 'corr') {
      const c = Number(b.c), motivo = String(b.motivo || '').trim();
      if (!esId(b.id) || !esId(b.ref)) return enviar(res, 400, { error: 'Datos inválidos.' });
      if (!(c >= 0) || Math.round(c) !== c || c > MAX_CARGA) return enviar(res, 400, { error: 'Importe inválido.' });
      if (motivo.length < 5) return enviar(res, 400, { error: 'Indicá el motivo de la corrección.' });
      const [act] = await redis([['HGET', K.c, b.ref]]);
      if (!act) return enviar(res, 404, { error: 'La carga no existe.' });
      const cur = JSON.parse(act), p = esId(b.p) ? b.p : cur.p;
      if (cur.c === c && cur.p === p) return enviar(res, 400, { error: 'No hay cambios para guardar.' });
      const [nuevo] = await redis([['HSETNX', K.ids, b.id, '1']]);
      if (!nuevo) { const [n] = await redis([['LLEN', K.ev]]); return enviar(res, 200, { dup: true, n }); }
      const ev = { id: b.id, t: 'corr', ref: b.ref, f: cur.f, p, pAntes: cur.p, c, antes: cur.c, ts: ahoraAR(), por: 'ADMIN', quien: String(b.quien || 'Administrador').slice(0, 60), motivo: motivo.slice(0, 300) };
      const r = await redis([['RPUSH', K.ev, JSON.stringify(ev)], ['HSET', K.c, b.ref, JSON.stringify({ p, f: cur.f, c })],
        ['HINCRBY', K.tot, cur.p, -cur.c], ['HINCRBY', K.tot, p, c], ['HINCRBY', dia(cur.f), cur.p, -cur.c], ['HINCRBY', dia(cur.f), p, c]]);
      return enviar(res, 200, { ev, n: r[0] });
    }

    /* ---------- revisión del administrador sobre un paquete (el comprobante original no cambia)
     * accion: 'ok' (está bien) · 'corr' (corrige importes: mueve la caja) · 'obs' (solo una nota) */
    if (op === 'paqobs') {
      const accion = ['ok', 'corr', 'obs', 'anular'].includes(b.accion) ? b.accion : (b.p ? 'corr' : 'obs');
      const texto = String(b.texto || '').trim() || (accion === 'ok' ? 'Revisado: está OK' : '');
      if (!esId(b.id) || !esId(b.ref)) return enviar(res, 400, { error: 'Datos inválidos.' });
      if (accion !== 'ok' && texto.length < 5) return enviar(res, 400, { error: accion === 'anular' ? 'Indicá el motivo de la anulación (al menos 5 letras).' : accion === 'corr' ? 'Indicá el motivo de la corrección (al menos 5 letras).' : 'Escribí la observación (al menos 5 letras).' });
      const todos = ((await redis([['LRANGE', K.pq, 0, -1]]))[0] || []).map(x => JSON.parse(x));
      const paq = todos.find(x => x.t === 'paq' && x.id === b.ref);
      if (!paq) return enviar(res, 404, { error: 'El paquete no existe.' });
      const act = Object.create(null); paq.items.forEach(i => { act[i.p] = i.c; });
      const obsPaq = todos.filter(x => x.t === 'obs' && x.ref === paq.id);
      if (obsPaq.some(o => o.accion === 'anular') && accion !== 'obs') return enviar(res, 400, { error: 'El paquete ya está anulado.' });
      obsPaq.forEach(o => { if (o.p) act[o.p] = o.c; (o.cambios || []).forEach(c => { act[c.p] = c.c; }); });
      const obs = { id: b.id, t: 'obs', ref: b.ref, n: paq.n, accion, ts: ahoraAR(), quien: String(b.quien || 'Administrador').slice(0, 60), texto: texto.slice(0, 500) };
      if (accion === 'corr') {
        const pedidos = Array.isArray(b.cambios) ? b.cambios : (b.p ? [{ p: b.p, c: b.c }] : []);
        const cambios = [];
        for (const x of pedidos) {
          if (!x || !esId(x.p)) return enviar(res, 400, { error: 'Corrección inválida.' });
          const c = Number(x.c);
          if (!Object.prototype.hasOwnProperty.call(act, x.p) || !(c >= 0) || Math.round(c) !== c || c > MAX_CARGA) return enviar(res, 400, { error: 'Corrección inválida.' });
          if (c !== act[x.p]) cambios.push({ p: x.p, antes: act[x.p], c });
        }
        if (!cambios.length) return enviar(res, 400, { error: 'No hay cambios de importe.' });
        obs.cambios = cambios;
      }
      const [nuevo] = await redis([['HSETNX', K.ids, b.id, '1']]);
      if (!nuevo) return enviar(res, 200, { dup: true });
      const mueve = accion === 'anular' ? -Object.keys(act).reduce((a, p) => a + act[p], 0) : (obs.cambios || []).reduce((a, x) => a + x.c - x.antes, 0);
      const r = await redis([['RPUSH', K.pq, JSON.stringify(obs)]].concat(mueve ? [['HINCRBY', K.pqdia, paq.f, mueve]] : []));
      return enviar(res, 200, { obs, npq: r[0] });
    }

    /* ---------- pasar a la nube las rendiciones de VALORES que estaban guardadas en la PC del administrador */
    if (op === 'valimportar') {
      const lst = Array.isArray(b.valores) ? b.valores : [], cmds = [];
      for (const v of lst) { const l = limpiarV(v); if (l.error) continue; cmds.push(['HSETNX', VAL, v.id, JSON.stringify(Object.assign({ id: v.id, creado: v.creado || ahoraAR(), quien: v.quien || 'Administrador', ed: v.ed || 0, hist: Array.isArray(v.hist) ? v.hist : [] }, l.r, v.mod ? { mod: v.mod } : {}, v.borrado ? { borrado: v.borrado, borradoPor: v.borradoPor || '', borradoMotivo: v.borradoMotivo || '' } : {}))]); }
      if (cmds.length) await redis(cmds);
      return enviar(res, 200, { n: cmds.length });
    }

    /* ---------- pasar a la nube las propinas que ya había (solo con la nube vacía) */
    if (op === 'importar') {
      const evs = Array.isArray(b.eventos) ? b.eventos.filter(e => e && esId(e.id)) : [];
      const [n0] = await redis([['LLEN', K.ev]]);
      if (n0 > 0) return enviar(res, 409, { error: 'La nube ya tiene propinas cargadas.', n: n0 });
      const pqs = Array.isArray(b.paquetes) ? b.paquetes.filter(e => e && esId(e.id)) : [];
      if (pqs.length) {
        const [np] = await redis([['LLEN', K.pq]]);
        if (!np) { const maxN = pqs.reduce((a, x) => Math.max(a, Number(x.n) || 0), 0); await redis([['SET', K.pqdiaOk, '0'], ['RPUSH', K.pq].concat(pqs.map(x => JSON.stringify(x))), ['HSET', K.ids].concat([].concat.apply([], pqs.map(x => [x.id, '1']))), ['SET', K.pqseq, String(maxN)]]); }
      }
      if (!evs.length) return enviar(res, 200, { n: 0 });
      const C = {};
      evs.forEach(e => {
        if (e.t === 'alta' && esFecha(e.f)) C[e.id] = { p: e.p, f: e.f, c: Math.max(0, Math.round(Number(e.c) || 0)) };
        else if (e.t === 'corr' && C[e.ref]) { C[e.ref].c = Math.max(0, Math.round(Number(e.c) || 0)); if (e.p) C[e.ref].p = e.p; }
      });
      const tot = {}, dias = {};
      Object.keys(C).forEach(id => { const x = C[id]; tot[x.p] = (tot[x.p] || 0) + x.c; (dias[x.f] = dias[x.f] || {})[x.p] = ((dias[x.f] || {})[x.p] || 0) + x.c; });
      const cmds = [], lote = 500;
      for (let i = 0; i < evs.length; i += lote) {
        const parte = evs.slice(i, i + lote);
        cmds.push(['RPUSH', K.ev].concat(parte.map(e => JSON.stringify(e))));
        cmds.push(['HSET', K.ids].concat([].concat.apply([], parte.map(e => [e.id, '1']))));
      }
      const ids = Object.keys(C);
      for (let i = 0; i < ids.length; i += lote) cmds.push(['HSET', K.c].concat([].concat.apply([], ids.slice(i, i + lote).map(id => [id, JSON.stringify(C[id])]))));
      if (Object.keys(tot).length) cmds.push(['HSET', K.tot].concat([].concat.apply([], Object.keys(tot).map(p => [p, String(tot[p])]))));
      Object.keys(dias).forEach(f => {
        cmds.push(['HSET', dia(f)].concat([].concat.apply([], Object.keys(dias[f]).map(p => [p, String(dias[f][p])]))));
        const altas = evs.filter(e => e.t === 'alta' && e.f === f);
        if (altas.length) cmds.push(['RPUSH', evd(f)].concat(altas.map(e => JSON.stringify(e))));
      });
      await redis(cmds);
      const [n] = await redis([['LLEN', K.ev]]);
      return enviar(res, 200, { n });
    }

    /* ---------- datos generales: empleados, caja, entregas, ajustes (solo ADMIN) */
    if (op === '' || op === 'datos') {
      const r = await redis([['GET', K.rev], ['GET', K.respHoy]]);
      if (!b || !b.datos || b.datos.app !== 'propinas-bcia') return enviar(res, 400, { error: 'Datos inválidos.' });
      const rev = Number(r[0] || 0);
      if (Number(b.base) !== rev) { const m = await redis([['GET', K.cambio]]); return enviar(res, 409, { error: 'Hay datos más nuevos en la nube.', rev, cambio: m[0] || '' }); }
      const datos = b.datos; delete datos.eventos; delete datos.paquetes; datos.cargas = {};
      const txt = JSON.stringify(datos), nuevo = rev + 1, cambio = String(b.cambio || ''), hoy = hoyAR();
      const emp = { empresa: (datos.config && datos.config.empresa && datos.config.empresa.nombre) || '', empleados: (datos.empleados || []).filter(m => m.activo && m.s === 'PLAYA').map(m => ({ id: m.id, nombre: m.nombre, legajo: m.legajo || '', alta: m.alta || '' })) };
      const cmds = [['SET', K.datos, txt], ['SET', K.rev, String(nuevo)], ['SET', K.cambio, cambio], ['SET', K.emp, JSON.stringify(emp)], ['SET', K.caja, JSON.stringify(resumenCaja(datos))], ['SET', K.pub, JSON.stringify(publicoPagos(datos))]];
      if (r[1] !== hoy) cmds.push(['SET', 'propinas:respaldo:' + hoy, txt, 'EX', 2592000], ['SET', K.respHoy, hoy], ['HSET', K.respIdx, hoy, 'd']);
      await redis(cmds);
      // respaldo semanal COMPLETO (datos + propinas + paquetes), se guarda 1 año
      const lun = new Date(Date.parse(hoy + 'T12:00:00Z') - ((new Date(hoy + 'T12:00:00Z').getUTCDay() + 6) % 7) * 86400000).toISOString().slice(0, 10), ks = 'propinas:respaldo:sem:' + lun;
      const [ya] = await redis([['EXISTS', ks]]);
      if (!ya) {
        const [ev, pq] = await redis([['LRANGE', K.ev, 0, -1], ['LRANGE', K.pq, 0, -1]]);
        const full = Object.assign({}, datos, { eventos: (ev || []).map(x => JSON.parse(x)), paquetes: (pq || []).map(x => JSON.parse(x)), respaldo: { tipo: 'semanal', fecha: ahoraAR() } });
        await redis([['SET', ks, JSON.stringify(full), 'EX', 34560000], ['HSET', K.respIdx, 'sem:' + lun, 's']]);
      }
      return enviar(res, 200, { rol, rev: nuevo, cambio });
    }
    return enviar(res, 400, { error: 'Operación desconocida.' });
  } catch (e) {
    return enviar(res, 500, { error: e.message || String(e) });
  }
};
