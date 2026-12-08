require('dotenv').config();
const crypto = require('crypto');
const express = require('express');
const admin = require('firebase-admin');
const cors = require('cors');
const multer = require('multer');
const { S3Client, PutObjectCommand, DeleteObjectCommand, ListObjectsV2Command, GetObjectCommand } = require('@aws-sdk/client-s3');
const { getSignedUrl } = require('@aws-sdk/s3-request-presigner');

const app = express();
app.use(cors());
app.use(express.json());

// Firebase Admin
const serviceAccount = JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT);

admin.initializeApp({
  credential: admin.credential.cert(serviceAccount),
});

const db = admin.firestore();
console.log('Firebase: Admin inicializado');

// Backblaze B2
const s3 = new S3Client({
  endpoint: process.env.B2_ENDPOINT,
  region: process.env.B2_REGION,
  credentials: {
    accessKeyId: process.env.B2_KEY_ID,
    secretAccessKey: process.env.B2_APPLICATION_KEY,
  },
  forcePathStyle: true,
});

const B2_BUCKET = process.env.B2_BUCKET_NAME;
const B2_PUBLIC_BASE_URL = process.env.B2_PUBLIC_BASE_URL?.replace(/\/$/, '') ?? '';
const upload = multer({ storage: multer.memoryStorage() });

console.log('B2 config:', {
  endpoint: process.env.B2_ENDPOINT,
  region: process.env.B2_REGION,
  bucket: process.env.B2_BUCKET_NAME,
  publicBaseUrl: process.env.B2_PUBLIC_BASE_URL,
});

const FIREBASE_API_KEY = process.env.FIREBASE_API_KEY;
const FACTURAPI_API_KEY = process.env.FACTURAPI_API_KEY || process.env.FACTURAPI_SECRET_KEY || '';
const FACTURAPI_BASE_URL = (process.env.FACTURAPI_BASE_URL || 'https://www.facturapi.io/v2').replace(/\/$/, '');

function parsearListaModelos(raw, fallbackLista) {
  if (typeof raw === 'string' && raw.trim()) {
    const parsed = raw
      .split(/[\n,;]+/)
      .map((s) => s.trim())
      .filter(Boolean);
    if (parsed.length > 0) {
      return [...new Set(parsed)];
    }
  }
  return [...fallbackLista];
}

function crearRotadorModelos(modelos) {
  let indice = -1;
  const enfriamientoHasta = new Map();

  return {
    obtenerOrdenIntentos() {
      if (!modelos.length) return [];
      indice = (indice + 1) % modelos.length;
      const ordenCircular = [];
      for (let i = 0; i < modelos.length; i++) {
        ordenCircular.push(modelos[(indice + i) % modelos.length]);
      }

      const ahora = Date.now();
      const disponibles = [];
      const enEnfriamiento = [];
      for (const m of ordenCircular) {
        const hasta = enfriamientoHasta.get(m) || 0;
        if (hasta <= ahora) {
          disponibles.push(m);
        } else {
          enEnfriamiento.push({ m, hasta });
        }
      }
      enEnfriamiento.sort((a, b) => a.hasta - b.hasta);
      return [...disponibles, ...enEnfriamiento.map((item) => item.m)];
    },

    marcarFallo(modelo, status) {
      let ms = 30000;
      if (status === 429 || status === 503) {
        ms = 60000;
      } else if (status === 404) {
        ms = 600000;
      }
      enfriamientoHasta.set(modelo, Date.now() + ms);
    },
  };
}

// Configuracion de Google AI Studio / Gemini (Chat + Texto a Voz con rotacion de modelos)
const GEMINI_API_KEY = (process.env.GEMINI_API_KEY || process.env.GOOGLE_AI_API_KEY || '').trim();
const GEMINI_API_BASE_URL = (process.env.GEMINI_API_BASE_URL || 'https://generativelanguage.googleapis.com/v1beta').replace(/\/$/, '');
const GEMINI_TTS_MODELS = parsearListaModelos(process.env.GEMINI_TTS_MODELS, [
  'gemini-3.8-flash-lite-tts',
  'gemini-3.8-flash-tts',
  'gemini-3.1-flash-tts',
  'gemini-2.5-flash-tts',
]);
const GEMINI_TTS_VOICE = (process.env.GEMINI_TTS_VOICE || 'Kore').trim();

// Configuracion de IA por variables de entorno (Google AI Studio compatible OpenAI)
const AI_API_URL = (process.env.AI_API_URL || process.env.IA_API_URL || process.env.LLM_API_URL || `${GEMINI_API_BASE_URL}/openai`).replace(/\/$/, '');
const AI_MODELS = parsearListaModelos(process.env.AI_MODELS, [
  'gemini-3.5-flash-lite',
  'gemma-4-31b-it',
]);

const rotadorChatIA = crearRotadorModelos(AI_MODELS);
const rotadorTtsIA = crearRotadorModelos(GEMINI_TTS_MODELS);

function envolverPcmEnWav(pcmBuffer, sampleRate = 24000, numChannels = 1, bitsPerSample = 16) {
  const byteRate = sampleRate * numChannels * (bitsPerSample / 8);
  const blockAlign = numChannels * (bitsPerSample / 8);
  const dataSize = pcmBuffer.length;
  const header = Buffer.alloc(44);

  header.write('RIFF', 0);
  header.writeUInt32LE(36 + dataSize, 4);
  header.write('WAVE', 8);
  header.write('fmt ', 12);
  header.writeUInt32LE(16, 16); // Subchunk1Size (PCM)
  header.writeUInt16LE(1, 20); // AudioFormat (1 = PCM)
  header.writeUInt16LE(numChannels, 22);
  header.writeUInt32LE(sampleRate, 24);
  header.writeUInt32LE(byteRate, 28);
  header.writeUInt16LE(blockAlign, 32);
  header.writeUInt16LE(bitsPerSample, 34);
  header.write('data', 36);
  header.writeUInt32LE(dataSize, 40);

  return Buffer.concat([header, pcmBuffer]);
}

function resolverUrlChatIA() {
  if (!AI_API_URL) return '';
  if (AI_API_URL.endsWith('/chat/completions')) return AI_API_URL;
  if (/generativelanguage\.googleapis\.com\/v\d[^/]*$/i.test(AI_API_URL)) {
    return `${AI_API_URL}/openai/chat/completions`;
  }
  return `${AI_API_URL}/chat/completions`;
}

function limpiarRespuestaIA(texto) {
  if (!texto) return '';
  // Remover etiquetas <think>...</think> que pueden emitir modelos Qwen3
  return String(texto)
    .replace(/<think>[\s\S]*?<\/think>/gi, '')
    .trim();
}

const firebaseAuthUrl = (path) => {
  if (!FIREBASE_API_KEY) return '';
  return `https://identitytoolkit.googleapis.com/v1/${path}?key=${FIREBASE_API_KEY}`;
};

function ensureApiKey(req, res, next) {
  if (!FIREBASE_API_KEY) {
    return res.status(500).json({ error: 'Falta FIREBASE_API_KEY' });
  }
  next();
}

function ensureFacturapiConfig(req, res, next) {
  if (!FACTURAPI_API_KEY) {
    return res.status(500).json({ error: 'Falta FACTURAPI_API_KEY o FACTURAPI_SECRET_KEY' });
  }
  if (!FACTURAPI_BASE_URL) {
    return res.status(500).json({ error: 'Falta FACTURAPI_BASE_URL' });
  }
  next();
}

async function facturapiRequest(path, options = {}) {
  if (!globalThis.fetch) {
    throw new Error('Este entorno de Node no soporta fetch global');
  }

  const url = `${FACTURAPI_BASE_URL}${path}`;
  const headers = {
    Authorization: `Bearer ${FACTURAPI_API_KEY}`,
    'Content-Type': 'application/json',
    ...(options.headers || {}),
  };

  const response = await globalThis.fetch(url, {
    method: options.method || 'GET',
    headers,
    body: options.body !== undefined ? JSON.stringify(options.body) : undefined,
  });

  const contentType = response.headers.get('content-type') || '';
  let payload = null;
  if (contentType.includes('application/json')) {
    payload = await response.json();
  } else {
    const text = await response.text();
    try {
      payload = JSON.parse(text);
    } catch (_) {
      payload = { raw: text };
    }
  }

  return { ok: response.ok, status: response.status, payload };
}

async function facturapiBinaryRequest(path, options = {}) {
  if (!globalThis.fetch) {
    throw new Error('Este entorno de Node no soporta fetch global');
  }

  const url = `${FACTURAPI_BASE_URL}${path}`;
  const headers = {
    Authorization: `Bearer ${FACTURAPI_API_KEY}`,
    ...(options.headers || {}),
  };

  const response = await globalThis.fetch(url, {
    method: options.method || 'GET',
    headers,
    body: options.body !== undefined ? JSON.stringify(options.body) : undefined,
  });

  const contentType = response.headers.get('content-type') || 'application/octet-stream';
  const arrayBuffer = await response.arrayBuffer();
  const buffer = Buffer.from(arrayBuffer);

  return {
    ok: response.ok,
    status: response.status,
    contentType,
    buffer,
  };
}

async function authenticateToken(req, res, next) {
  const auth = req.headers['authorization'];
  if (!auth || !auth.toString().startsWith('Bearer ')) {
    return res.status(401).json({ error: 'Token requerido' });
  }
  const token = auth.toString().replace('Bearer ', '');
  try {
    const decoded = await admin.auth().verifyIdToken(token);
    req.firebaseUid = decoded.uid;
    next();
  } catch (err) {
    return res.status(401).json({ error: 'Token invalido' });
  }
}

function nombreVisibleUsuario(doc) {
  if (!doc) return null;
  const n = doc.nombre != null ? String(doc.nombre).trim() : '';
  if (n) return n;
  if (doc.email) return String(doc.email);
  return null;
}

// Custom token para Firebase Client SDK (Firestore snapshots en Flutter)
app.post('/auth/custom-token', authenticateToken, async (req, res) => {
  try {
    const customToken = await admin.auth().createCustomToken(req.firebaseUid);
    res.json({ customToken });
  } catch (err) {
    console.error('custom-token', err);
    res.status(500).json({ error: err.message });
  }
});

// --- Mensajes (cliente / trabajador) ---

function makeConversationId(uidA, uidB) {
  return [uidA, uidB].sort().join('_');
}

function normalizeRol(rol) {
  return String(rol ?? 'cliente').toLowerCase();
}

async function fetchUsuarioDoc(uid) {
  const doc = await db.collection('usuarios').doc(uid).get();
  if (!doc.exists) return null;
  return { id: doc.id, ...doc.data() };
}

function assertParticipant(convData, uid) {
  const parts = convData?.participantes;
  if (!Array.isArray(parts) || !parts.includes(uid)) {
    return false;
  }
  return true;
}

function tsToIso(v) {
  if (v && typeof v.toDate === 'function') return v.toDate().toISOString();
  return null;
}

// Crear o asegurar conversacion cliente-trabajador (mismo id para ambos lados)
app.post('/mensajes/conversaciones', authenticateToken, async (req, res) => {
  const otroUid = req.body?.otroUid;
  if (!otroUid || typeof otroUid !== 'string') {
    return res.status(400).json({ error: 'Body requiere otroUid (string)' });
  }
  const meUid = req.firebaseUid;
  if (otroUid === meUid) {
    return res.status(400).json({ error: 'No puedes conversar contigo mismo' });
  }

  try {
    const [yo, otro] = await Promise.all([fetchUsuarioDoc(meUid), fetchUsuarioDoc(otroUid)]);
    if (!yo) return res.status(404).json({ error: 'Tu usuario no existe en usuarios' });
    if (!otro) return res.status(404).json({ error: 'Usuario destino no encontrado' });

    const rolYo = normalizeRol(yo.rol);
    const rolOtro = normalizeRol(otro.rol);
    const okPair =
      (rolYo === 'cliente' && rolOtro === 'trabajador') ||
      (rolYo === 'trabajador' && rolOtro === 'cliente');
    if (!okPair) {
      return res.status(403).json({ error: 'Solo se permiten conversaciones entre cliente y trabajador' });
    }

    const conversationId = makeConversationId(meUid, otroUid);
    const clienteUid = rolYo === 'cliente' ? meUid : otroUid;
    const trabajadorUid = rolYo === 'trabajador' ? meUid : otroUid;

    const ref = db.collection('conversaciones').doc(conversationId);
    const existente = await ref.get();
    const clienteDoc = rolYo === 'cliente' ? yo : otro;
    const trabajadorDoc = rolYo === 'trabajador' ? yo : otro;
    const payload = {
      participantes: [meUid, otroUid],
      clienteUid,
      trabajadorUid,
      clienteNombre: nombreVisibleUsuario(clienteDoc),
      trabajadorNombre: nombreVisibleUsuario(trabajadorDoc),
      clienteFoto: clienteDoc.foto || '',
      trabajadorFoto: trabajadorDoc.foto || '',
      updatedAt: admin.firestore.FieldValue.serverTimestamp(),
    };
    if (!existente.exists) {
      payload.creado = admin.firestore.FieldValue.serverTimestamp();
    }
    await ref.set(payload, { merge: true });

    res.status(200).json({ conversationId });
  } catch (err) {
    console.error('mensajes/conversaciones POST', err);
    res.status(500).json({ error: err.message });
  }
});

// Listar conversaciones del usuario actual
app.get('/mensajes/conversaciones', authenticateToken, async (req, res) => {
  const meUid = req.firebaseUid;
  try {
    const snap = await db
      .collection('conversaciones')
      .where('participantes', 'array-contains', meUid)
      .orderBy('updatedAt', 'desc')
      .limit(50)
      .get();

    const items = snap.docs.map((doc) => {
      const data = doc.data();
      return {
        id: doc.id,
        participantes: data.participantes,
        clienteUid: data.clienteUid,
        trabajadorUid: data.trabajadorUid,
        clienteFoto: data.clienteFoto ?? '',
        trabajadorFoto: data.trabajadorFoto ?? '',
        ultimoMensaje: data.ultimoMensaje ?? null,
        ultimoSenderUid: data.ultimoSenderUid ?? null,
        updatedAt: tsToIso(data.updatedAt),
        creado: tsToIso(data.creado),
      };
    });

    const uidSet = new Set();
    for (const it of items) {
      if (it.clienteUid) uidSet.add(it.clienteUid);
      if (it.trabajadorUid) uidSet.add(it.trabajadorUid);
    }
    const nombrePorUid = {};
    const fotoPorUid = {};
    await Promise.all(
      [...uidSet].map(async (uid) => {
        const udoc = await db.collection('usuarios').doc(uid).get();
        if (udoc.exists) {
          const d = udoc.data();
          nombrePorUid[uid] = (d.nombre && String(d.nombre).trim()) || d.email || uid;
          fotoPorUid[uid] = d.foto || '';
        }
      }),
    );

    const enriched = items.map((it) => ({
      ...it,
      clienteNombre: it.clienteUid ? (nombrePorUid[it.clienteUid] ?? null) : null,
      trabajadorNombre: it.trabajadorUid ? (nombrePorUid[it.trabajadorUid] ?? null) : null,
      clienteFoto: it.clienteUid ? (fotoPorUid[it.clienteUid] ?? it.clienteFoto ?? '') : '',
      trabajadorFoto: it.trabajadorUid ? (fotoPorUid[it.trabajadorUid] ?? it.trabajadorFoto ?? '') : '',
    }));
    res.json(enriched);
  } catch (err) {
    console.error('mensajes/conversaciones GET', err);
    res.status(500).json({ error: err.message });
  }
});

// Listar mensajes de una conversacion
app.get('/mensajes/conversaciones/:conversationId/mensajes', authenticateToken, async (req, res) => {
  const meUid = req.firebaseUid;
  const { conversationId } = req.params;
  const limitNum = Math.min(parseInt(req.query.limit, 10) || 50, 100);
  const antesDe = req.query.antesDe;

  try {
    const convRef = db.collection('conversaciones').doc(conversationId);
    const convSnap = await convRef.get();
    if (!convSnap.exists) {
      return res.status(404).json({ error: 'Conversacion no encontrada' });
    }
    const convData = convSnap.data();
    if (!assertParticipant(convData, meUid)) {
      return res.status(403).json({ error: 'No participas en esta conversacion' });
    }

    let q = convRef.collection('mensajes').orderBy('createdAt', 'desc').limit(limitNum);
    if (antesDe) {
      const cursor = await convRef.collection('mensajes').doc(antesDe).get();
      if (cursor.exists) {
        q = q.startAfter(cursor);
      }
    }
    const snap = await q.get();
    const mensajes = snap.docs.map((doc) => {
      const d = doc.data();
      return {
        id: doc.id,
        conversationId,
        senderUid: d.senderUid,
        tipo: d.tipo || 'texto',
        texto: d.texto || '',
        mediaUrl: d.mediaUrl || null,
        latitud: d.latitud != null ? Number(d.latitud) : null,
        longitud: d.longitud != null ? Number(d.longitud) : null,
        duracionSegundos: d.duracionSegundos != null ? Number(d.duracionSegundos) : null,
        createdAt: tsToIso(d.createdAt),
      };
    });
    res.json(mensajes);
  } catch (err) {
    console.error('mensajes GET lista', err);
    res.status(500).json({ error: err.message });
  }
});

// Enviar mensaje
app.post('/mensajes/conversaciones/:conversationId', authenticateToken, async (req, res) => {
  const meUid = req.firebaseUid;
  const { conversationId } = req.params;
  const tipo = (req.body?.tipo ?? 'texto').toString().trim();
  const mediaUrl = req.body?.mediaUrl ? String(req.body.mediaUrl).trim() : null;
  const latitud = typeof req.body?.latitud === 'number' ? req.body.latitud : (req.body?.latitud != null ? parseFloat(req.body.latitud) : null);
  const longitud = typeof req.body?.longitud === 'number' ? req.body.longitud : (req.body?.longitud != null ? parseFloat(req.body.longitud) : null);
  const duracionSegundos = typeof req.body?.duracionSegundos === 'number' ? req.body.duracionSegundos : (req.body?.duracionSegundos != null ? parseInt(req.body.duracionSegundos, 10) : null);
  const texto = (req.body?.texto ?? '').toString().trim();

  if (tipo === 'texto' && !texto) {
    return res.status(400).json({ error: 'texto es obligatorio' });
  }
  if (tipo === 'imagen' && !mediaUrl) {
    return res.status(400).json({ error: 'mediaUrl es obligatorio para imagen' });
  }
  if (tipo === 'audio' && !mediaUrl) {
    return res.status(400).json({ error: 'mediaUrl es obligatorio para audio' });
  }
  if (tipo === 'ubicacion' && (latitud == null || longitud == null)) {
    return res.status(400).json({ error: 'latitud y longitud son obligatorios para ubicacion' });
  }

  let preview = texto;
  if (tipo === 'imagen') preview = 'Foto';
  else if (tipo === 'audio') preview = 'Mensaje de voz';
  else if (tipo === 'ubicacion') preview = 'Ubicación';

  try {
    const convRef = db.collection('conversaciones').doc(conversationId);
    const convSnap = await convRef.get();
    if (!convSnap.exists) {
      return res.status(404).json({ error: 'Conversacion no encontrada' });
    }
    const convData = convSnap.data();
    if (!assertParticipant(convData, meUid)) {
      return res.status(403).json({ error: 'No participas en esta conversacion' });
    }

    const msgPayload = {
      senderUid: meUid,
      tipo,
      texto,
      createdAt: admin.firestore.FieldValue.serverTimestamp(),
    };
    if (mediaUrl) msgPayload.mediaUrl = mediaUrl;
    if (latitud != null) msgPayload.latitud = latitud;
    if (longitud != null) msgPayload.longitud = longitud;
    if (duracionSegundos != null) msgPayload.duracionSegundos = duracionSegundos;

    const msgRef = await convRef.collection('mensajes').add(msgPayload);

    await convRef.update({
      ultimoMensaje: preview,
      ultimoSenderUid: meUid,
      updatedAt: admin.firestore.FieldValue.serverTimestamp(),
    });

    res.status(201).json({ id: msgRef.id, conversationId });
  } catch (err) {
    console.error('mensajes POST enviar', err);
    res.status(500).json({ error: err.message });
  }
});

// --- Reservaciones y relacion cliente-trabajador ---

const ESTADO_TRABAJO = {
  PENDIENTE: 'pendiente',
  CONFIRMADO: 'confirmado',
  EN_CURSO: 'en_curso',
  COMPLETADO: 'completado',
  CANCELADO: 'cancelado',
};

const ORDEN_ESTADOS_TRABAJO = [
  ESTADO_TRABAJO.PENDIENTE,
  ESTADO_TRABAJO.CONFIRMADO,
  ESTADO_TRABAJO.EN_CURSO,
  ESTADO_TRABAJO.COMPLETADO,
];

function normalizarEstadoTrabajo(valor) {
  const v = String(valor ?? '').trim().toLowerCase();
  return ORDEN_ESTADOS_TRABAJO.includes(v) || v === ESTADO_TRABAJO.CANCELADO ? v : null;
}

function parseMesQuery(valor) {
  const raw = String(valor ?? '').trim();
  if (!raw) return null;
  const m = /^(\d{4})-(\d{2})$/.exec(raw);
  if (!m) return null;
  const year = Number(m[1]);
  const month = Number(m[2]);
  if (!Number.isFinite(year) || !Number.isFinite(month) || month < 1 || month > 12) return null;
  return { year, month };
}

function serializarReservacion(doc) {
  const data = doc.data() || {};
  return {
    id: doc.id,
    ...data,
    creado: tsToIso(data.creado),
    actualizado: tsToIso(data.actualizado),
    pagadoEn: tsToIso(data.pagadoEn),
  };
}

function esErrorIndiceFirestore(err) {
  const code = Number(err?.code);
  const message = String(err?.message || '');
  const lower = message.toLowerCase();
  return (
    code === 9 ||
    message.includes('FAILED_PRECONDITION') ||
    lower.includes('requires an index')
  );
}

function ordenarReservacionesPorCreadoDesc(items) {
  return [...items].sort((a, b) => {
    const tA = a?.creado ? Date.parse(a.creado) : NaN;
    const tB = b?.creado ? Date.parse(b.creado) : NaN;
    const nA = Number.isFinite(tA) ? tA : 0;
    const nB = Number.isFinite(tB) ? tB : 0;
    return nB - nA;
  });
}

// La relacion calificable existe solo si hay al menos una reservacion completada y pagada.
async function existeRelacionCalificable(clienteUid, trabajadorUid) {
  const snap = await db
    .collection('reservaciones')
    .where('clienteUid', '==', clienteUid)
    .where('trabajadorUid', '==', trabajadorUid)
    .where('estadoTrabajo', '==', ESTADO_TRABAJO.COMPLETADO)
    .where('pagado', '==', true)
    .limit(1)
    .get();
  return !snap.empty;
}

// El cliente crea una reservacion hacia un trabajador.
app.post('/reservaciones', authenticateToken, async (req, res) => {
  const meUid = req.firebaseUid;
  const body = req.body || {};
  const trabajadorUid = typeof body.trabajadorUid === 'string' ? body.trabajadorUid.trim() : '';
  if (!trabajadorUid) {
    return res.status(400).json({ error: 'trabajadorUid es obligatorio' });
  }
  if (trabajadorUid === meUid) {
    return res.status(400).json({ error: 'No puedes reservarte a ti mismo' });
  }

  try {
    const [yo, trabajador] = await Promise.all([
      fetchUsuarioDoc(meUid),
      fetchUsuarioDoc(trabajadorUid),
    ]);
    if (!yo) return res.status(404).json({ error: 'Tu usuario no existe en usuarios' });
    if (!trabajador) return res.status(404).json({ error: 'Trabajador no encontrado' });
    if (normalizeRol(yo.rol) !== 'cliente') {
      return res.status(403).json({ error: 'Solo un cliente puede crear reservaciones' });
    }
    if (normalizeRol(trabajador.rol) !== 'trabajador') {
      return res.status(403).json({ error: 'El destino no es un trabajador' });
    }

    const fecha = typeof body.fecha === 'string' ? body.fecha.trim() : '';
    const metodoPago = body.pago != null ? String(body.pago).trim() : 'Efectivo';
    const payload = {
      clienteUid: meUid,
      trabajadorUid,
      clienteNombre: nombreVisibleUsuario(yo),
      trabajadorNombre: nombreVisibleUsuario(trabajador),
      fecha: fecha || null,
      direccion: body.direccion != null ? String(body.direccion).trim() : '',
      referencias: body.referencias != null ? String(body.referencias).trim() : '',
      telefono: body.telefono != null ? String(body.telefono).trim() : '',
      detalle: body.detalle != null ? String(body.detalle).trim() : '',
      urgencia: body.urgencia != null ? String(body.urgencia).trim() : 'Normal',
      metodoPago: metodoPago || 'Efectivo',
      pago: metodoPago || 'Efectivo', // compatibilidad con clientes previos
      estadoTrabajo: ESTADO_TRABAJO.PENDIENTE,
      pagado: false,
      pagadoEn: null,
      creado: admin.firestore.FieldValue.serverTimestamp(),
      actualizado: admin.firestore.FieldValue.serverTimestamp(),
    };
    const ref = await db.collection('reservaciones').add(payload);
    res.status(201).json({ id: ref.id });
  } catch (err) {
    console.error('reservaciones POST', err);
    res.status(500).json({ error: err.message });
  }
});

// Lista reservaciones del usuario autenticado para poblar calendario (cliente o trabajador).
app.get('/reservaciones/mias', authenticateToken, async (req, res) => {
  const meUid = req.firebaseUid;
  const rolQuery = String(req.query.rol ?? '').trim().toLowerCase();
  const mes = parseMesQuery(req.query.mes);
  if (req.query.mes != null && !mes) {
    return res.status(400).json({ error: 'mes invalido, usa formato YYYY-MM' });
  }

  try {
    const meDoc = await fetchUsuarioDoc(meUid);
    if (!meDoc) return res.status(404).json({ error: 'Usuario no encontrado' });
    const rolUsuario = normalizeRol(meDoc.rol);
    const rol = rolQuery || rolUsuario;
    if (rol !== 'cliente' && rol !== 'trabajador') {
      return res.status(400).json({ error: 'rol invalido, usa cliente o trabajador' });
    }
    if (rol !== rolUsuario) {
      return res.status(403).json({ error: 'No puedes consultar reservaciones de otro rol' });
    }

    const campo = rol === 'cliente' ? 'clienteUid' : 'trabajadorUid';
    let docs = [];
    try {
      const snap = await db
        .collection('reservaciones')
        .where(campo, '==', meUid)
        .orderBy('creado', 'desc')
        .limit(200)
        .get();
      docs = snap.docs;
    } catch (queryErr) {
      if (!esErrorIndiceFirestore(queryErr)) throw queryErr;
      console.warn(
        '[reservaciones/mias] Fallback sin indice compuesto:',
        queryErr.message || queryErr
      );
      const snap = await db
        .collection('reservaciones')
        .where(campo, '==', meUid)
        .limit(200)
        .get();
      docs = snap.docs;
    }

    let items = docs.map(serializarReservacion);
    items = ordenarReservacionesPorCreadoDesc(items);
    items = items.filter((item) => {
      if (!mes) return true;
      const fecha = item.fecha && typeof item.fecha === 'string' ? new Date(item.fecha) : null;
      if (!fecha || Number.isNaN(fecha.getTime())) return false;
      return fecha.getFullYear() === mes.year && fecha.getMonth() + 1 === mes.month;
    });

    res.json(items);
  } catch (err) {
    console.error('reservaciones/mias GET', err);
    res.status(500).json({ error: err.message });
  }
});

// El trabajador dueño actualiza el estado del trabajo.
app.patch('/reservaciones/:id/estado-trabajo', authenticateToken, async (req, res) => {
  const meUid = req.firebaseUid;
  const id = String(req.params.id || '').trim();
  const estadoNuevo = normalizarEstadoTrabajo(req.body?.estadoTrabajo);
  if (!id) return res.status(400).json({ error: 'id de reservacion obligatorio' });
  if (!estadoNuevo) {
    return res.status(400).json({ error: 'estadoTrabajo invalido' });
  }

  try {
    const meDoc = await fetchUsuarioDoc(meUid);
    if (!meDoc) return res.status(404).json({ error: 'Usuario no encontrado' });
    if (normalizeRol(meDoc.rol) !== 'trabajador') {
      return res.status(403).json({ error: 'Solo un trabajador puede actualizar estado de trabajo' });
    }

    const ref = db.collection('reservaciones').doc(id);
    const snap = await ref.get();
    if (!snap.exists) return res.status(404).json({ error: 'Reservacion no encontrada' });
    const data = snap.data();
    if (data.trabajadorUid !== meUid) {
      return res.status(403).json({ error: 'Solo el trabajador dueño puede actualizar esta reservacion' });
    }
    const estadoActual = normalizarEstadoTrabajo(data.estadoTrabajo) || ESTADO_TRABAJO.PENDIENTE;
    const idxActual = ORDEN_ESTADOS_TRABAJO.indexOf(estadoActual);
    const idxNuevo = ORDEN_ESTADOS_TRABAJO.indexOf(estadoNuevo);
    const transicionCancelada = estadoNuevo === ESTADO_TRABAJO.CANCELADO;

    if (!transicionCancelada) {
      if (idxNuevo < 0 || idxActual < 0) {
        return res.status(409).json({ error: 'Transicion de estado invalida' });
      }
      if (idxNuevo < idxActual) {
        return res.status(409).json({ error: 'No se permite retroceder estado de trabajo' });
      }
      if (idxNuevo - idxActual > 1) {
        return res.status(409).json({ error: 'Debes avanzar estado de trabajo paso a paso' });
      }
    }

    await ref.update({
      estadoTrabajo: estadoNuevo,
      actualizado: admin.firestore.FieldValue.serverTimestamp(),
    });
    const actualizado = await ref.get();
    res.json(serializarReservacion(actualizado));
  } catch (err) {
    console.error('reservaciones estado-trabajo PATCH', err);
    res.status(500).json({ error: err.message });
  }
});

// El cliente dueño confirma pago una vez completado el trabajo.
app.patch('/reservaciones/:id/confirmar-pago', authenticateToken, async (req, res) => {
  const meUid = req.firebaseUid;
  const id = String(req.params.id || '').trim();
  if (!id) return res.status(400).json({ error: 'id de reservacion obligatorio' });

  try {
    const meDoc = await fetchUsuarioDoc(meUid);
    if (!meDoc) return res.status(404).json({ error: 'Usuario no encontrado' });
    if (normalizeRol(meDoc.rol) !== 'cliente') {
      return res.status(403).json({ error: 'Solo un cliente puede confirmar pago' });
    }

    const ref = db.collection('reservaciones').doc(id);
    const snap = await ref.get();
    if (!snap.exists) return res.status(404).json({ error: 'Reservacion no encontrada' });
    const data = snap.data();
    if (data.clienteUid !== meUid) {
      return res.status(403).json({ error: 'Solo el cliente dueño puede confirmar pago' });
    }
    if (normalizarEstadoTrabajo(data.estadoTrabajo) !== ESTADO_TRABAJO.COMPLETADO) {
      return res.status(409).json({ error: 'Solo puedes confirmar pago cuando el trabajo este completado' });
    }
    if (data.pagado === true) {
      const ya = serializarReservacion(snap);
      return res.json({ ...ya, pagoYaConfirmado: true });
    }

    await ref.update({
      pagado: true,
      pagadoEn: admin.firestore.FieldValue.serverTimestamp(),
      actualizado: admin.firestore.FieldValue.serverTimestamp(),
    });
    const actualizado = await ref.get();
    res.json(serializarReservacion(actualizado));
  } catch (err) {
    console.error('reservaciones confirmar-pago PATCH', err);
    res.status(500).json({ error: err.message });
  }
});

// --- Calificaciones de trabajadores ---

function calificacionDocId(clienteUid, trabajadorUid) {
  return `${clienteUid}_${trabajadorUid}`;
}

// Devuelve el valor saneado (multiplo de 0.5 entre 0.5 y 5) o null si es invalido.
function normalizarEstrellas(valor) {
  const n = Number(valor);
  if (!Number.isFinite(n)) return null;
  if (n < 0.5 || n > 5) return null;
  if (Math.round(n * 2) !== n * 2) return null;
  return Math.round(n * 2) / 2;
}

// Contexto para la UI del cliente: si puede calificar, su calificacion actual y el promedio del trabajador.
app.get('/calificaciones/:trabajadorUid/contexto', authenticateToken, async (req, res) => {
  const meUid = req.firebaseUid;
  const trabajadorUid = String(req.params.trabajadorUid || '').trim();
  if (!trabajadorUid) {
    return res.status(400).json({ error: 'trabajadorUid es obligatorio' });
  }

  try {
    const [meDoc, trabajador] = await Promise.all([fetchUsuarioDoc(meUid), fetchUsuarioDoc(trabajadorUid)]);
    if (!meDoc) return res.status(404).json({ error: 'Usuario no encontrado' });
    if (!trabajador) return res.status(404).json({ error: 'Trabajador no encontrado' });

    const esCliente = normalizeRol(meDoc.rol) === 'cliente';
    const [puedeCalificar, miDoc] = await Promise.all([
      esCliente ? existeRelacionCalificable(meUid, trabajadorUid) : Promise.resolve(false),
      db.collection('calificaciones').doc(calificacionDocId(meUid, trabajadorUid)).get(),
    ]);

    const promedio = Number(trabajador.calificacion) || 0;
    const total = Number(trabajador.numCalificaciones) || 0;
    const miCalificacion = miDoc.exists ? (Number(miDoc.data().estrellas) || null) : null;

    res.json({
      puedeCalificar,
      miCalificacion,
      promedio,
      total,
      mensajeBloqueo: puedeCalificar
        ? null
        : 'Debes tener una reservacion completada y pagada con este trabajador',
    });
  } catch (err) {
    console.error('calificaciones contexto GET', err);
    res.status(500).json({ error: err.message });
  }
});

// El cliente califica (o edita su calificacion) a un trabajador con el que tiene reservacion completada y pagada.
app.post('/calificaciones', authenticateToken, async (req, res) => {
  const meUid = req.firebaseUid;
  const body = req.body || {};
  const trabajadorUid = typeof body.trabajadorUid === 'string' ? body.trabajadorUid.trim() : '';
  const estrellas = normalizarEstrellas(body.estrellas);
  if (!trabajadorUid) {
    return res.status(400).json({ error: 'trabajadorUid es obligatorio' });
  }
  if (estrellas === null) {
    return res.status(400).json({ error: 'estrellas debe ser multiplo de 0.5 entre 0.5 y 5' });
  }
  if (trabajadorUid === meUid) {
    return res.status(400).json({ error: 'No puedes calificarte a ti mismo' });
  }

  try {
    const [yo, trabajador] = await Promise.all([
      fetchUsuarioDoc(meUid),
      fetchUsuarioDoc(trabajadorUid),
    ]);
    if (!yo) return res.status(404).json({ error: 'Tu usuario no existe en usuarios' });
    if (!trabajador) return res.status(404).json({ error: 'Trabajador no encontrado' });
    if (normalizeRol(yo.rol) !== 'cliente') {
      return res.status(403).json({ error: 'Solo un cliente puede calificar' });
    }
    if (normalizeRol(trabajador.rol) !== 'trabajador') {
      return res.status(403).json({ error: 'El destino no es un trabajador' });
    }

    const tieneRelacion = await existeRelacionCalificable(meUid, trabajadorUid);
    if (!tieneRelacion) {
      return res.status(403).json({
        error: 'Debes tener una reservacion completada y pagada con este trabajador para calificarlo',
      });
    }

    const califRef = db.collection('calificaciones').doc(calificacionDocId(meUid, trabajadorUid));
    const trabajadorRef = db.collection('usuarios').doc(trabajadorUid);

    const resultado = await db.runTransaction(async (t) => {
      const [califSnap, trabajadorSnap] = await Promise.all([t.get(califRef), t.get(trabajadorRef)]);
      const tData = trabajadorSnap.exists ? trabajadorSnap.data() : {};

      let suma = Number(tData.sumaCalificaciones);
      let num = Number(tData.numCalificaciones);
      if (!Number.isFinite(suma)) suma = 0;
      if (!Number.isFinite(num)) num = 0;

      const anterior = califSnap.exists ? Number(califSnap.data().estrellas) : null;
      if (anterior != null && Number.isFinite(anterior)) {
        suma = suma - anterior + estrellas;
      } else {
        suma = suma + estrellas;
        num = num + 1;
      }

      const promedio = num > 0 ? Math.round((suma / num) * 10) / 10 : 0;

      t.set(
        califRef,
        {
          clienteUid: meUid,
          trabajadorUid,
          estrellas,
          actualizado: admin.firestore.FieldValue.serverTimestamp(),
          ...(califSnap.exists ? {} : { creado: admin.firestore.FieldValue.serverTimestamp() }),
        },
        { merge: true },
      );

      t.set(
        trabajadorRef,
        { sumaCalificaciones: suma, numCalificaciones: num, calificacion: promedio },
        { merge: true },
      );

      return { promedio, total: num, miCalificacion: estrellas };
    });

    res.status(200).json(resultado);
  } catch (err) {
    console.error('calificaciones POST', err);
    res.status(500).json({ error: err.message });
  }
});

// Registro de usuario por correo y password
app.post('/auth/register', async (req, res) => {
  const { email, password, rol = 'cliente', categoria, subcategoria, nombre } = req.body;
  if (!email || !password) {
    return res.status(400).json({ error: 'Email y password son obligatorios' });
  }

  try {
    const userRecord = await admin.auth().createUser({ email, password });
    await db.collection('usuarios').doc(userRecord.uid).set({
      uid: userRecord.uid,
      email,
      nombre: nombre ?? null,
      rol,
      categoria: categoria ?? null,
      subcategoria: subcategoria ?? null,
      createdAt: admin.firestore.FieldValue.serverTimestamp(),
    });
    res.status(201).json({ uid: userRecord.uid });
  } catch (err) {
    console.error('Auth register error', err);
    if (err.code === 'auth/email-already-exists') {
      return res.status(409).json({ error: 'Email ya registrado' });
    }
    res.status(500).json({ error: err.message });
  }
});

// Login con Firebase REST API
app.post('/auth/login', ensureApiKey, async (req, res) => {
  const { email, password } = req.body;
  if (!email || !password) {
    return res.status(400).json({ error: 'Email y password son obligatorios' });
  }

  try {
    const response = await fetch(firebaseAuthUrl('accounts:signInWithPassword'), {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        email,
        password,
        returnSecureToken: true,
      }),
    });
    const data = await response.json();
    if (!response.ok) {
      return res.status(response.status).json(data);
    }
    res.json(data);
  } catch (err) {
    console.error('Auth login error', err);
    res.status(500).json({ error: err.message });
  }
});

app.get('/usuarios/me', authenticateToken, async (req, res) => {
  try {
    const uid = req.firebaseUid;
    if (!uid) {
      return res.status(401).json({ error: 'UID no encontrado' });
    }
    const doc = await db.collection('usuarios').doc(uid).get();
    if (!doc.exists) {
      return res.status(404).json({ error: 'Usuario no encontrado' });
    }
    res.json({ id: doc.id, ...doc.data() });
  } catch (err) {
    console.error('Perfil error', err);
    res.status(500).json({ error: err.message });
  }
});

// Verificar token de Firebase Auth
app.post('/firebase/verify-token', async (req, res) => {
  const { token } = req.body;
  if (!token) return res.status(400).send('Token requerido');
  try {
    const decoded = await admin.auth().verifyIdToken(token);
    res.json({ uid: decoded.uid, email: decoded.email });
  } catch (err) {
    res.status(401).json({ error: 'Token invalido' });
  }
});

// Obtener imagenes del laboratorio
app.get('/firebase/laboratorio', async (req, res) => {
  try {
    const snapshot = await db
      .collection('laboratorio_uploads')
      .get();

    const entries = snapshot.docs.map(doc => {
      const data = doc.data();
      const createdAt = data.createdAt;
      return {
        id: doc.id,
        key: data.key,
        url: data.url,
        originalName: data.originalName,
        createdAt: createdAt && typeof createdAt.toDate === 'function'
          ? createdAt.toDate().toISOString()
          : null,
      };
    });

    res.json(entries);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Leer coleccion
app.get('/firebase/:coleccion', async (req, res) => {
  try {
    let query = db.collection(req.params.coleccion);
    // Filtros opcionales: ?campo=valor (excluye parametros internos)
    const skip = new Set(['limit', 'offset']);
    for (const [key, value] of Object.entries(req.query)) {
      if (!skip.has(key)) query = query.where(key, '==', value);
    }
    const snapshot = await query.get();
    const docs = snapshot.docs.map(doc => ({ id: doc.id, ...doc.data() }));
    res.json(docs);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Insertar documento
app.post('/firebase/:coleccion', async (req, res) => {
  try {
    const ref = await db.collection(req.params.coleccion).add(req.body);
    res.json({ id: ref.id });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Actualizar documento por ID
app.patch('/firebase/:coleccion/:id', async (req, res) => {
  try {
    await db.collection(req.params.coleccion).doc(req.params.id).update(req.body);
    res.json({ ok: true });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Insertar multiples documentos en batch
app.post('/firebase/:coleccion/batch', async (req, res) => {
  const { docs } = req.body;
  if (!Array.isArray(docs) || docs.length === 0) {
    return res.status(400).json({ error: 'Se requiere array "docs"' });
  }
  try {
    const collection = db.collection(req.params.coleccion);
    const batch = db.batch();
    docs.forEach(doc => {
      const ref = collection.doc();
      batch.set(ref, { ...doc, creado: admin.firestore.FieldValue.serverTimestamp() });
    });
    await batch.commit();
    res.json({ insertados: docs.length });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Estado del backend
app.get('/status', (req, res) => {
  res.json({ status: 'ok', timestamp: new Date().toISOString() });
});

// Facturapi: facturacion segura desde el backend
app.get('/facturacion/facturapi/estado', authenticateToken, ensureFacturapiConfig, (req, res) => {
  res.json({
    configurada: true,
    baseUrl: FACTURAPI_BASE_URL,
    tieneClave: Boolean(FACTURAPI_API_KEY),
  });
});

app.post('/facturacion/facturapi/productos', authenticateToken, ensureFacturapiConfig, async (req, res) => {
  try {
    const payload = req.body && typeof req.body === 'object' ? req.body : {};
    const respuesta = await facturapiRequest('/products', {
      method: 'POST',
      body: payload,
    });

    return res.status(respuesta.status).json(respuesta.payload);
  } catch (error) {
    return res.status(500).json({ error: error.message });
  }
});

app.get('/facturacion/facturapi/productos/:id', authenticateToken, ensureFacturapiConfig, async (req, res) => {
  try {
    const respuesta = await facturapiRequest(`/products/${encodeURIComponent(req.params.id)}`);
    return res.status(respuesta.status).json(respuesta.payload);
  } catch (error) {
    return res.status(500).json({ error: error.message });
  }
});

app.post('/facturacion/facturapi/facturas', authenticateToken, ensureFacturapiConfig, async (req, res) => {
  try {
    const payload = req.body && typeof req.body === 'object' ? req.body : {};
    const respuesta = await facturapiRequest('/invoices', {
      method: 'POST',
      body: payload,
    });

    return res.status(respuesta.status).json(respuesta.payload);
  } catch (error) {
    return res.status(500).json({ error: error.message });
  }
});

app.get('/facturacion/facturapi/facturas', authenticateToken, ensureFacturapiConfig, async (req, res) => {
  try {
    const query = new URLSearchParams();
    Object.entries(req.query || {}).forEach(([key, value]) => {
      if (value !== undefined && value !== null && String(value).trim()) {
        query.set(key, String(value));
      }
    });

    const sufijo = query.toString() ? `?${query.toString()}` : '';
    const respuesta = await facturapiRequest(`/invoices${sufijo}`);
    return res.status(respuesta.status).json(respuesta.payload);
  } catch (error) {
    return res.status(500).json({ error: error.message });
  }
});

app.get('/facturacion/facturapi/facturas/:id', authenticateToken, ensureFacturapiConfig, async (req, res) => {
  try {
    const respuesta = await facturapiRequest(`/invoices/${encodeURIComponent(req.params.id)}`);
    return res.status(respuesta.status).json(respuesta.payload);
  } catch (error) {
    return res.status(500).json({ error: error.message });
  }
});

app.get('/facturacion/facturapi/facturas/:id/pdf', authenticateToken, ensureFacturapiConfig, async (req, res) => {
  try {
    const respuesta = await facturapiBinaryRequest(`/invoices/${encodeURIComponent(req.params.id)}/pdf`, {
      headers: {
        Accept: 'application/pdf',
      },
    });

    res.status(respuesta.status);
    res.setHeader('Content-Type', respuesta.contentType);
    res.setHeader('Content-Length', respuesta.buffer.length);
    return res.send(respuesta.buffer);
  } catch (error) {
    return res.status(500).json({ error: error.message });
  }
});

app.get('/facturacion/facturapi/facturas/:id/xml', authenticateToken, ensureFacturapiConfig, async (req, res) => {
  try {
    const respuesta = await facturapiBinaryRequest(`/invoices/${encodeURIComponent(req.params.id)}/xml`, {
      headers: {
        Accept: 'application/xml, text/xml, text/plain;q=0.9',
      },
    });

    res.status(respuesta.status);
    res.setHeader('Content-Type', respuesta.contentType);
    res.setHeader('Content-Length', respuesta.buffer.length);
    return res.send(respuesta.buffer);
  } catch (error) {
    return res.status(500).json({ error: error.message });
  }
});

// --- Agente IA con herramientas Firebase bajo demanda y prompt interno condicional ---

const _cacheMetaUsuarioIA = new Map();

function normalizarTextoIA(s) {
  return String(s || '')
    .toLowerCase()
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '')
    .trim();
}

function serializarFechaIA(v) {
  if (!v) return null;
  if (typeof v?.toDate === 'function') {
    try {
      return v.toDate().toISOString();
    } catch (_) {
      return null;
    }
  }
  if (v instanceof Date) return v.toISOString();
  if (typeof v === 'string') return v;
  return null;
}

function recortarTextoIA(v, max = 180) {
  const s = String(v || '').trim();
  if (s.length <= max) return s;
  return `${s.slice(0, max)}...`;
}

async function obtenerMetaUsuarioIA(uid) {
  const ahora = Date.now();
  const cached = _cacheMetaUsuarioIA.get(uid);
  if (cached && ahora - cached.ts < 60000) {
    return cached.data;
  }
  try {
    const snap = await db.collection('usuarios').doc(uid).get();
    const d = snap.exists ? snap.data() || {} : {};
    const data = {
      uid,
      nombre: d.nombre || 'Usuario',
      rol: String(d.rol || 'cliente').toLowerCase(),
      ciudad: d.ciudad || '',
      categoria: d.categoria || '',
    };
    _cacheMetaUsuarioIA.set(uid, { ts: ahora, data });
    return data;
  } catch (_) {
    return { uid, nombre: 'Usuario', rol: 'cliente', ciudad: '', categoria: '' };
  }
}

function construirPromptInternoCondicional({ metaUsuario, prompt, historial }) {
  const hoy = new Date().toISOString().slice(0, 10);
  const textoReciente = [
    ...(Array.isArray(historial) ? historial.slice(-3).map((m) => m?.content || '') : []),
    prompt,
  ].join(' ');
  const norm = normalizarTextoIA(textoReciente);

  const esTrabajador = metaUsuario.rol === 'trabajador';
  const partes = [
    `Eres Enigma, el asistente inteligente de Nexo. Hoy es ${hoy}.`,
    `Usuario actual: ${metaUsuario.nombre} (rol: ${metaUsuario.rol}${metaUsuario.ciudad ? `, ciudad: ${metaUsuario.ciudad}` : ''}${esTrabajador && metaUsuario.categoria ? `, oficio: ${metaUsuario.categoria}` : ''}).`,
    'Reglas base: responde siempre en español natural, breve y claro (optimizado para leerse en voz alta). Nunca inventes datos de usuarios, precios, citas, reseñas ni mensajes; si necesitas información real de la app, llama únicamente a la herramienta de Firebase adecuada. Cuando el usuario dé una orden o comando sobre la app (navegar a una pantalla, cambiar tema, buscar especialistas, abrir chat, escribir o enviar un mensaje en el chat, gestionar citas, cambiar disponibilidad, reservar, actualizar perfil o cerrar sesión), llama SIEMPRE a ejecutar_accion_app con la acción y parámetros adecuados antes de responder. Si la pregunta es general y no requiere datos ni acción, responde directo. Nunca muestres UIDs ni JSON técnico al usuario.',
  ];

  // Prompt interno condicional según el rol
  if (esTrabajador) {
    partes.push(
      'Contexto de rol Trabajador PRO: prioriza ayudar con solicitudes pendientes, agenda de servicios, clientes, portafolio, reputación y disponibilidad.'
    );
  } else {
    partes.push(
      'Contexto de rol Cliente: prioriza ayudar a encontrar y comparar especialistas, revisar reseñas/portafolio, dar seguimiento a citas y pagos.'
    );
  }

  // Prompt interno condicional según el tema detectado en el mensaje
  if (/(plomer|electri|carpint|pintor|cerraj|limpiez|jardin|mecanic|trabajador|especialista|profesional|mejor|resen|calific|tarifa|portafolio|categoria|oficio|buscar|recomiend)/.test(norm)) {
    partes.push(
      'Regla condicional (Especialistas): usa buscar_trabajadores o listar_categorias para encontrar opciones reales, y obtener_trabajador_detalle si preguntan por reseñas o portafolio de alguien específico. Destaca nombre, oficio, calificación y disponibilidad.'
    );
  }

  if (/(cita|reserv|agenda|calendario|servicio|pendient|confirmad|curso|completad|pago|pagad|urgente|hoy|manana|proxim|agendar|solicitud)/.test(norm)) {
    partes.push(
      'Regla condicional (Agenda/Citas): usa listar_mis_reservaciones para consultar las citas reales del usuario y resume estado, fecha, contraparte y estado de pago. ' +
      'Si el usuario (rol cliente) pide AGENDAR o hacer una SOLICITUD de cita desde aquí (ej. "agéndame una cita con Luis"): ' +
      '1) verifica si ya tienes trabajador (nombre o UID), fecha/hora (convierte fechas relativas usando la fecha de hoy) y detalle del servicio; ' +
      '2) si falta alguno de esos datos, pregúntalo brevemente antes de llamar a crear_reservacion_firebase; ' +
      '3) cuando ya los tengas (de este turno o del historial reciente), llama SIEMPRE a crear_reservacion_firebase para guardarla directo en Firebase (y no abras irAReserva con ejecutar_accion_app); ' +
      '4) si hay varios trabajadores con ese nombre, pide aclaración.'
    );
  }

  if (/(mand|envi|dile|avisa|mensaje|chat|conversacion|escrib|dijo|contesto|bandeja|habl)/.test(norm)) {
    partes.push(
      'Regla condicional (Mensajes): usa listar_mis_conversaciones o leer_mensajes_conversacion para consultar chats. ' +
      'Si el usuario quiere ENVIAR un mensaje desde aquí (ej. "mándale un mensaje a Luis"): ' +
      '1) si solo dijo el destinatario pero NO dijo qué escribirle, NO envíes nada aún; pregúntale brevemente qué mensaje quiere enviarle; ' +
      '2) cuando ya tengas destinatario (de este turno o del historial reciente) y contenido (ej. "dile que lo cito a las 5 en el centro"), llama SIEMPRE a enviar_mensaje_firebase con nombre_destinatario y el texto natural del mensaje; ' +
      '3) si hay varios contactos con ese nombre, pide aclaración; ' +
      '4) no llames a ejecutar_accion_app con enviarMensaje si ya lo enviaste por enviar_mensaje_firebase.'
    );
  }

  if (/(mi perfil|mis datos|mi cuenta|mi telefono|mi direccion|disponib|quien soy)/.test(norm)) {
    partes.push(
      'Regla condicional (Perfil): usa obtener_mi_perfil para consultar los datos exactos del usuario actual.'
    );
  }

  return partes.join('\n');
}

const HERRAMIENTAS_FIREBASE_IA = [
  {
    type: 'function',
    function: {
      name: 'obtener_mi_perfil',
      description: 'Obtiene los datos reales del perfil del usuario autenticado (nombre, rol, teléfono, ciudad, dirección, categoría, calificación, disponibilidad y biografía).',
      parameters: { type: 'object', properties: {} },
    },
  },
  {
    type: 'function',
    function: {
      name: 'buscar_trabajadores',
      description: 'Busca trabajadores/especialistas en Firebase por nombre, oficio/categoría o palabra clave. Devuelve una lista compacta ordenada por calificación.',
      parameters: {
        type: 'object',
        properties: {
          consulta: { type: 'string', description: 'Nombre del trabajador, oficio o palabra clave (opcional).' },
          categoria: { type: 'string', description: 'Categoría exacta o parcial, por ejemplo Plomería, Electricidad (opcional).' },
          solo_disponibles: { type: 'boolean', description: 'Si es true, filtra solo trabajadores disponibles.' },
          limite: { type: 'integer', description: 'Máximo de resultados (1 a 8, por defecto 5).' },
        },
      },
    },
  },
  {
    type: 'function',
    function: {
      name: 'obtener_trabajador_detalle',
      description: 'Obtiene el perfil detallado de un trabajador específico, incluyendo su portafolio de proyectos y sus reseñas/calificaciones recientes.',
      parameters: {
        type: 'object',
        properties: {
          nombre_o_uid: { type: 'string', description: 'Nombre o UID del trabajador a consultar.' },
        },
        required: ['nombre_o_uid'],
      },
    },
  },
  {
    type: 'function',
    function: {
      name: 'listar_mis_reservaciones',
      description: 'Lista las reservaciones/citas reales del usuario actual (como cliente o trabajador), con estado de trabajo, fecha, dirección, método de pago y si está pagado.',
      parameters: {
        type: 'object',
        properties: {
          estado: {
            type: 'string',
            description: 'Filtro opcional: pendiente, confirmado, en_curso, completado, cancelado o todos.',
          },
          limite: { type: 'integer', description: 'Máximo de citas a devolver (1 a 10, por defecto 8).' },
        },
      },
    },
  },
  {
    type: 'function',
    function: {
      name: 'listar_mis_conversaciones',
      description: 'Lista las conversaciones de chat recientes del usuario con su último mensaje y nombre del contacto.',
      parameters: {
        type: 'object',
        properties: {
          limite: { type: 'integer', description: 'Máximo de conversaciones (1 a 8, por defecto 6).' },
        },
      },
    },
  },
  {
    type: 'function',
    function: {
      name: 'leer_mensajes_conversacion',
      description: 'Lee los últimos mensajes dentro de una conversación específica del usuario, buscando por nombre del contacto o conversation_id.',
      parameters: {
        type: 'object',
        properties: {
          nombre_contacto: { type: 'string', description: 'Nombre del trabajador o cliente con quien es el chat.' },
          conversation_id: { type: 'string', description: 'ID de la conversación si se conoce.' },
          limite: { type: 'integer', description: 'Cantidad de mensajes recientes (1 a 12, por defecto 8).' },
        },
      },
    },
  },
  {
    type: 'function',
    function: {
      name: 'listar_categorias',
      description: 'Lista las categorías y subcategorías de servicios disponibles en Nexo.',
      parameters: { type: 'object', properties: {} },
    },
  },
  {
    type: 'function',
    function: {
      name: 'enviar_mensaje_firebase',
      description: 'Envía un mensaje de texto real directamente en Firebase al chat con un trabajador o cliente desde la terminal de Enigma. Si la conversación no existe, la crea automáticamente. Úsala solo cuando ya tengas tanto el destinatario como el texto del mensaje.',
      parameters: {
        type: 'object',
        properties: {
          nombre_destinatario: {
            type: 'string',
            description: 'Nombre del trabajador o cliente destinatario (ej. "Luis").',
          },
          destinatario_uid: {
            type: 'string',
            description: 'UID del destinatario si ya se conoce (opcional).',
          },
          conversation_id: {
            type: 'string',
            description: 'ID de conversación existente si ya se conoce (opcional).',
          },
          texto: {
            type: 'string',
            description: 'Texto natural exacto del mensaje a enviar en el chat.',
          },
        },
        required: ['texto'],
      },
    },
  },
  {
    type: 'function',
    function: {
      name: 'crear_reservacion_firebase',
      description: 'Crea una solicitud de agenda o reservación real directamente en Firebase para un cliente hacia un trabajador desde la terminal de Enigma. Úsala cuando ya tengas al trabajador, la fecha/hora y el detalle del servicio.',
      parameters: {
        type: 'object',
        properties: {
          nombre_trabajador: {
            type: 'string',
            description: 'Nombre del trabajador o especialista a reservar (ej. "Luis").',
          },
          trabajador_uid: {
            type: 'string',
            description: 'UID del trabajador si ya se conoce (opcional).',
          },
          fecha: {
            type: 'string',
            description: 'Fecha y hora solicitada en formato claro (ej. "2026-12-09 16:00").',
          },
          detalle: {
            type: 'string',
            description: 'Descripción breve del trabajo o servicio solicitado.',
          },
          direccion: {
            type: 'string',
            description: 'Dirección del servicio (opcional; si se omite se usa la del perfil del cliente).',
          },
          referencias: {
            type: 'string',
            description: 'Referencias de ubicación (opcional).',
          },
          telefono: {
            type: 'string',
            description: 'Teléfono de contacto (opcional; si se omite se usa el del perfil del cliente).',
          },
          urgencia: {
            type: 'string',
            enum: ['Normal', 'Urgente'],
            description: 'Nivel de urgencia (por defecto "Normal").',
          },
          metodo_pago: {
            type: 'string',
            description: 'Método de pago: "Efectivo", "Tarjeta" o "Transferencia" (por defecto "Efectivo").',
          },
        },
        required: ['fecha', 'detalle'],
      },
    },
  },
  {
    type: 'function',
    function: {
      name: 'ejecutar_accion_app',
      description: 'Ejecuta una acción o comando en la interfaz de la app Nexo (navegación, tema, búsqueda, chat, citas, disponibilidad, reserva, perfil o sesión). Úsala siempre que el usuario pida hacer algo en la app.',
      parameters: {
        type: 'object',
        properties: {
          action: {
            type: 'string',
            enum: [
              'irAInicio',
              'regresar',
              'irACalendario',
              'irAMensajes',
              'irAlPerfil',
              'irAConfiguracion',
              'irACuenta',
              'irAAcerca',
              'irAMetodosPago',
              'irAPortafolio',
              'irAReserva',
              'irAChat',
              'cambiarSeccion',
              'escribirEnChat',
              'enviarEnChat',
              'enviarMensaje',
              'cambiarTema',
              'cambiarDisponibilidad',
              'consultarCitas',
              'gestionarCita',
              'buscar',
              'actualizarPerfil',
              'cerrarSesion',
              'ayudaEnigma',
            ],
            description: 'Nombre exacto de la acción de la app a ejecutar.',
          },
          params: {
            type: 'object',
            description: 'Parámetros opcionales según la acción (ej. {"tema":"oscuro"}, {"query":"plomero"}, {"nombre":"Juan"}, {"mensaje":"Hola"}, {"disponible":true}, {"reservationId":"...","decision":"aceptar"}).',
          },
        },
        required: ['action'],
      },
    },
  },
];

async function ejecutarHerramientaFirebaseIA(nombre, args, ctx) {
  const { uid, rol } = ctx;
  const params = args && typeof args === 'object' ? args : {};

  switch (nombre) {
    case 'obtener_mi_perfil': {
      const snap = await db.collection('usuarios').doc(uid).get();
      if (!snap.exists) return { encontrado: false };
      const d = snap.data() || {};
      return {
        nombre: d.nombre || '',
        rol: d.rol || 'cliente',
        email: d.email || '',
        telefono: d.telefono || '',
        ciudad: d.ciudad || '',
        direccion: d.direccion || '',
        categoria: d.categoria || '',
        subcategoria: d.subcategoria || '',
        disponible: d.disponible !== false,
        calificacion: d.calificacion ?? null,
        numCalificaciones: d.numCalificaciones ?? 0,
        bio: recortarTextoIA(d.bio || d.descripcion || '', 200),
      };
    }

    case 'buscar_trabajadores': {
      const q = normalizarTextoIA(params.consulta || '');
      const cat = normalizarTextoIA(params.categoria || '');
      const soloDisp = params.solo_disponibles === true;
      const limite = Math.min(Math.max(Number(params.limite) || 5, 1), 8);

      const snap = await db.collection('usuarios').where('rol', '==', 'trabajador').limit(60).get();
      let lista = snap.docs.map((doc) => {
        const d = doc.data() || {};
        return {
          uid: doc.id,
          nombre: d.nombre || 'Especialista',
          categoria: d.categoria || '',
          subcategoria: d.subcategoria || '',
          ciudad: d.ciudad || '',
          calificacion: Number(d.calificacion ?? d.rating ?? 4.9),
          numCalificaciones: Number(d.numCalificaciones ?? 0),
          tarifaBase: d.tarifaBase ?? d.tarifa ?? null,
          disponible: d.disponible !== false,
          descripcion: recortarTextoIA(d.descripcion || d.bio || '', 120),
          numProyectos: Array.isArray(d.proyectos) ? d.proyectos.length : 0,
        };
      });

      if (soloDisp) {
        lista = lista.filter((w) => w.disponible);
      }
      if (cat) {
        lista = lista.filter(
          (w) =>
            normalizarTextoIA(w.categoria).includes(cat) ||
            normalizarTextoIA(w.subcategoria).includes(cat)
        );
      }
      if (q) {
        lista = lista.filter(
          (w) =>
            normalizarTextoIA(w.nombre).includes(q) ||
            normalizarTextoIA(w.categoria).includes(q) ||
            normalizarTextoIA(w.subcategoria).includes(q) ||
            normalizarTextoIA(w.descripcion).includes(q) ||
            normalizarTextoIA(w.ciudad).includes(q)
        );
      }

      lista.sort((a, b) => b.calificacion - a.calificacion);
      return {
        totalEncontrados: lista.length,
        trabajadores: lista.slice(0, limite).map(({ uid: _omit, ...rest }) => rest),
      };
    }

    case 'obtener_trabajador_detalle': {
      const target = normalizarTextoIA(params.nombre_o_uid || '');
      if (!target) return { error: 'Falta nombre_o_uid' };

      let docSnap = await db.collection('usuarios').doc(String(params.nombre_o_uid)).get();
      if (!docSnap.exists) {
        const allSnap = await db.collection('usuarios').where('rol', '==', 'trabajador').limit(60).get();
        docSnap = allSnap.docs.find((doc) =>
          normalizarTextoIA(doc.data()?.nombre || '').includes(target)
        );
      }
      if (!docSnap || !docSnap.exists) {
        return { encontrado: false, mensaje: 'No se encontró ese trabajador.' };
      }

      const d = docSnap.data() || {};
      const proyectos = Array.isArray(d.proyectos)
        ? d.proyectos.slice(0, 4).map((p) => ({
            titulo: p?.titulo || 'Proyecto',
            costoRango: p?.costoRango || '',
            descripcion: recortarTextoIA(p?.descripcion || '', 100),
          }))
        : [];

      const resenasSnap = await db
        .collection('usuarios')
        .doc(docSnap.id)
        .collection('resenas')
        .limit(5)
        .get();
      const resenas = resenasSnap.docs.map((r) => {
        const rd = r.data() || {};
        return {
          autor: rd.clienteNombre || rd.autorNombre || 'Cliente',
          estrellas: rd.estrellas ?? rd.calificacion ?? null,
          comentario: recortarTextoIA(rd.comentario || rd.texto || '', 140),
        };
      });

      return {
        encontrado: true,
        nombre: d.nombre || '',
        categoria: d.categoria || '',
        subcategoria: d.subcategoria || '',
        ciudad: d.ciudad || '',
        calificacion: d.calificacion ?? d.rating ?? 4.9,
        numCalificaciones: d.numCalificaciones ?? resenas.length,
        tarifaBase: d.tarifaBase ?? d.tarifa ?? null,
        disponible: d.disponible !== false,
        descripcion: recortarTextoIA(d.descripcion || d.bio || '', 220),
        proyectos,
        resenas,
      };
    }

    case 'listar_mis_reservaciones': {
      const campoRol = rol === 'trabajador' ? 'trabajadorUid' : 'clienteUid';
      const estadoFiltro = normalizarTextoIA(params.estado || 'todos');
      const limite = Math.min(Math.max(Number(params.limite) || 8, 1), 10);

      const snap = await db.collection('reservaciones').where(campoRol, '==', uid).limit(40).get();
      let citas = snap.docs.map((doc) => {
        const d = doc.data() || {};
        return {
          fecha: serializarFechaIA(d.fecha) || d.fecha || null,
          estadoTrabajo: d.estadoTrabajo || 'pendiente',
          pagado: d.pagado === true,
          metodoPago: d.metodoPago || d.pago || 'Efectivo',
          urgencia: d.urgencia || 'Normal',
          contraparte: rol === 'trabajador' ? (d.clienteNombre || 'Cliente') : (d.trabajadorNombre || 'Trabajador'),
          direccion: recortarTextoIA(d.direccion || '', 100),
          detalle: recortarTextoIA(d.detalle || '', 120),
        };
      });

      if (estadoFiltro && estadoFiltro !== 'todos') {
        citas = citas.filter((c) => normalizarTextoIA(c.estadoTrabajo) === estadoFiltro);
      }

      citas.sort((a, b) => String(b.fecha || '').localeCompare(String(a.fecha || '')));
      return {
        total: citas.length,
        citas: citas.slice(0, limite),
      };
    }

    case 'listar_mis_conversaciones': {
      const limite = Math.min(Math.max(Number(params.limite) || 6, 1), 8);
      const snap = await db
        .collection('conversaciones')
        .where('participantes', 'array-contains', uid)
        .limit(20)
        .get();

      const convs = snap.docs.map((doc) => {
        const d = doc.data() || {};
        const contraparte =
          rol === 'trabajador'
            ? (d.clienteNombre || 'Cliente')
            : (d.trabajadorNombre || 'Especialista');
        return {
          conversationId: doc.id,
          contacto: contraparte,
          ultimoMensaje: recortarTextoIA(d.ultimoMensaje || '', 120),
          updatedAt: serializarFechaIA(d.updatedAt),
        };
      });

      convs.sort((a, b) => String(b.updatedAt || '').localeCompare(String(a.updatedAt || '')));
      return {
        total: convs.length,
        conversaciones: convs.slice(0, limite),
      };
    }

    case 'leer_mensajes_conversacion': {
      const limite = Math.min(Math.max(Number(params.limite) || 8, 1), 12);
      let convId = String(params.conversation_id || '').trim();
      const nombreContacto = normalizarTextoIA(params.nombre_contacto || '');

      if (!convId && nombreContacto) {
        const snapConvs = await db
          .collection('conversaciones')
          .where('participantes', 'array-contains', uid)
          .limit(25)
          .get();
        const encontrada = snapConvs.docs.find((doc) => {
          const d = doc.data() || {};
          return (
            normalizarTextoIA(d.trabajadorNombre || '').includes(nombreContacto) ||
            normalizarTextoIA(d.clienteNombre || '').includes(nombreContacto)
          );
        });
        if (encontrada) convId = encontrada.id;
      }

      if (!convId) {
        return { encontrado: false, mensaje: 'No se encontró una conversación con ese contacto.' };
      }

      const convDoc = await db.collection('conversaciones').doc(convId).get();
      if (!convDoc.exists) return { encontrado: false };
      const convData = convDoc.data() || {};
      const participantes = Array.isArray(convData.participantes) ? convData.participantes : [];
      if (!participantes.includes(uid)) {
        return { error: 'Sin permiso para leer esta conversación.' };
      }

      const msgsSnap = await db
        .collection('conversaciones')
        .doc(convId)
        .collection('mensajes')
        .orderBy('createdAt', 'desc')
        .limit(limite)
        .get();

      const mensajes = msgsSnap.docs.reverse().map((m) => {
        const md = m.data() || {};
        return {
          emisor: md.senderUid === uid ? 'yo' : 'contacto',
          tipo: md.tipo || 'texto',
          texto: recortarTextoIA(md.texto || md.text || '', 180),
          fecha: serializarFechaIA(md.createdAt),
        };
      });

      return {
        contacto:
          rol === 'trabajador'
            ? (convData.clienteNombre || 'Cliente')
            : (convData.trabajadorNombre || 'Especialista'),
        mensajes,
      };
    }

    case 'listar_categorias': {
      const snap = await db.collection('categorias').limit(30).get();
      const categorias = snap.docs.map((doc) => {
        const d = doc.data() || {};
        return {
          nombre: d.nombre || doc.id,
          subcategorias: Array.isArray(d.subcategorias) ? d.subcategorias.slice(0, 8) : [],
        };
      });
      return { total: categorias.length, categorias };
    }

    case 'enviar_mensaje_firebase': {
      const textoMsg = String(params.texto || '').trim();
      if (!textoMsg) {
        return { enviado: false, error: 'Falta el texto del mensaje a enviar.' };
      }

      const rolYo = normalizeRol(rol);
      let convId = String(params.conversation_id || '').trim();
      let destUid = String(params.destinatario_uid || '').trim();
      const nombreObj = String(params.nombre_destinatario || '').trim();
      const nombreObjNorm = normalizarTextoIA(nombreObj);

      let convRef = null;
      let destinatarioNombre = '';

      if (convId) {
        convRef = db.collection('conversaciones').doc(convId);
        const convSnap = await convRef.get();
        if (!convSnap.exists) {
          return { enviado: false, error: 'No se encontró la conversación indicada.' };
        }
        const convData = convSnap.data() || {};
        if (!assertParticipant(convData, uid)) {
          return { enviado: false, error: 'No participas en esa conversación.' };
        }
        destinatarioNombre =
          rolYo === 'trabajador'
            ? (convData.clienteNombre || 'Cliente')
            : (convData.trabajadorNombre || 'Especialista');
      } else {
        if (!destUid && nombreObjNorm) {
          // 1) Buscar primero en conversaciones existentes del usuario
          const convsSnap = await db
            .collection('conversaciones')
            .where('participantes', 'array-contains', uid)
            .limit(50)
            .get();

          const convMatches = [];
          for (const doc of convsSnap.docs) {
            const d = doc.data() || {};
            const contraparte =
              rolYo === 'trabajador'
                ? (d.clienteNombre || '')
                : (d.trabajadorNombre || '');
            if (normalizarTextoIA(contraparte).includes(nombreObjNorm)) {
              convMatches.push({
                conversationId: doc.id,
                nombre: contraparte || 'Contacto',
              });
            }
          }

          if (convMatches.length === 1) {
            convId = convMatches[0].conversationId;
            convRef = db.collection('conversaciones').doc(convId);
            destinatarioNombre = convMatches[0].nombre;
          } else if (convMatches.length > 1) {
            return {
              enviado: false,
              ambiguo: true,
              opciones: convMatches.slice(0, 5).map((m) => m.nombre),
              mensaje: `Encontré varios chats que coinciden con "${nombreObj}": ${convMatches.slice(0, 5).map((m) => m.nombre).join(', ')}.`,
            };
          } else {
            // 2) Buscar en usuarios del rol contrario (cliente <-> trabajador)
            const rolBuscado = rolYo === 'cliente' ? 'trabajador' : 'cliente';
            const usersSnap = await db.collection('usuarios').limit(150).get();
            const userMatches = [];
            for (const doc of usersSnap.docs) {
              if (doc.id === uid) continue;
              const u = doc.data() || {};
              if (normalizeRol(u.rol) !== rolBuscado) continue;
              const nombreVis = nombreVisibleUsuario(u) || u.nombre || '';
              if (normalizarTextoIA(nombreVis).includes(nombreObjNorm)) {
                userMatches.push({ uid: doc.id, doc: u, nombre: nombreVis });
              }
            }

            if (userMatches.length === 0) {
              return {
                enviado: false,
                error: `No encontré ningún contacto llamado "${nombreObj}".`,
              };
            }
            if (userMatches.length > 1) {
              return {
                enviado: false,
                ambiguo: true,
                opciones: userMatches.slice(0, 5).map((u) => u.nombre),
                mensaje: `Encontré varios usuarios llamados "${nombreObj}": ${userMatches.slice(0, 5).map((u) => u.nombre).join(', ')}.`,
              };
            }
            destUid = userMatches[0].uid;
            destinatarioNombre = userMatches[0].nombre;
          }
        }

        if (!convRef) {
          if (!destUid) {
            return {
              enviado: false,
              error: 'Indica el nombre o ID del destinatario para enviar el mensaje.',
            };
          }

          const [yoSnap, otroSnap] = await Promise.all([
            db.collection('usuarios').doc(uid).get(),
            db.collection('usuarios').doc(destUid).get(),
          ]);
          if (!yoSnap.exists || !otroSnap.exists) {
            return { enviado: false, error: 'Usuario destino no encontrado.' };
          }

          const yoDoc = yoSnap.data() || {};
          const otroDoc = otroSnap.data() || {};
          const rolYoDoc = normalizeRol(yoDoc.rol);
          const rolOtroDoc = normalizeRol(otroDoc.rol);
          const okPair =
            (rolYoDoc === 'cliente' && rolOtroDoc === 'trabajador') ||
            (rolYoDoc === 'trabajador' && rolOtroDoc === 'cliente');
          if (!okPair) {
            return {
              enviado: false,
              error: 'Solo se permiten conversaciones entre cliente y trabajador.',
            };
          }

          convId = makeConversationId(uid, destUid);
          convRef = db.collection('conversaciones').doc(convId);
          const existente = await convRef.get();
          const clienteUid = rolYoDoc === 'cliente' ? uid : destUid;
          const trabajadorUid = rolYoDoc === 'trabajador' ? uid : destUid;
          const clienteDoc = rolYoDoc === 'cliente' ? yoDoc : otroDoc;
          const trabajadorDoc = rolYoDoc === 'trabajador' ? yoDoc : otroDoc;
          destinatarioNombre =
            destinatarioNombre || nombreVisibleUsuario(otroDoc) || 'Contacto';

          const payloadConv = {
            participantes: [uid, destUid],
            clienteUid,
            trabajadorUid,
            clienteNombre: nombreVisibleUsuario(clienteDoc),
            trabajadorNombre: nombreVisibleUsuario(trabajadorDoc),
            clienteFoto: clienteDoc.foto || '',
            trabajadorFoto: trabajadorDoc.foto || '',
            updatedAt: admin.firestore.FieldValue.serverTimestamp(),
          };
          if (!existente.exists) {
            payloadConv.creado = admin.firestore.FieldValue.serverTimestamp();
          }
          await convRef.set(payloadConv, { merge: true });
        }
      }

      const msgRef = await convRef.collection('mensajes').add({
        senderUid: uid,
        tipo: 'texto',
        texto: textoMsg,
        createdAt: admin.firestore.FieldValue.serverTimestamp(),
      });

      await convRef.update({
        ultimoMensaje: textoMsg,
        ultimoSenderUid: uid,
        updatedAt: admin.firestore.FieldValue.serverTimestamp(),
      });

      return {
        enviado: true,
        destinatario: destinatarioNombre,
        conversationId: convId,
        mensajeId: msgRef.id,
        texto: textoMsg,
      };
    }

    case 'crear_reservacion_firebase': {
      const yoDoc = await fetchUsuarioDoc(uid);
      if (!yoDoc) {
        return { creada: false, error: 'No se encontró tu perfil de usuario.' };
      }
      if (normalizeRol(yoDoc.rol) !== 'cliente') {
        return {
          creada: false,
          error: 'Solo una cuenta de cliente puede crear solicitudes de agenda.',
        };
      }

      const fecha = String(params.fecha || '').trim();
      const detalle = String(params.detalle || '').trim();
      if (!fecha || !detalle) {
        return {
          creada: false,
          error: 'Necesito la fecha/hora y el detalle del servicio para crear la solicitud.',
        };
      }

      let trabUid = String(params.trabajador_uid || '').trim();
      let trabDoc = null;
      const nombreTrab = String(params.nombre_trabajador || '').trim();
      const nombreTrabNorm = normalizarTextoIA(nombreTrab);

      if (trabUid) {
        if (trabUid === uid) {
          return { creada: false, error: 'No puedes reservarte a ti mismo.' };
        }
        trabDoc = await fetchUsuarioDoc(trabUid);
        if (!trabDoc || normalizeRol(trabDoc.rol) !== 'trabajador') {
          return { creada: false, error: 'El usuario indicado no es un trabajador válido.' };
        }
      } else if (nombreTrabNorm) {
        const usersSnap = await db.collection('usuarios').limit(150).get();
        const matches = [];
        for (const doc of usersSnap.docs) {
          if (doc.id === uid) continue;
          const u = doc.data() || {};
          if (normalizeRol(u.rol) !== 'trabajador') continue;
          const nombreVis = nombreVisibleUsuario(u) || u.nombre || '';
          if (normalizarTextoIA(nombreVis).includes(nombreTrabNorm)) {
            matches.push({
              uid: doc.id,
              doc: u,
              nombre: nombreVis,
              categoria: u.categoria || u.subcategoria || '',
            });
          }
        }

        if (matches.length === 0) {
          return {
            creada: false,
            error: `No encontré ningún trabajador llamado "${nombreTrab}".`,
          };
        }
        if (matches.length > 1) {
          return {
            creada: false,
            ambiguo: true,
            opciones: matches
              .slice(0, 5)
              .map((m) => (m.categoria ? `${m.nombre} (${m.categoria})` : m.nombre)),
            mensaje: `Encontré varios trabajadores llamados "${nombreTrab}": ${matches
              .slice(0, 5)
              .map((m) => (m.categoria ? `${m.nombre} (${m.categoria})` : m.nombre))
              .join(', ')}.`,
          };
        }

        trabUid = matches[0].uid;
        trabDoc = matches[0].doc;
      } else {
        return {
          creada: false,
          error: 'Indica el nombre o ID del trabajador para agendar la solicitud.',
        };
      }

      const direccion = String(params.direccion || yoDoc.direccion || yoDoc.ciudad || '').trim();
      const referencias = String(params.referencias || '').trim();
      const telefono = String(params.telefono || yoDoc.telefono || '').trim();
      const urgencia = String(params.urgencia || 'Normal').trim() || 'Normal';
      const metodoPago = String(params.metodo_pago || 'Efectivo').trim() || 'Efectivo';

      const payload = {
        clienteUid: uid,
        trabajadorUid: trabUid,
        clienteNombre: nombreVisibleUsuario(yoDoc),
        trabajadorNombre: nombreVisibleUsuario(trabDoc),
        fecha,
        direccion,
        referencias,
        telefono,
        detalle,
        urgencia,
        metodoPago,
        pago: metodoPago,
        estadoTrabajo: ESTADO_TRABAJO.PENDIENTE,
        pagado: false,
        pagadoEn: null,
        creado: admin.firestore.FieldValue.serverTimestamp(),
        actualizado: admin.firestore.FieldValue.serverTimestamp(),
      };

      const ref = await db.collection('reservaciones').add(payload);
      return {
        creada: true,
        reservacionId: ref.id,
        trabajador: payload.trabajadorNombre,
        fecha: payload.fecha,
        detalle: payload.detalle,
        direccion: payload.direccion,
        urgencia: payload.urgencia,
        metodoPago: payload.metodoPago,
        estadoTrabajo: payload.estadoTrabajo,
      };
    }

    default:
      return { error: `Herramienta desconocida: ${nombre}` };
  }
}

async function manejarSolicitudAgenteIA(req, res) {
  try {
    const endpoint = resolverUrlChatIA();
    if (!GEMINI_API_KEY) {
      return res.status(500).json({ error: 'Falta configurar GEMINI_API_KEY en las variables de entorno' });
    }
    if (!endpoint) {
      return res.status(500).json({ error: 'Falta configurar AI_API_URL en las variables de entorno' });
    }
    if (AI_MODELS.length === 0) {
      return res.status(500).json({ error: 'Falta configurar AI_MODELS en las variables de entorno' });
    }

    const prompt = typeof req.body?.prompt === 'string' ? req.body.prompt.trim() : '';
    if (!prompt) {
      return res.status(400).json({ error: 'El campo prompt es obligatorio' });
    }

    const uid = req.firebaseUid;
    const metaUsuario = await obtenerMetaUsuarioIA(uid);

    const systemPromptCondicional = construirPromptInternoCondicional({
      metaUsuario,
      prompt,
      historial: req.body?.historial,
    });

    const temperatureRaw = Number(req.body?.temperature);
    const temperature = Number.isFinite(temperatureRaw)
      ? Math.min(Math.max(temperatureRaw, 0), 2)
      : 0.2;

    const maxTokensRaw = Number(req.body?.maxOutputTokens ?? req.body?.maxTokens);
    const maxTokens = Number.isFinite(maxTokensRaw) && maxTokensRaw > 0
      ? Math.min(Math.round(maxTokensRaw), 4096)
      : 512;

    const baseMessages = [{ role: 'system', content: systemPromptCondicional }];

    if (Array.isArray(req.body?.historial)) {
      // Limitar a los últimos 8 mensajes para ahorrar tokens
      const recientes = req.body.historial.slice(-8);
      for (const item of recientes) {
        if (!item || typeof item !== 'object') continue;
        const role = item.role === 'assistant' ? 'assistant' : 'user';
        const content = typeof item.content === 'string' ? item.content.trim() : '';
        if (content) {
          baseMessages.push({ role, content: recortarTextoIA(content, 400) });
        }
      }
    }

    baseMessages.push({ role: 'user', content: prompt });

    const headers = {
      'Content-Type': 'application/json',
      Accept: 'application/json',
      Authorization: `Bearer ${GEMINI_API_KEY}`,
    };

    const ordenModelos = rotadorChatIA.obtenerOrdenIntentos();
    let ultimoError = { status: 502, error: 'Ningun modelo de IA respondio' };

    for (const modeloActual of ordenModelos) {
      const messages = baseMessages.map((m) => ({ ...m }));
      const toolsUsed = [];
      const commands = [];
      let usarTools = true;
      let decodedFinal = null;
      let contenidoFinal = '';
      let rotarSiguiente = false;

      for (let ronda = 0; ronda < 3; ronda++) {
        const bodyPayload = {
          model: modeloActual,
          messages,
          temperature,
          max_tokens: maxTokens,
        };
        if (usarTools) {
          bodyPayload.tools = HERRAMIENTAS_FIREBASE_IA;
          bodyPayload.tool_choice = 'auto';
        }

        const aiResponse = await globalThis.fetch(endpoint, {
          method: 'POST',
          headers,
          body: JSON.stringify(bodyPayload),
        });

        const responseText = await aiResponse.text();
        let decoded = null;
        try {
          decoded = responseText ? JSON.parse(responseText) : null;
        } catch (_) {}

        if (!aiResponse.ok) {
          const errorMsg =
            (typeof decoded?.error === 'string' && decoded.error) ||
            decoded?.error?.message ||
            decoded?.message ||
            responseText.trim() ||
            `Error HTTP ${aiResponse.status}`;

          // Si el proveedor/modelo rechaza tool calling, reintentar sin tools limpiamente
          if (usarTools && aiResponse.status === 400 && /tool|function/i.test(errorMsg)) {
            usarTools = false;
            continue;
          }

          if (
            aiResponse.status === 429 ||
            aiResponse.status === 404 ||
            aiResponse.status === 503 ||
            aiResponse.status >= 500
          ) {
            rotadorChatIA.marcarFallo(modeloActual, aiResponse.status);
            console.warn(
              `[IA Chat] Modelo ${modeloActual} devolvio ${aiResponse.status} (${errorMsg}). Rotando al siguiente...`
            );
            ultimoError = { status: aiResponse.status, error: errorMsg };
            rotarSiguiente = true;
            break;
          }

          return res.status(aiResponse.status).json({ error: errorMsg });
        }

        decodedFinal = decoded;
        const msg = decoded?.choices?.[0]?.message;
        const toolCalls = Array.isArray(msg?.tool_calls) ? msg.tool_calls : [];

        if (usarTools && toolCalls.length > 0 && ronda < 2) {
          messages.push({
            role: 'assistant',
            content: msg.content || null,
            tool_calls: toolCalls,
          });

          const resultados = await Promise.all(
            toolCalls.slice(0, 4).map(async (tc) => {
              const fnName = tc?.function?.name || '';
              let fnArgs = {};
              try {
                fnArgs = tc?.function?.arguments ? JSON.parse(tc.function.arguments) : {};
              } catch (_) {}

              toolsUsed.push(fnName);
              let resultado;
              if (fnName === 'ejecutar_accion_app') {
                const actionName = typeof fnArgs?.action === 'string' ? fnArgs.action.trim() : '';
                const actionParams =
                  fnArgs?.params && typeof fnArgs.params === 'object' && !Array.isArray(fnArgs.params)
                    ? fnArgs.params
                    : {};
                if (actionName) {
                  commands.push({ action: actionName, params: actionParams });
                  resultado = { ok: true, queued: true, action: actionName, params: actionParams };
                } else {
                  resultado = { ok: false, error: 'Falta action en ejecutar_accion_app' };
                }
              } else {
                try {
                  resultado = await ejecutarHerramientaFirebaseIA(fnName, fnArgs, metaUsuario);
                } catch (toolErr) {
                  resultado = { error: toolErr.message };
                }
              }

              let serialized = JSON.stringify(resultado);
              if (serialized.length > 3500) {
                serialized = `${serialized.slice(0, 3500)}..."}`;
              }

              return {
                role: 'tool',
                tool_call_id: tc.id,
                name: fnName,
                content: serialized,
              };
            })
          );

          messages.push(...resultados);
          continue;
        }

        contenidoFinal =
          msg?.content ??
          decoded?.choices?.[0]?.text ??
          decoded?.text ??
          decoded?.response ??
          '';
        break;
      }

      if (rotarSiguiente) {
        continue;
      }

      const textoLimpio = limpiarRespuestaIA(contenidoFinal);
      if (textoLimpio) {
        return res.json({
          text: textoLimpio,
          commands,
          model: decodedFinal?.model || modeloActual,
          toolsUsed,
        });
      }

      ultimoError = { status: 502, error: `El modelo ${modeloActual} devolvio una respuesta vacia` };
    }

    return res.status(ultimoError.status).json({ error: ultimoError.error });
  } catch (err) {
    console.error('ia/chat error', err);
    return res.status(500).json({ error: err.message });
  }
}

app.post('/ia/chat', authenticateToken, manejarSolicitudAgenteIA);
app.post('/laboratorio/vertex', authenticateToken, manejarSolicitudAgenteIA);

// --- Texto a Voz (Google AI Studio / Gemini TTS) ---
app.post('/ia/tts', authenticateToken, async (req, res) => {
  try {
    if (!GEMINI_API_KEY) {
      return res.status(500).json({ error: 'Falta configurar GEMINI_API_KEY en las variables de entorno' });
    }

    const texto = typeof req.body?.text === 'string' ? req.body.text.trim() : '';
    if (!texto) {
      return res.status(400).json({ error: 'El campo text es obligatorio' });
    }

    const voiceName =
      typeof req.body?.voice === 'string' && req.body.voice.trim()
        ? req.body.voice.trim()
        : GEMINI_TTS_VOICE;

    const solicitarAudioGemini = async (modeloTts, textoPlano) => {
      const url = `${GEMINI_API_BASE_URL}/models/${encodeURIComponent(modeloTts)}:generateContent?key=${encodeURIComponent(GEMINI_API_KEY)}`;
      const ttsResponse = await globalThis.fetch(url, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Accept: 'application/json',
        },
        body: JSON.stringify({
          contents: [
            {
              parts: [{ text: textoPlano }],
            },
          ],
          generationConfig: {
            responseModalities: ['AUDIO'],
            speechConfig: {
              voiceConfig: {
                prebuiltVoiceConfig: {
                  voiceName,
                },
              },
            },
          },
        }),
      });

      const responseText = await ttsResponse.text();
      let decoded = null;
      try {
        decoded = responseText ? JSON.parse(responseText) : null;
      } catch (_) {}

      if (!ttsResponse.ok) {
        const errorMsg =
          decoded?.error?.message ||
          (typeof decoded?.error === 'string' && decoded.error) ||
          responseText.trim() ||
          `Error HTTP ${ttsResponse.status}`;
        return { ok: false, status: ttsResponse.status, error: errorMsg, audioPart: null };
      }

      const parts = decoded?.candidates?.[0]?.content?.parts || [];
      const audioPart = parts.find((p) => p?.inlineData?.data) || null;
      return { ok: true, status: ttsResponse.status, error: null, audioPart };
    };

    const ordenModelos = rotadorTtsIA.obtenerOrdenIntentos();
    let ultimoError = { status: 502, error: 'Ningun modelo TTS devolvio audio' };

    for (const modeloActual of ordenModelos) {
      const intento = await solicitarAudioGemini(modeloActual, texto);

      if (intento.ok && intento.audioPart) {
        const audioPart = intento.audioPart;
        const rawBase64 = audioPart.inlineData.data;
        const rawMime = String(audioPart.inlineData.mimeType || 'audio/L16;codec=pcm;rate=24000');

        let finalBuffer = Buffer.from(rawBase64, 'base64');
        let finalMime = rawMime;

        // Convertir PCM crudo (audio/L16) a WAV estandar reproducible en Web, Android e iOS
        if (rawMime.toLowerCase().includes('l16') || rawMime.toLowerCase().includes('pcm')) {
          const rateMatch = rawMime.match(/rate=(\d+)/i);
          const sampleRate = rateMatch ? Number(rateMatch[1]) : 24000;
          finalBuffer = envolverPcmEnWav(finalBuffer, Number.isFinite(sampleRate) ? sampleRate : 24000);
          finalMime = 'audio/wav';
        }

        return res.json({
          audioBase64: finalBuffer.toString('base64'),
          mimeType: finalMime,
          model: modeloActual,
          voice: voiceName,
        });
      }

      const statusFallo = intento.status || 502;
      const errorFallo = intento.error || 'Gemini TTS no devolvio datos de audio';
      rotadorTtsIA.marcarFallo(modeloActual, statusFallo);
      console.warn(
        `[IA TTS] Modelo ${modeloActual} fallo (${statusFallo}: ${errorFallo}). Rotando al siguiente...`
      );
      ultimoError = { status: statusFallo, error: errorFallo };
    }

    return res.status(ultimoError.status).json({ error: ultimoError.error });
  } catch (err) {
    console.error('ia/tts error', err);
    return res.status(500).json({ error: err.message });
  }
});

// --- Rutas Backblaze B2 ---

// Subir archivo
app.post('/storage/upload', upload.single('file'), async (req, res) => {
  if (!req.file) return res.status(400).json({ error: 'No se recibio archivo' });
  const key = `${Date.now()}-${req.file.originalname}`;
  console.log('Upload request start:', {
    name: req.file.originalname,
    size: req.file.size,
    fieldname: req.file.fieldname,
  });
  try {
    console.log('Uploading to b2', key);
    await s3.send(new PutObjectCommand({
      Bucket: B2_BUCKET,
      Key: key,
      Body: req.file.buffer,
      ContentType: req.file.mimetype,
    }));

    const url = `${B2_PUBLIC_BASE_URL}/${key}`;
    const docRef = await db.collection('laboratorio_uploads').add({
      key,
      url,
      originalName: req.file.originalname,
      createdAt: admin.firestore.FieldValue.serverTimestamp(),
    });

    console.log('Upload saved to Firestore', {
      id: docRef.id,
      url,
      bucket: B2_BUCKET,
      key,
    });
    console.log('Upload response ready', {
      docId: docRef.id,
      status: 'success',
    });
    res.json({ key, url, docId: docRef.id });
  } catch (err) {
    console.error('Upload failed', err);
    res.status(500).json({ error: err.message });
  }
});

// Listar archivos del bucket
app.get('/storage', async (req, res) => {
  try {
    const data = await s3.send(new ListObjectsV2Command({ Bucket: B2_BUCKET }));
    const files = (data.Contents || []).map(f => ({ key: f.Key, size: f.Size, modified: f.LastModified }));
    res.json(files);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// URL firmada para descargar un archivo (expira en 1 hora)
app.get('/storage/url/:key', async (req, res) => {
  try {
    const url = await getSignedUrl(
      s3,
      new GetObjectCommand({ Bucket: B2_BUCKET, Key: req.params.key }),
      { expiresIn: 3600 }
    );
    res.json({ url });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Eliminar archivo
app.delete('/storage/:key', async (req, res) => {
  try {
    await s3.send(new DeleteObjectCommand({ Bucket: B2_BUCKET, Key: req.params.key }));
    res.json({ message: 'Archivo eliminado' });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => {
  console.log(`Puerto: ${PORT}`);
});
