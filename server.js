/**
 * Sistema de Tiendas v9 — Backend (server.js)
 * Mejoras: cola de escritura, validación estricta, manejo de errores,
 * logs informativos, protección contra corrupción de datos.
 */

'use strict';

const http = require('http');
const fs   = require('fs');
const path = require('path');

const PORT    = process.env.PORT || 3000;
const DB_FILE = path.join(__dirname, 'database.json');

// ─── Estructura inicial válida de la base de datos ──────────────────────────
const EMPTY_DB = { sales: [], products: {}, cierres: [], gastos: [], stores: [], bodega: [], storePhotos: {}, appLogo: null, appName: 'Sinaí Tiendas', adminPin: '0000' };

function initDatabase() {
  if (!fs.existsSync(DB_FILE)) {
    fs.writeFileSync(DB_FILE, JSON.stringify(EMPTY_DB, null, 2), 'utf8');
    console.log('[DB] Base de datos creada en:', DB_FILE);
  } else {
    // Verificar integridad básica al arrancar
    try {
      const raw = fs.readFileSync(DB_FILE, 'utf8');
      JSON.parse(raw);
      console.log('[DB] Base de datos cargada correctamente.');
    } catch (e) {
      console.error('[DB] ¡ALERTA! Base de datos corrupta. Creando backup y reiniciando...');
      fs.copyFileSync(DB_FILE, DB_FILE + '.bak_' + Date.now());
      fs.writeFileSync(DB_FILE, JSON.stringify(EMPTY_DB, null, 2), 'utf8');
    }
  }
}

initDatabase();

// ─── Cola de escritura: serializa todas las escrituras al disco ──────────────
// Previene colisiones de datos en peticiones concurrentes de múltiples tiendas.
let writeQueue = Promise.resolve();

function enqueueWrite(fn) {
  writeQueue = writeQueue.then(fn).catch(err => {
    console.error('[QUEUE] Error en la cola de escritura:', err.message);
  });
  return writeQueue;
}

// ─── Helpers de lectura y escritura seguros ──────────────────────────────────
function readDB() {
  const raw = fs.readFileSync(DB_FILE, 'utf8');
  return JSON.parse(raw);
}

function writeDB(data) {
  // Escribir en un archivo temporal y hacer rename atómico para evitar corrupción
  const tmp = DB_FILE + '.tmp';
  fs.writeFileSync(tmp, JSON.stringify(data, null, 2), 'utf8');
  fs.renameSync(tmp, DB_FILE);
}

// ─── Validación estricta del payload entrante ────────────────────────────────
const MAX_STRING_LEN = 500;
const MAX_PAYLOAD_BYTES = 10 * 1024 * 1024; // 10 MB

function sanitizeString(val, fallback = '') {
  if (typeof val !== 'string') return fallback;
  return val.slice(0, MAX_STRING_LEN).replace(/[<>]/g, '');
}

function isValidItem(item) {
  return item && typeof item === 'object' && typeof item.id === 'string' && item.id.length > 0;
}

function validateAndSanitizePayload(raw) {
  const errors = [];

  if (raw.sales !== undefined) {
    if (!Array.isArray(raw.sales)) { errors.push('sales debe ser un arreglo'); }
    else {
      raw.sales = raw.sales.filter(s => {
        if (!isValidItem(s)) return false;
        s.id      = sanitizeString(s.id);
        s.storeId = sanitizeString(s.storeId);
        s.date    = sanitizeString(s.date);
        s.total   = typeof s.total === 'number' ? s.total : parseFloat(s.total) || 0;
        s.items   = Array.isArray(s.items) ? s.items.map(x => ({
          id:       sanitizeString(x.id || ''),
          name:     sanitizeString(x.name || 'Producto'),
          price:    typeof x.price === 'number' ? x.price : parseFloat(x.price) || 0,
          qty:      typeof x.qty   === 'number' ? Math.abs(Math.round(x.qty)) : 1,
          priceIdx: typeof x.priceIdx === 'number' ? x.priceIdx : 0,
        })) : [];
        return true;
      });
    }
  }

  if (raw.gastos !== undefined) {
    if (!Array.isArray(raw.gastos)) { errors.push('gastos debe ser un arreglo'); }
    else {
      raw.gastos = raw.gastos.filter(g => {
        if (!isValidItem(g)) return false;
        g.id      = sanitizeString(g.id);
        g.storeId = sanitizeString(g.storeId);
        g.concept = sanitizeString(g.concept || 'Gasto');
        g.monto   = typeof g.monto === 'number' ? g.monto : parseFloat(g.monto) || 0;
        g.date    = sanitizeString(g.date);
        return true;
      });
    }
  }

  if (raw.cierres !== undefined) {
    if (!Array.isArray(raw.cierres)) { errors.push('cierres debe ser un arreglo'); }
    else {
      raw.cierres = raw.cierres.filter(c => {
        if (!isValidItem(c)) return false;
        c.id          = sanitizeString(c.id);
        c.storeId     = sanitizeString(c.storeId || '');
        c.storeName   = sanitizeString(c.storeName || '');
        c.totalVentas = typeof c.totalVentas === 'number' ? c.totalVentas : parseFloat(c.totalVentas) || 0;
        c.totalGastos = typeof c.totalGastos === 'number' ? c.totalGastos : parseFloat(c.totalGastos) || 0;
        c.efectivoNeto= typeof c.efectivoNeto=== 'number' ? c.efectivoNeto: parseFloat(c.efectivoNeto)||0;
        c.date        = sanitizeString(c.date);
        return true;
      });
    }
  }

  if (raw.stores !== undefined) {
    if (!Array.isArray(raw.stores)) { errors.push('stores debe ser un arreglo'); }
    else {
      raw.stores = raw.stores.filter(s => {
        if (!isValidItem(s)) return false;
        s.id   = sanitizeString(s.id);
        s.name = sanitizeString(s.name || 'Tienda');
        s.city = sanitizeString(s.city || '');
        s.pin  = typeof s.pin === 'string' ? s.pin.slice(0, 10) : '0000';
        return true;
      });
    }
  }

  if (raw.bodega !== undefined) {
    if (!Array.isArray(raw.bodega)) { errors.push('bodega debe ser un arreglo'); }
    else {
      raw.bodega = raw.bodega.filter(p => {
        if (!isValidItem(p)) return false;
        p.id      = sanitizeString(p.id);
        p.storeId = sanitizeString(p.storeId);
        p.name    = sanitizeString(p.name || 'Paca');
        p.costo   = typeof p.costo === 'number' ? p.costo : parseFloat(p.costo) || 0;
        p.status  = ['Asignada', 'Abierta'].includes(p.status) ? p.status : 'Asignada';
        p.date    = sanitizeString(p.date);
        return true;
      });
    }
  }

  if (raw.products !== undefined && (typeof raw.products !== 'object' || Array.isArray(raw.products))) {
    errors.push('products debe ser un objeto clave→arreglo');
    delete raw.products;
  }

  if (raw.appName !== undefined)  raw.appName  = sanitizeString(raw.appName, EMPTY_DB.appName);
  if (raw.adminPin !== undefined) raw.adminPin = typeof raw.adminPin === 'string' ? raw.adminPin.slice(0,10) : EMPTY_DB.adminPin;

  return { data: raw, errors };
}

// ─── Fusión inteligente de arreglos por ID ───────────────────────────────────
function mergeArrayById(current, incoming) {
  if (!Array.isArray(incoming)) return current;
  const map = new Map(current.map(item => [item.id, item]));
  incoming.forEach(item => { if (item && item.id) map.set(item.id, item); });
  return Array.from(map.values());
}

// ─── Respuestas JSON helpers ─────────────────────────────────────────────────
function jsonOk(res, payload) {
  res.writeHead(200, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify(payload));
}

function jsonError(res, code, message) {
  console.error(`[API ${code}] ${message}`);
  res.writeHead(code, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({ error: message }));
}

// ─── Tipos MIME para archivos estáticos ─────────────────────────────────────
const MIME_TYPES = {
  '.html': 'text/html',
  '.js':   'text/javascript',
  '.css':  'text/css',
  '.json': 'application/json',
  '.png':  'image/png',
  '.jpg':  'image/jpeg',
  '.svg':  'image/svg+xml',
  '.ico':  'image/x-icon',
  '.woff2':'font/woff2',
};

// ─── Servidor HTTP ───────────────────────────────────────────────────────────
const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

  if (req.method === 'OPTIONS') { res.writeHead(204); res.end(); return; }

  const url = req.url.split('?')[0]; // ignorar query strings

  // ── GET /api/data ──────────────────────────────────────────────────────────
  if (url === '/api/data' && req.method === 'GET') {
    try {
      const data = readDB();
      console.log(`[API GET] Datos enviados correctamente. (ventas: ${data.sales.length})`);
      jsonOk(res, data);
    } catch (err) {
      jsonError(res, 500, 'Error al leer la base de datos: ' + err.message);
    }
    return;
  }

  // ── POST /api/data ─────────────────────────────────────────────────────────
  if (url === '/api/data' && req.method === 'POST') {
    let body = '';
    let bodySize = 0;

    req.on('data', chunk => {
      bodySize += chunk.length;
      if (bodySize > MAX_PAYLOAD_BYTES) {
        req.destroy();
        jsonError(res, 413, 'Payload demasiado grande. Límite: 10 MB.');
        return;
      }
      body += chunk.toString();
    });

    req.on('end', () => {
      // Parsear JSON de entrada
      let incoming;
      try {
        incoming = JSON.parse(body);
      } catch (e) {
        return jsonError(res, 400, 'JSON malformado o corrupto en el cuerpo de la petición.');
      }

      if (typeof incoming !== 'object' || Array.isArray(incoming) || incoming === null) {
        return jsonError(res, 400, 'El cuerpo de la petición debe ser un objeto JSON.');
      }

      // Encolar escritura para serializar accesos concurrentes
      enqueueWrite(() => {
        try {
          // Validar y sanitizar payload entrante
          const { data: sanitized, errors } = validateAndSanitizePayload(incoming);
          if (errors.length > 0) {
            console.warn('[VALIDACIÓN] Advertencias:', errors.join(' | '));
          }

          // Leer estado actual del disco
          const current = readDB();

          // Fusión inteligente: nunca borrar, siempre unir por ID
          current.sales   = mergeArrayById(current.sales,   sanitized.sales);
          current.gastos  = mergeArrayById(current.gastos,  sanitized.gastos);
          current.cierres = mergeArrayById(current.cierres, sanitized.cierres);

          if (Array.isArray(sanitized.stores))  current.stores  = sanitized.stores;
          if (Array.isArray(sanitized.bodega))  current.bodega  = sanitized.bodega;
          if (sanitized.products && typeof sanitized.products === 'object') current.products = sanitized.products;
          if (sanitized.storePhotos && typeof sanitized.storePhotos === 'object') current.storePhotos = sanitized.storePhotos;
          if (sanitized.appName)   current.appName   = sanitized.appName;
          if (sanitized.adminPin)  current.adminPin  = sanitized.adminPin;
          if (sanitized.appLogo !== undefined)  current.appLogo = sanitized.appLogo;

          // Escritura atómica al disco (tmp → rename)
          writeDB(current);

          console.log(`[API POST] DB actualizada. ventas: ${current.sales.length} | gastos: ${current.gastos.length} | productos: ${Object.keys(current.products).length} tiendas`);
          jsonOk(res, { status: 'success', message: 'Base de datos sincronizada correctamente.' });
        } catch (err) {
          console.error('[API POST] Error de escritura:', err);
          jsonError(res, 500, 'Error interno al guardar los datos: ' + err.message);
        }
      });
    });

    req.on('error', err => {
      console.error('[API POST] Error en stream de request:', err.message);
      jsonError(res, 400, 'Error en la recepción de datos.');
    });

    return;
  }

  // ── Archivos estáticos ─────────────────────────────────────────────────────
  let filePath = path.join(__dirname, 'public', url === '/' ? 'index.html' : url);

  // Prevenir path traversal
  const publicDir = path.resolve(path.join(__dirname, 'public'));
  const resolvedPath = path.resolve(filePath);
  if (!resolvedPath.startsWith(publicDir)) {
    jsonError(res, 403, 'Acceso denegado.');
    return;
  }

  const ext = path.extname(filePath).toLowerCase();
  const contentType = MIME_TYPES[ext] || 'application/octet-stream';

  fs.readFile(filePath, (err, content) => {
    if (err) {
      if (err.code === 'ENOENT') {
        res.writeHead(404, { 'Content-Type': 'text/plain' });
        res.end('404 — Archivo no encontrado');
      } else {
        res.writeHead(500, { 'Content-Type': 'text/plain' });
        res.end('500 — Error interno del servidor');
      }
    } else {
      res.writeHead(200, { 'Content-Type': contentType });
      res.end(content);
    }
  });
});

server.on('error', err => {
  console.error('[SERVER] Error crítico en el servidor:', err.message);
});

server.listen(PORT, () => {
  console.log(`\n🏪 Sistema de Tiendas v9 corriendo en http://localhost:${PORT}`);
  console.log(`   Base de datos: ${DB_FILE}`);
  console.log(`   Entorno: ${process.env.NODE_ENV || 'development'}\n`);
});
