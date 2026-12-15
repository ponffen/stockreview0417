/**
 * Dynamics image helpers, backed by Aliyun OSS (private bucket).
 *
 * Exported signatures are kept stable so the callers in db.js /
 * community-posts-db.js / dynamics-feed.js / dynamics-card-build.js /
 * dynamics-api.js need no changes.
 *
 * Storage model
 * -------------
 * - Object key: `dynamics/{userId}/{uuid}.{ext}`
 * - DB stores a normalized private OSS URL (`https://{bucket}.{endpoint}/{key}`);
 *   private objects are never read directly by the browser, the client always
 *   goes through the proxy endpoint `/api/dynamics/images/view?path={key}`.
 * - Legacy Vercel Blob URLs (blob.vercel-storage.com) are still recognised so
 *   pre-migration rows resolve to their object keys; after the old objects are
 *   migrated into OSS the stored URLs are rewritten to OSS keys.
 */

const OSS = require("ali-oss");
const { randomUUID } = require("crypto");

const MAX_IMAGE_BYTES = 5 * 1024 * 1024;
const ALLOWED_MIME = new Set(["image/jpeg", "image/png", "image/webp"]);
const EXT_BY_MIME = {
  "image/jpeg": "jpg",
  "image/png": "png",
  "image/webp": "webp",
};
const KEY_PREFIX = "dynamics/";

function env(key) {
  return String(process.env[key] || "").trim();
}

function getOssConfig() {
  return {
    accessKeyId: env("OSS_ACCESS_KEY_ID"),
    accessKeySecret: env("OSS_ACCESS_KEY_SECRET"),
    bucket: env("OSS_BUCKET"),
    endpoint: env("OSS_ENDPOINT") || "oss-cn-hangzhou-internal.aliyuncs.com",
    region: env("OSS_REGION") || "cn-hangzhou",
  };
}

function isOssConfigured() {
  const c = getOssConfig();
  return Boolean(c.accessKeyId && c.accessKeySecret && c.bucket);
}

function assertOssConfigured() {
  if (!isOssConfigured()) {
    const err = new Error("OSS 图片服务未配置");
    err.code = "BLOB_NOT_CONFIGURED";
    throw err;
  }
}

let _client = null;
function getOssClient() {
  if (!isOssConfigured()) {
    assertOssConfigured();
  }
  if (_client) {
    return _client;
  }
  const c = getOssConfig();
  _client = new OSS({
    region: c.region,
    accessKeyId: c.accessKeyId,
    accessKeySecret: c.accessKeySecret,
    bucket: c.bucket,
    endpoint: c.endpoint,
    secure: true,
  });
  return _client;
}

function parseImageUrlsField(raw) {
  if (raw == null || raw === "") {
    return [];
  }
  if (Array.isArray(raw)) {
    return raw.map((u) => String(u || "").trim()).filter(Boolean).slice(0, 9);
  }
  try {
    const parsed = JSON.parse(String(raw));
    if (!Array.isArray(parsed)) {
      return [];
    }
    return parsed.map((u) => String(u || "").trim()).filter(Boolean).slice(0, 9);
  } catch {
    return [];
  }
}

function serializeImageUrls(urls) {
  const list = normalizeStoredImageUrls(urls);
  return JSON.stringify(list);
}

function isOldBlobUrl(url) {
  return String(url || "").includes("blob.vercel-storage.com");
}

function isOssUrl(url) {
  const u = String(url || "");
  return /oss-cn-|\.aliyuncs\.com\//.test(u) && u.includes("aliyuncs.com");
}

/** Kept for backwards compatibility: true for any managed-store object URL. */
function isBlobUrl(url) {
  return isOldBlobUrl(url) || isOssUrl(url);
}

function extractPathnameFromBlobUrl(url) {
  try {
    const u = new URL(String(url || "").trim());
    return decodeURIComponent(u.pathname.replace(/^\/+/, ""));
  } catch {
    return "";
  }
}

function parseClientImageViewUrl(url) {
  const raw = String(url || "").trim();
  if (!raw) {
    return null;
  }
  try {
    const parsed = raw.startsWith("/") ? new URL(raw, "http://local") : new URL(raw);
    const path = parsed.pathname.replace(/\/+$/, "");
    if (!path.endsWith("/api/dynamics/images/view")) {
      return null;
    }
    const blobPath = parsed.searchParams.get("path");
    if (blobPath) {
      return { pathname: blobPath.replace(/^\/+/, "") };
    }
    const encoded = parsed.searchParams.get("u");
    if (encoded) {
      const blobUrl = Buffer.from(encoded, "base64url").toString("utf8");
      return { blobUrl };
    }
  } catch {
    return null;
  }
  return null;
}

/** Resolve the object key (`dynamics/...`) from any stored/client/legacy form. */
function extractKeyFromStored(url) {
  const u = String(url || "").trim();
  if (!u) {
    return "";
  }
  const view = parseClientImageViewUrl(u);
  if (view) {
    if (view.pathname) {
      return view.pathname.replace(/^\/+/, "");
    }
    if (view.blobUrl) {
      return extractPathnameFromBlobUrl(view.blobUrl);
    }
  }
  if (isOssUrl(u) || isOldBlobUrl(u)) {
    return extractPathnameFromBlobUrl(u);
  }
  if (u.startsWith(KEY_PREFIX)) {
    return u.replace(/^\/+/, "");
  }
  return "";
}

function ossPrivateUrl(key) {
  const c = getOssConfig();
  const ep = c.endpoint.replace(/^https?:\/\//, "").replace(/\/+$/, "");
  return `https://${c.bucket}.${ep}/${key}`;
}

function normalizeStoredImageUrl(url) {
  const u = String(url || "").trim();
  if (!u) {
    return "";
  }
  const key = extractKeyFromStored(u);
  if (key && key.startsWith(KEY_PREFIX)) {
    return ossPrivateUrl(key);
  }
  return u;
}

function normalizeStoredImageUrls(urls) {
  return parseImageUrlsField(urls).map(normalizeStoredImageUrl).filter(Boolean).slice(0, 9);
}

function toClientImageUrl(storedUrl) {
  const url = normalizeStoredImageUrl(storedUrl);
  if (!url) {
    return "";
  }
  const key = extractKeyFromStored(url);
  if (!key || !key.startsWith(KEY_PREFIX)) {
    return url;
  }
  return `/api/dynamics/images/view?path=${encodeURIComponent(key)}`;
}

function toClientImageUrls(urls) {
  return parseImageUrlsField(urls).map(toClientImageUrl).filter(Boolean);
}

async function uploadDynamicsImage(userId, buffer, contentType) {
  assertOssConfigured();
  const mime = String(contentType || "").split(";")[0].trim().toLowerCase();
  if (!ALLOWED_MIME.has(mime)) {
    throw new Error("仅支持 jpg / png / webp 图片");
  }
  const buf = Buffer.isBuffer(buffer) ? buffer : Buffer.from(buffer);
  if (!buf.length || buf.length > MAX_IMAGE_BYTES) {
    throw new Error("图片大小不能超过 5MB");
  }
  const uid = String(userId || "").trim() || "anon";
  const ext = EXT_BY_MIME[mime] || "jpg";
  const key = `${KEY_PREFIX}${uid}/${randomUUID()}.${ext}`;
  await getOssClient().put(key, buf, { mime });
  const storageUrl = ossPrivateUrl(key);
  return {
    url: toClientImageUrl(storageUrl),
    storageUrl,
  };
}

function isExpressResponse(res) {
  return typeof res.set === "function" && typeof res.send === "function";
}

async function streamDynamicsImage(req, res) {
  assertOssConfigured();
  const query = req.query || {};
  const pathParam = query.path != null ? String(query.path).trim().replace(/^\/+/, "") : "";
  const encoded = query.u != null ? String(query.u).trim() : "";
  const sendJson = (status, payload) => {
    if (isExpressResponse(res) && typeof res.json === "function") {
      res.status(status).json(payload);
      return;
    }
    res.statusCode = status;
    res.setHeader("Content-Type", "application/json; charset=utf-8");
    res.end(JSON.stringify(payload));
  };

  let getArg = "";
  if (pathParam) {
    getArg = pathParam;
  } else if (encoded) {
    try {
      getArg = Buffer.from(encoded, "base64url").toString("utf8");
    } catch {
      getArg = "";
    }
  }
  const key = extractKeyFromStored(getArg);
  if (!key) {
    sendJson(400, { ok: false, error: "invalid image path" });
    return;
  }
  if (!key.startsWith(KEY_PREFIX)) {
    sendJson(403, { ok: false, error: "forbidden" });
    return;
  }

  let object;
  try {
    object = await getOssClient().get(key);
  } catch (error) {
    const status = error && error.status === 404 ? 404 : 500;
    sendJson(status, { ok: false, error: error?.message || "image fetch failed" });
    return;
  }

  let body = object && object.content;
  if (!body) {
    sendJson(404, { ok: false, error: "not found" });
    return;
  }
  body = Buffer.isBuffer(body) ? body : Buffer.from(body);
  if (!body.length) {
    sendJson(404, { ok: false, error: "not found" });
    return;
  }

  const headers = (object && object.res && object.res.headers) || {};
  const contentType = headers["content-type"] || "application/octet-stream";
  const etag = headers["etag"];

  if (isExpressResponse(res)) {
    res.set("Cache-Control", "public, max-age=31536000, immutable");
    if (etag) {
      res.set("ETag", etag);
    }
    res.type(contentType).send(body);
    return;
  }
  res.statusCode = 200;
  res.setHeader("Content-Type", contentType);
  res.setHeader("Cache-Control", "public, max-age=31536000, immutable");
  if (etag) {
    res.setHeader("ETag", etag);
  }
  res.end(body);
}

async function deleteBlobUrls(urls) {
  if (!isOssConfigured()) {
    return;
  }
  const list = normalizeStoredImageUrls(urls);
  await Promise.all(
    list.map(async (url) => {
      const key = extractKeyFromStored(url);
      if (!key || !key.startsWith(KEY_PREFIX)) {
        return;
      }
      try {
        await getOssClient().delete(key);
      } catch {
        // ignore missing objects
      }
    }),
  );
}

function diffRemovedImageUrls(before, after) {
  const prev = new Set(normalizeStoredImageUrls(before));
  const next = new Set(normalizeStoredImageUrls(after));
  return [...prev].filter((u) => !next.has(u));
}

module.exports = {
  MAX_IMAGE_BYTES,
  ALLOWED_MIME,
  parseImageUrlsField,
  serializeImageUrls,
  normalizeStoredImageUrl,
  normalizeStoredImageUrls,
  toClientImageUrl,
  toClientImageUrls,
  uploadDynamicsImage,
  streamDynamicsImage,
  deleteBlobUrls,
  diffRemovedImageUrls,
  isBlobConfigured: () => isOssConfigured(),
  getBlobStoreAccess: () => "private",
};
