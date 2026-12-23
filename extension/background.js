const HOST_NAME = "com.dart.host";
const MENU_DOWNLOAD_LINK = "dart-download-link";
const MENU_DOWNLOAD_YTDL = "dart-download-ytdl";
const NATIVE_REQUEST_TIMEOUT_MS = 8000;
const MAX_CACHED_URLS = 400;

const DEFAULT_SETTINGS = {
  interceptDownloads: true,
  interceptTorrents: true,
  sniffStreams: true,
  minSizeMb: 1
};

// In-memory caches of recent request headers, response metadata, per-tab streams, and settings
const requestHeadersByUrl = new Map();
const responseMetaByUrl = new Map();
const tabStreams = new Map();

let cachedSettings = null;
let settingsLoadPromise = null;

function hydrateSettings() {
  if (cachedSettings) return Promise.resolve(cachedSettings);
  if (!settingsLoadPromise) {
    settingsLoadPromise = chrome.storage.local
      .get("dartSettings")
      .then((res) => {
        cachedSettings = { ...DEFAULT_SETTINGS, ...(res.dartSettings || {}) };
        return cachedSettings;
      })
      .catch(() => {
        cachedSettings = { ...DEFAULT_SETTINGS };
        return cachedSettings;
      })
      .finally(() => {
        settingsLoadPromise = null;
      });
  }
  return settingsLoadPromise;
}

// Kick off settings hydration immediately when the service worker wakes
void hydrateSettings();

chrome.storage.onChanged.addListener((changes, areaName) => {
  if (areaName === "local" && changes.dartSettings) {
    cachedSettings = { ...DEFAULT_SETTINGS, ...(changes.dartSettings.newValue || {}) };
  }
});

async function getSettings() {
  return cachedSettings || hydrateSettings();
}

// Persistent Native Messaging port to avoid spawning dart-native-host.exe per capture
let nativePort = null;
const pendingNativeQueue = [];

function rejectAllPendingNative(errorMsg) {
  while (pendingNativeQueue.length > 0) {
    const entry = pendingNativeQueue.shift();
    clearTimeout(entry.timer);
    entry.resolve({ ok: false, error: errorMsg });
  }
}

function ensureNativePort() {
  if (nativePort) return nativePort;
  const port = chrome.runtime.connectNative(HOST_NAME);
  port.onMessage.addListener((response) => {
    const entry = pendingNativeQueue.shift();
    if (!entry) return;
    clearTimeout(entry.timer);
    entry.resolve(response || { ok: false, error: "Empty response from host" });
  });
  port.onDisconnect.addListener(() => {
    const errMsg = chrome.runtime.lastError?.message || "Native host disconnected";
    if (nativePort === port) {
      nativePort = null;
    }
    rejectAllPendingNative(errMsg);
  });
  nativePort = port;
  return port;
}

function sendNative(payload) {
  return new Promise((resolve) => {
    const entry = {
      resolve,
      timer: setTimeout(() => {
        const idx = pendingNativeQueue.indexOf(entry);
        if (idx !== -1) {
          pendingNativeQueue.splice(idx, 1);
        }
        if (nativePort) {
          try {
            nativePort.disconnect();
          } catch {}
          nativePort = null;
        }
        resolve({ ok: false, error: "Timed out waiting for Dart native host" });
      }, NATIVE_REQUEST_TIMEOUT_MS)
    };

    const tryPost = () => {
      const port = ensureNativePort();
      pendingNativeQueue.push(entry);
      try {
        port.postMessage(payload);
        return true;
      } catch (err) {
        const idx = pendingNativeQueue.indexOf(entry);
        if (idx !== -1) {
          pendingNativeQueue.splice(idx, 1);
        }
        nativePort = null;
        return err;
      }
    };

    const first = tryPost();
    if (first === true) return;

    // One clean reconnect attempt if the cached port was already closed
    const second = tryPost();
    if (second !== true) {
      clearTimeout(entry.timer);
      resolve({ ok: false, error: String(second) });
    }
  });
}

function setBoundedMap(map, key, value) {
  if (map.has(key)) {
    map.delete(key);
  }
  map.set(key, value);
  if (map.size > MAX_CACHED_URLS) {
    const oldestKey = map.keys().next().value;
    map.delete(oldestKey);
  }
}

async function buildCookieHeader(url) {
  if (!url || !/^https?:\/\//i.test(url)) {
    return "";
  }
  try {
    const cookies = await chrome.cookies.getAll({ url });
    if (!cookies || cookies.length === 0) return "";
    return cookies.map((c) => `${c.name}=${c.value}`).join("; ");
  } catch {
    return "";
  }
}

function extractSafeHeaders(rawHeaders) {
  const out = {};
  if (!Array.isArray(rawHeaders)) return out;
  const allow = new Set([
    "referer",
    "origin",
    "user-agent",
    "authorization",
    "accept",
    "cookie"
  ]);
  for (const h of rawHeaders) {
    if (!h.name || !h.value) continue;
    const lower = h.name.toLowerCase();
    if (allow.has(lower)) {
      out[h.name] = h.value;
    }
  }
  return out;
}

function isMagnetUrl(url) {
  return typeof url === "string" && /^magnet:\?/i.test(url.trim());
}

function isTorrentUrl(url, mime, filename) {
  const u = (url || "").trim();
  const m = (mime || "").toLowerCase();
  const f = (filename || "").toLowerCase();
  if (m.includes("application/x-bittorrent") || m.includes("application/bittorrent")) {
    return true;
  }
  if (f.endsWith(".torrent")) {
    return true;
  }
  if (/^https?:\/\//i.test(u)) {
    try {
      const parsed = new URL(u);
      if (parsed.pathname.toLowerCase().endsWith(".torrent")) {
        return true;
      }
      for (const val of parsed.searchParams.values()) {
        if (val.toLowerCase().endsWith(".torrent")) {
          return true;
        }
      }
    } catch {
      if (/\.torrent(\?|#|$)/i.test(u)) {
        return true;
      }
    }
  }
  return false;
}

function isMediaStream(url, contentType) {
  const u = (url || "").toLowerCase();
  const ct = (contentType || "").toLowerCase();
  if (u.includes(".m3u8") || ct.includes("mpegurl")) {
    return "Hls";
  }
  if (u.includes(".mpd") || ct.includes("dash+xml")) {
    return "Dash";
  }
  return null;
}

function isDirectVideo(url, contentType, contentLength) {
  const ct = (contentType || "").toLowerCase();
  const u = (url || "").toLowerCase();
  const isVideoCt = ct.startsWith("video/") && !ct.includes("mp2t");
  const isVideoExt = /\.(mp4|mkv|webm|mov)(\?|$)/i.test(u);
  const bigEnough = !contentLength || contentLength >= 1024 * 1024;
  return (isVideoCt || isVideoExt) && bigEnough;
}

function recordTabStream(tabId, item) {
  if (tabId < 0) return;
  const list = tabStreams.get(tabId) || [];
  if (list.some((x) => x.url === item.url)) return;
  list.unshift(item);
  if (list.length > 25) list.pop();
  tabStreams.set(tabId, list);

  chrome.action.setBadgeBackgroundColor({ tabId, color: "#2B8CF6" });
  chrome.action.setBadgeText({ tabId, text: String(list.length) });
}

// Track request headers for streams & downloads
chrome.webRequest.onBeforeSendHeaders.addListener(
  (details) => {
    if (!details.url.startsWith("http")) return;
    const hdrs = extractSafeHeaders(details.requestHeaders);
    setBoundedMap(requestHeadersByUrl, details.url, { headers: hdrs, ts: Date.now() });
  },
  { urls: ["http://*/*", "https://*/*"] },
  ["requestHeaders", "extraHeaders"]
);

async function recordDetectedStream(details, streamKind, contentType, contentLength) {
  const settings = await getSettings();
  if (!settings.sniffStreams) return;

  const cached = requestHeadersByUrl.get(details.url);
  const headers = { ...(cached ? cached.headers : {}) };
  if (!headers["Cookie"] && !headers["cookie"]) {
    const ck = await buildCookieHeader(details.url);
    if (ck) headers["Cookie"] = ck;
  }

  let label = "Video";
  try {
    const parsed = new URL(details.url);
    const last = parsed.pathname.split("/").filter(Boolean).pop();
    if (last) label = decodeURIComponent(last).slice(0, 48);
  } catch {}

  recordTabStream(details.tabId, {
    url: details.url,
    kind: streamKind || "Http",
    label,
    contentType,
    sizeBytes: contentLength || null,
    headers,
    detectedAt: Date.now()
  });
}

chrome.webRequest.onHeadersReceived.addListener(
  (details) => {
    if (!details.url.startsWith("http")) return;

    let contentType = "";
    let contentLength = 0;
    let acceptRanges = "";
    let etag = "";
    let lastModified = "";
    for (const h of details.responseHeaders || []) {
      const name = (h.name || "").toLowerCase();
      if (name === "content-type") contentType = h.value || "";
      else if (name === "content-length") contentLength = parseInt(h.value || "0", 10) || 0;
      else if (name === "accept-ranges") acceptRanges = (h.value || "").trim().toLowerCase();
      else if (name === "etag") etag = (h.value || "").trim();
      else if (name === "last-modified") lastModified = (h.value || "").trim();
    }

    if (contentLength > 0 || acceptRanges || etag || lastModified) {
      setBoundedMap(responseMetaByUrl, details.url, {
        contentLength,
        acceptRanges: acceptRanges === "bytes",
        hasAcceptRangesHeader: Boolean(acceptRanges),
        etag: etag || null,
        lastModified: lastModified || null,
        ts: Date.now()
      });
    }

    if (details.tabId < 0) return;
    if (cachedSettings && !cachedSettings.sniffStreams) return;

    const streamKind = isMediaStream(details.url, contentType);
    const directVideo = !streamKind && isDirectVideo(details.url, contentType, contentLength);
    if (!streamKind && !directVideo) return;

    void recordDetectedStream(details, streamKind, contentType, contentLength);
  },
  { urls: ["http://*/*", "https://*/*"] },
  ["responseHeaders"]
);

chrome.tabs.onRemoved.addListener((tabId) => {
  tabStreams.delete(tabId);
});

chrome.tabs.onUpdated.addListener((tabId, changeInfo) => {
  if (changeInfo.status === "loading") {
    tabStreams.delete(tabId);
    chrome.action.setBadgeText({ tabId, text: "" }).catch(() => {});
  }
});

async function forwardDownloadToDart({
  url,
  filename = null,
  headers = {},
  referer = null,
  mime = null,
  kind = null,
  totalBytes = null,
  acceptRanges = null,
  etag = null,
  lastModified = null,
  ytdl = null
}) {
  const trimmedUrl = (url || "").trim();
  if (!trimmedUrl) {
    return { ok: false, error: "Empty URL" };
  }

  const magnet = isMagnetUrl(trimmedUrl);
  const torrent = magnet || isTorrentUrl(trimmedUrl, mime, filename);
  const effectiveKind = kind || (torrent ? "Torrent" : isMediaStream(trimmedUrl, mime) || null);

  let finalHeaders = {};
  if (!magnet && /^https?:\/\//i.test(trimmedUrl)) {
    finalHeaders = { ...headers };
    if (!finalHeaders["User-Agent"] && !finalHeaders["user-agent"]) {
      finalHeaders["User-Agent"] = navigator.userAgent;
    }
    if (referer && !finalHeaders["Referer"] && !finalHeaders["referer"]) {
      finalHeaders["Referer"] = referer;
    }
    if (!finalHeaders["Cookie"] && !finalHeaders["cookie"]) {
      const ck = await buildCookieHeader(trimmedUrl);
      if (ck) finalHeaders["Cookie"] = ck;
    }
  }

  const finalFilename = effectiveKind === "Torrent" || effectiveKind === "Ytdl" ? null : filename || null;
  const payload = {
    type: effectiveKind === "Ytdl" ? "add_ytdl" : "add_download",
    url: trimmedUrl,
    filename: finalFilename,
    headers: finalHeaders
  };
  if (effectiveKind) {
    payload.kind = effectiveKind;
  }
  if (ytdl) {
    payload.ytdl = ytdl;
  }

  if (effectiveKind === "Http") {
    if (typeof totalBytes === "number" && totalBytes > 0) {
      payload.total_bytes = totalBytes;
    }
    if (typeof acceptRanges === "boolean") {
      payload.accept_ranges = acceptRanges;
    }
    if (etag) {
      payload.etag = etag;
    }
    if (lastModified) {
      payload.last_modified = lastModified;
    }
  }

  return sendNative(payload);
}

function setupContextMenus() {
  chrome.contextMenus.removeAll(() => {
    void chrome.runtime.lastError;
    chrome.contextMenus.create(
      {
        id: MENU_DOWNLOAD_LINK,
        title: "Download with Dart",
        contexts: ["link"]
      },
      () => {
        void chrome.runtime.lastError;
      }
    );
    chrome.contextMenus.create(
      {
        id: MENU_DOWNLOAD_YTDL,
        title: "Download video with Dart (yt-dlp)",
        contexts: ["page", "link", "video"]
      },
      () => {
        void chrome.runtime.lastError;
      }
    );
  });
}

chrome.runtime.onInstalled.addListener(() => {
  setupContextMenus();
});

chrome.runtime.onStartup.addListener(() => {
  setupContextMenus();
});

chrome.contextMenus.onClicked.addListener((info, tab) => {
  if (info.menuItemId === MENU_DOWNLOAD_YTDL) {
    const targetUrl = (info.linkUrl || info.pageUrl || tab?.url || "").trim();
    if (!/^https?:\/\//i.test(targetUrl)) return;
    (async () => {
      await forwardDownloadToDart({
        url: targetUrl,
        filename: null,
        headers: {},
        referer: info.pageUrl || tab?.url || null,
        mime: null,
        kind: "Ytdl"
      });
    })();
    return;
  }
  if (info.menuItemId !== MENU_DOWNLOAD_LINK) return;
  const linkUrl = (info.linkUrl || "").trim();
  if (!linkUrl) return;

  const magnet = isMagnetUrl(linkUrl);
  const httpLink = /^https?:\/\//i.test(linkUrl);
  if (!magnet && !httpLink) return;

  (async () => {
    const cached = httpLink ? requestHeadersByUrl.get(linkUrl) : null;
    await forwardDownloadToDart({
      url: linkUrl,
      filename: null,
      headers: cached ? cached.headers : {},
      referer: httpLink ? info.pageUrl || tab?.url || null : null,
      mime: null,
      kind: null
    });
  })();
});

// Intercept standard browser downloads and .torrent files
chrome.downloads.onDeterminingFilename.addListener((item, suggest) => {
  (async () => {
    const settings = await getSettings();
    const url = item.finalUrl || item.url || "";
    if (!/^https?:\/\//i.test(url)) {
      suggest();
      return;
    }

    const torrent = isTorrentUrl(url, item.mime, item.filename);
    if (torrent) {
      if (!settings.interceptTorrents) {
        suggest();
        return;
      }
    } else {
      if (!settings.interceptDownloads) {
        suggest();
        return;
      }
      const minBytes = Math.max(0, Number(settings.minSizeMb || 0)) * 1024 * 1024;
      if (item.totalBytes > 0 && item.totalBytes < minBytes) {
        suggest();
        return;
      }
    }

    const cached = requestHeadersByUrl.get(url) || requestHeadersByUrl.get(item.url);
    const respMeta = responseMetaByUrl.get(url) || responseMetaByUrl.get(item.url);
    const totalBytes =
      item.totalBytes > 0
        ? item.totalBytes
        : respMeta && respMeta.contentLength > 0
          ? respMeta.contentLength
          : null;
    const acceptRanges =
      respMeta && respMeta.hasAcceptRangesHeader ? respMeta.acceptRanges : null;

    const res = await forwardDownloadToDart({
      url,
      filename: torrent ? null : item.filename || null,
      headers: cached ? cached.headers : {},
      referer: item.referrer || null,
      mime: item.mime || null,
      kind: torrent ? "Torrent" : isMediaStream(url, item.mime) || "Http",
      totalBytes,
      acceptRanges,
      etag: respMeta?.etag || null,
      lastModified: respMeta?.lastModified || null
    });

    if (res && res.ok) {
      chrome.downloads.cancel(item.id, () => {
        if (chrome.runtime.lastError) return;
        chrome.downloads.erase({ id: item.id });
      });
    } else {
      suggest();
    }
  })();

  // Keep suggestion callback asynchronous
  return true;
});

chrome.runtime.onMessage.addListener((msg, sender, sendResponse) => {
  (async () => {
    if (msg.type === "get_tab_streams") {
      const tabId = msg.tabId ?? sender.tab?.id;
      sendResponse({ streams: tabStreams.get(tabId) || [] });
      return;
    }
    if (msg.type === "ping_host") {
      const res = await sendNative({ type: "ping" });
      sendResponse(res);
      return;
    }
    if (msg.type === "send_download") {
      const res = await forwardDownloadToDart({
        url: msg.url,
        filename: msg.filename || null,
        headers: msg.headers || {},
        referer: msg.referer || null,
        mime: msg.mime || null,
        kind: msg.kind || null,
        ytdl: msg.ytdl || null
      });
      sendResponse(res);
      return;
    }
    if (msg.type === "send_ytdl") {
      const res = await forwardDownloadToDart({
        url: msg.url,
        filename: null,
        headers: msg.headers || {},
        referer: msg.referer || null,
        mime: null,
        kind: "Ytdl",
        ytdl: msg.ytdl || null
      });
      sendResponse(res);
      return;
    }
    if (msg.type === "get_settings") {
      sendResponse(await getSettings());
      return;
    }
    if (msg.type === "save_settings") {
      cachedSettings = { ...DEFAULT_SETTINGS, ...(msg.settings || {}) };
      await chrome.storage.local.set({ dartSettings: cachedSettings });
      sendResponse({ ok: true });
      return;
    }
  })();
  return true;
});
