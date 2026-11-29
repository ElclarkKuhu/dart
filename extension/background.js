const HOST_NAME = "com.dart.host";

const DEFAULT_SETTINGS = {
  interceptDownloads: true,
  sniffStreams: true,
  minSizeMb: 1
};

// In-memory cache of recent request headers by URL and per-tab detected media streams
const requestHeadersByUrl = new Map();
const tabStreams = new Map();

async function getSettings() {
  const res = await chrome.storage.local.get("dartSettings");
  return { ...DEFAULT_SETTINGS, ...(res.dartSettings || {}) };
}

function sendNative(payload) {
  return new Promise((resolve) => {
    try {
      chrome.runtime.sendNativeMessage(HOST_NAME, payload, (response) => {
        if (chrome.runtime.lastError) {
          resolve({ ok: false, error: chrome.runtime.lastError.message });
        } else {
          resolve(response || { ok: false, error: "Empty response from host" });
        }
      });
    } catch (err) {
      resolve({ ok: false, error: String(err) });
    }
  });
}

async function buildCookieHeader(url) {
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

  chrome.action.setBadgeBackgroundColor({ tabId, color: "#0ea5e9" });
  chrome.action.setBadgeText({ tabId, text: String(list.length) });
}

// Track request headers for streams & downloads
chrome.webRequest.onBeforeSendHeaders.addListener(
  (details) => {
    if (!details.url.startsWith("http")) return;
    const hdrs = extractSafeHeaders(details.requestHeaders);
    requestHeadersByUrl.set(details.url, { headers: hdrs, ts: Date.now() });
    if (requestHeadersByUrl.size > 400) {
      const oldestKey = requestHeadersByUrl.keys().next().value;
      requestHeadersByUrl.delete(oldestKey);
    }
  },
  { urls: ["http://*/*", "https://*/*"] },
  ["requestHeaders", "extraHeaders"]
);

chrome.webRequest.onHeadersReceived.addListener(
  async (details) => {
    if (details.tabId < 0 || !details.url.startsWith("http")) return;
    const settings = await getSettings();
    if (!settings.sniffStreams) return;

    let contentType = "";
    let contentLength = 0;
    for (const h of details.responseHeaders || []) {
      const name = (h.name || "").toLowerCase();
      if (name === "content-type") contentType = h.value || "";
      if (name === "content-length") contentLength = parseInt(h.value || "0", 10) || 0;
    }

    const streamKind = isMediaStream(details.url, contentType);
    const directVideo = !streamKind && isDirectVideo(details.url, contentType, contentLength);
    if (!streamKind && !directVideo) return;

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

// Intercept standard browser downloads
chrome.downloads.onDeterminingFilename.addListener((item, suggest) => {
  (async () => {
    const settings = await getSettings();
    const url = item.finalUrl || item.url || "";
    if (!settings.interceptDownloads || (!url.startsWith("http://") && !url.startsWith("https://"))) {
      suggest();
      return;
    }

    const minBytes = Math.max(0, Number(settings.minSizeMb || 0)) * 1024 * 1024;
    if (item.totalBytes > 0 && item.totalBytes < minBytes) {
      suggest();
      return;
    }

    const cached = requestHeadersByUrl.get(url) || requestHeadersByUrl.get(item.url);
    const headers = { ...(cached ? cached.headers : {}) };
    if (!headers["User-Agent"]) {
      headers["User-Agent"] = navigator.userAgent;
    }
    if (item.referrer && !headers["Referer"]) {
      headers["Referer"] = item.referrer;
    }
    if (!headers["Cookie"] && !headers["cookie"]) {
      const ck = await buildCookieHeader(url);
      if (ck) headers["Cookie"] = ck;
    }

    const res = await sendNative({
      type: "add_download",
      url,
      filename: item.filename || null,
      headers,
      kind: isMediaStream(url, item.mime) || "Http"
    });

    if (res && res.ok) {
      chrome.downloads.cancel(item.id, () => {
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
      const headers = { ...(msg.headers || {}) };
      if (!headers["User-Agent"]) headers["User-Agent"] = navigator.userAgent;
      if (!headers["Cookie"]) {
        const ck = await buildCookieHeader(msg.url);
        if (ck) headers["Cookie"] = ck;
      }
      const res = await sendNative({
        type: "add_download",
        url: msg.url,
        filename: msg.filename || null,
        headers,
        kind: msg.kind || isMediaStream(msg.url, null) || "Http"
      });
      sendResponse(res);
      return;
    }
    if (msg.type === "get_settings") {
      sendResponse(await getSettings());
      return;
    }
    if (msg.type === "save_settings") {
      await chrome.storage.local.set({ dartSettings: msg.settings });
      sendResponse({ ok: true });
      return;
    }
  })();
  return true;
});
