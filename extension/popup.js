const hostStatus = document.getElementById("host-status");
const pairHint = document.getElementById("pair-hint");
const retryHostBtn = document.getElementById("retry-host-btn");
const copyIdBtn = document.getElementById("copy-id-btn");
const optIntercept = document.getElementById("opt-intercept");
const optTorrents = document.getElementById("opt-torrents");
const optSniff = document.getElementById("opt-sniff");
const optMinMb = document.getElementById("opt-min-mb");
const manualUrl = document.getElementById("manual-url");
const sendUrlBtn = document.getElementById("send-url-btn");
const ytdlVideoBtn = document.getElementById("ytdl-video-btn");
const ytdlAudioBtn = document.getElementById("ytdl-audio-btn");
const streamList = document.getElementById("stream-list");
const streamCount = document.getElementById("stream-count");
const toast = document.getElementById("toast");

function showToast(msg) {
  toast.textContent = msg;
  toast.classList.remove("hidden");
  setTimeout(() => toast.classList.add("hidden"), 2500);
}

function checkHost() {
  hostStatus.textContent = "Checking...";
  hostStatus.className = "status-pill checking";
  chrome.runtime.sendMessage({ type: "ping_host" }, (res) => {
    if (res && res.ok) {
      hostStatus.textContent = "Connected";
      hostStatus.className = "status-pill ok";
      hostStatus.title = "";
      pairHint.classList.add("hidden");
    } else {
      hostStatus.textContent = "Host Not Linked";
      hostStatus.className = "status-pill err";
      hostStatus.title = (res && res.error) || "Open Dart desktop app once to auto-pair";
      pairHint.classList.remove("hidden");
    }
  });
}

async function init() {
  checkHost();

  retryHostBtn.addEventListener("click", checkHost);
  copyIdBtn.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(chrome.runtime.id);
      showToast("Extension ID copied!");
    } catch {
      showToast(chrome.runtime.id);
    }
  });

  chrome.runtime.sendMessage({ type: "get_settings" }, (settings) => {
    if (!settings) return;
    optIntercept.checked = Boolean(settings.interceptDownloads);
    optTorrents.checked = settings.interceptTorrents !== false;
    optSniff.checked = Boolean(settings.sniffStreams);
    optMinMb.value = String(settings.minSizeMb ?? 1);
  });

  const saveSettings = () => {
    chrome.runtime.sendMessage({
      type: "save_settings",
      settings: {
        interceptDownloads: optIntercept.checked,
        interceptTorrents: optTorrents.checked,
        sniffStreams: optSniff.checked,
        minSizeMb: Math.max(0, parseInt(optMinMb.value || "0", 10) || 0)
      }
    });
  };
  optIntercept.addEventListener("change", saveSettings);
  optTorrents.addEventListener("change", saveSettings);
  optSniff.addEventListener("change", saveSettings);
  optMinMb.addEventListener("change", saveSettings);

  const sendManualUrl = () => {
    const url = manualUrl.value.trim();
    const isHttp = /^https?:\/\//i.test(url);
    const isMagnet = /^magnet:\?/i.test(url);
    if (!isHttp && !isMagnet) {
      showToast("Enter a valid http(s) or magnet: URL");
      return;
    }
    chrome.runtime.sendMessage(
      {
        type: "send_download",
        url,
        kind: isMagnet ? "Torrent" : undefined
      },
      (res) => {
        if (res && res.ok) {
          manualUrl.value = "";
          showToast(isMagnet ? "Magnet sent to Dart!" : "Sent to Dart!");
        } else {
          showToast((res && res.error) || "Failed to send");
        }
      }
    );
  };

  sendUrlBtn.addEventListener("click", sendManualUrl);
  manualUrl.addEventListener("keydown", (event) => {
    if (event.key === "Enter") {
      event.preventDefault();
      sendManualUrl();
    }
  });

  const [tab] = await chrome.tabs.query({ active: true, currentWindow: true });
  if (!tab) return;

  const sendCurrentPageYtdl = (audioOnly) => {
    if (!tab.url || !/^https?:\/\//i.test(tab.url)) {
      showToast("Current tab is not an http(s) page");
      return;
    }
    chrome.runtime.sendMessage(
      {
        type: "send_ytdl",
        url: tab.url,
        referer: tab.url,
        ytdl: audioOnly
          ? { audio_only: true, audio_format: "mp3", embed_thumbnail: true }
          : null
      },
      (res) => {
        if (res && res.ok) {
          showToast(audioOnly ? "Audio download sent via yt-dlp!" : "Video sent via yt-dlp!");
        } else {
          showToast((res && res.error) || "Failed to send");
        }
      }
    );
  };

  if (ytdlVideoBtn) {
    ytdlVideoBtn.addEventListener("click", () => sendCurrentPageYtdl(false));
  }
  if (ytdlAudioBtn) {
    ytdlAudioBtn.addEventListener("click", () => sendCurrentPageYtdl(true));
  }

  chrome.runtime.sendMessage({ type: "get_tab_streams", tabId: tab.id }, (res) => {
    const streams = (res && res.streams) || [];
    streamCount.textContent = String(streams.length);
    if (streams.length === 0) return;

    streamList.innerHTML = "";
    for (const s of streams) {
      const item = document.createElement("div");
      item.className = "stream-item";

      const meta = document.createElement("div");
      meta.className = "stream-meta";

      const name = document.createElement("div");
      name.className = "stream-name";
      name.textContent = s.label || s.url;
      name.title = s.url;

      const kind = document.createElement("div");
      kind.className = "stream-kind";
      const sizeText = s.sizeBytes ? ` • ${(s.sizeBytes / 1048576).toFixed(1)} MB` : "";
      kind.textContent = `${s.kind}${sizeText}`;

      meta.appendChild(name);
      meta.appendChild(kind);

      const btn = document.createElement("button");
      btn.className = "primary";
      btn.textContent = "Grab";
      btn.addEventListener("click", () => {
        const cleanTitle = (tab.title || "video").replace(/[<>:"/\\|?*]+/g, "_").slice(0, 64);
        chrome.runtime.sendMessage(
          {
            type: "send_download",
            url: s.url,
            filename: `${cleanTitle}.mp4`,
            headers: s.headers || {},
            kind: s.kind || "Hls"
          },
          (resp) => {
            if (resp && resp.ok) showToast("Stream sent to Dart!");
            else showToast((resp && resp.error) || "Failed");
          }
        );
      });

      item.appendChild(meta);
      item.appendChild(btn);
      streamList.appendChild(item);
    }
  });
}

init();
