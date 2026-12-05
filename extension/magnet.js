(() => {
  let interceptTorrents = true;

  function loadSetting() {
    try {
      chrome.storage.local.get("dartSettings", (res) => {
        if (chrome.runtime.lastError) return;
        const settings = res && res.dartSettings;
        if (settings && typeof settings.interceptTorrents === "boolean") {
          interceptTorrents = settings.interceptTorrents;
        }
      });
    } catch {
      // Ignore if extension context was invalidated on reload.
    }
  }

  loadSetting();

  try {
    chrome.storage.onChanged.addListener((changes, area) => {
      if (area !== "local" || !changes.dartSettings) return;
      const next = changes.dartSettings.newValue;
      if (next && typeof next.interceptTorrents === "boolean") {
        interceptTorrents = next.interceptTorrents;
      }
    });
  } catch {
    // Ignore if storage events are unavailable.
  }

  document.addEventListener(
    "click",
    (event) => {
      if (!interceptTorrents) return;
      if (event.defaultPrevented || event.button !== 0) return;
      if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;

      const target = event.target;
      if (!target || typeof target.closest !== "function") return;
      const anchor = target.closest('a[href^="magnet:" i]');
      if (!anchor) return;

      const href = (anchor.getAttribute("href") || "").trim();
      if (!/^magnet:\?/i.test(href)) return;

      event.preventDefault();
      try {
        chrome.runtime.sendMessage(
          {
            type: "send_download",
            url: href,
            kind: "Torrent"
          },
          (res) => {
            if (chrome.runtime.lastError || !res || !res.ok) {
              window.location.href = href;
            }
          }
        );
      } catch {
        window.location.href = href;
      }
    },
    true
  );
})();
