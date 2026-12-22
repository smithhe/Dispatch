import { useEffect, useId, useMemo, useRef, useState } from "react";

const MIN_FRAME_HEIGHT_PX = 80;
const MAX_FRAME_HEIGHT_PX = 1400;
const DEFAULT_FRAME_HEIGHT_PX = 240;

const SANDBOX_CSP =
  "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; img-src data: https:; font-src data:;";

const HTML_PREVIEW_LANGUAGES = new Set([
  "html",
  "html-preview",
  "html-visual",
  "svg",
]);

export function isHtmlPreviewLanguage(language: string): boolean {
  return HTML_PREVIEW_LANGUAGES.has(language.trim().toLowerCase());
}

export function shouldDefaultToHtmlPreview(
  language: string,
  code: string,
  isStreaming?: boolean,
): boolean {
  if (isStreaming) {
    return false;
  }
  const normalized = language.trim().toLowerCase();
  if (
    normalized === "html-preview" ||
    normalized === "html-visual" ||
    normalized === "svg"
  ) {
    return true;
  }
  if (normalized === "html") {
    return /<!doctype\s+html|<html[\s>]|<style[\s>]|<svg[\s>]/i.test(code);
  }
  return false;
}

function readThemeVar(
  computed: CSSStyleDeclaration | null,
  name: string,
  fallback: string,
): string {
  const val = computed?.getPropertyValue(name)?.trim();
  return val || fallback;
}

function collectActiveThemeVars(): Record<string, string> {
  const isLight =
    typeof document !== "undefined" &&
    document.documentElement.getAttribute("data-theme") === "light";
  const computed =
    typeof window !== "undefined" && typeof document !== "undefined"
      ? window.getComputedStyle(document.documentElement)
      : null;

  const bg = readThemeVar(
    computed,
    "--bg-surface",
    isLight ? "#eff2f6" : "#1f1e1c",
  );
  const fg = readThemeVar(
    computed,
    "--text-primary",
    isLight ? "#111827" : "#f5f4f0",
  );
  const muted = readThemeVar(
    computed,
    "--bg-elevated",
    isLight ? "#ffffff" : "#282724",
  );
  const mutedFg = readThemeVar(
    computed,
    "--text-muted",
    isLight ? "#4b5563" : "#b0ada5",
  );
  const card = readThemeVar(
    computed,
    "--bg-elevated",
    isLight ? "#ffffff" : "#282724",
  );
  const secondary = readThemeVar(
    computed,
    "--bg-badge",
    isLight ? "#e6eaf0" : "#302e2a",
  );
  const border = readThemeVar(
    computed,
    "--border-subtle",
    isLight ? "#d5dae3" : "#36342f",
  );
  const primary = readThemeVar(
    computed,
    "--accent-primary",
    isLight ? "#4f46e5" : "#7ca7dc",
  );
  const primaryFg = readThemeVar(
    computed,
    "--accent-primary-ink",
    isLight ? "#ffffff" : "#111110",
  );
  const accent = readThemeVar(
    computed,
    "--accent-primary-surface",
    isLight ? "rgba(79, 70, 229, 0.09)" : "rgba(124, 167, 220, 0.14)",
  );
  const accentFg = readThemeVar(
    computed,
    "--accent-primary-text",
    isLight ? "#3730a3" : "#dcebff",
  );
  const destructive = readThemeVar(
    computed,
    "--status-stopped",
    isLight ? "#be123c" : "#f43f5e",
  );
  const warning = readThemeVar(
    computed,
    "--status-blocked",
    isLight ? "#b45309" : "#eab308",
  );
  const success = readThemeVar(
    computed,
    "--status-done",
    isLight ? "#15803d" : "#22c55e",
  );
  const info = readThemeVar(
    computed,
    "--status-running",
    isLight ? "#0284c7" : "#38bdf8",
  );
  const codeBg = readThemeVar(
    computed,
    "--bg-inset",
    isLight ? "#ffffff" : "#131211",
  );
  const radius = readThemeVar(computed, "--radius-md", "10px");
  const fontSans = readThemeVar(
    computed,
    "--font-sans",
    'ui-sans-serif, system-ui, -apple-system, "Segoe UI", Roboto, Arial, sans-serif',
  );
  const fontMono = readThemeVar(
    computed,
    "--font-mono",
    "ui-monospace, SFMono-Regular, Menlo, Consolas, monospace",
  );

  return {
    "--background": bg,
    "--foreground": fg,
    "--muted": muted,
    "--muted-foreground": mutedFg,
    "--card": card,
    "--card-foreground": fg,
    "--secondary": secondary,
    "--secondary-foreground": fg,
    "--border": border,
    "--ring": primary,
    "--primary": primary,
    "--primary-foreground": primaryFg,
    "--accent": accent,
    "--accent-foreground": accentFg,
    "--destructive": destructive,
    "--warning": warning,
    "--success": success,
    "--info": info,
    "--code-background": codeBg,
    "--chart-1": primary,
    "--chart-2": success,
    "--chart-3": warning,
    "--chart-4": isLight ? "#7e22ce" : "#c084fc",
    "--chart-5": info,
    "--chart-6": destructive,
    "--radius": radius,
    "--font-sans": fontSans,
    "--font-mono": fontMono,
  };
}

export function buildSandboxedHtmlSrcDoc(
  code: string,
  frameId: string,
  themeVars: Record<string, string>,
): string {
  const safeFrameId = frameId.replace(/[^A-Za-z0-9_-]/g, "");
  const cssVarLines = Object.entries(themeVars)
    .map(([k, v]) => `  ${k}: ${v.replace(/<\/style/gi, "")};`)
    .join("\n");

  const headInjection = `<meta charset="utf-8" />
<meta http-equiv="Content-Security-Policy" content="${SANDBOX_CSP}" />
<style data-dispatch-theme="true">
:root {
${cssVarLines}
}
*, *::before, *::after { box-sizing: border-box; }
html, body {
  margin: 0;
  padding: 12px;
  background: var(--background);
  color: var(--foreground);
  font-family: var(--font-sans);
  font-size: 13.5px;
  line-height: 1.5;
}
svg { max-width: 100%; height: auto; }
</style>`;

  const resizeScript = `<script data-dispatch-resize="true">
(function() {
  var frameId = ${JSON.stringify(safeFrameId)};
  var lastHeight = 0;
  function measure() {
    var body = document.body;
    var docEl = document.documentElement;
    if (!body || !docEl) return;
    var h = Math.max(
      body.scrollHeight || 0,
      body.offsetHeight || 0,
      docEl.scrollHeight || 0
    );
    if (h > 0 && Math.abs(h - lastHeight) >= 2) {
      lastHeight = h;
      try {
        window.parent.postMessage({ type: "dispatch-sandbox-height", frameId: frameId, height: h }, "*");
      } catch (_) {}
    }
  }
  if (typeof ResizeObserver === "function" && document.body) {
    try {
      var ro = new ResizeObserver(measure);
      ro.observe(document.body);
      ro.observe(document.documentElement);
    } catch (_) {}
  }
  window.addEventListener("load", measure);
  window.addEventListener("resize", measure);
  measure();
  setTimeout(measure, 60);
  setTimeout(measure, 250);
})();
</script>`;

  const trimmed = code.trim();
  const hasHtmlTag = /<html[\s>]/i.test(trimmed);
  if (hasHtmlTag) {
    let doc = trimmed;
    if (/<head[\s>]/i.test(doc)) {
      doc = doc.replace(/<head([^>]*)>/i, `<head$1>\n${headInjection}\n`);
    } else {
      doc = doc.replace(
        /<html([^>]*)>/i,
        `<html$1>\n<head>\n${headInjection}\n</head>\n`,
      );
    }
    if (/<\/body>/i.test(doc)) {
      doc = doc.replace(/<\/body>/i, `${resizeScript}\n</body>`);
    } else {
      doc = `${doc}\n${resizeScript}`;
    }
    return doc;
  }

  return `<!DOCTYPE html>
<html>
<head>
${headInjection}
</head>
<body>
${trimmed}
${resizeScript}
</body>
</html>`;
}

export interface SandboxedHtmlPreviewProps {
  code: string;
  language: string;
  isStreaming?: boolean;
}

export function SandboxedHtmlPreview({
  code,
  language,
  isStreaming = false,
}: SandboxedHtmlPreviewProps) {
  const reactId = useId();
  const frameId = useMemo(
    () => `sbx_${reactId.replace(/[^A-Za-z0-9_-]/g, "")}`,
    [reactId],
  );
  const iframeRef = useRef<HTMLIFrameElement | null>(null);
  const userToggledRef = useRef(false);

  const [mode, setMode] = useState<"preview" | "code">(() =>
    shouldDefaultToHtmlPreview(language, code, isStreaming)
      ? "preview"
      : "code",
  );
  const [frameHeight, setFrameHeight] = useState<number>(
    DEFAULT_FRAME_HEIGHT_PX,
  );
  const [copyState, setCopyState] = useState<"idle" | "copied" | "failed">(
    "idle",
  );
  const copyTimerRef = useRef<number | null>(null);

  const [themeRevision, setThemeRevision] = useState(0);

  // Flip from Code to Preview once streaming finishes if the user hasn't manually chosen a mode.
  useEffect(() => {
    if (userToggledRef.current) return;
    if (
      !isStreaming &&
      shouldDefaultToHtmlPreview(language, code, false)
    ) {
      setMode("preview");
    }
  }, [code, isStreaming, language]);

  // Observe document data-theme changes so sandboxed previews stay synced with light/dark theme.
  useEffect(() => {
    if (
      typeof document === "undefined" ||
      typeof MutationObserver !== "function"
    ) {
      return;
    }
    const observer = new MutationObserver(() => {
      setThemeRevision((rev) => rev + 1);
    });
    observer.observe(document.documentElement, {
      attributes: true,
      attributeFilter: ["data-theme"],
    });
    return () => observer.disconnect();
  }, []);

  // Validate postMessage height updates strictly by event.source === iframe.contentWindow AND frameId.
  useEffect(() => {
    function handleMessage(event: MessageEvent) {
      const iframeWindow = iframeRef.current?.contentWindow;
      if (!iframeWindow || event.source !== iframeWindow) {
        return;
      }
      const data = event.data as
        | { type?: unknown; frameId?: unknown; height?: unknown }
        | null
        | undefined;
      if (
        !data ||
        typeof data !== "object" ||
        data.type !== "dispatch-sandbox-height" ||
        data.frameId !== frameId ||
        typeof data.height !== "number" ||
        !Number.isFinite(data.height)
      ) {
        return;
      }
      const clamped = Math.max(
        MIN_FRAME_HEIGHT_PX,
        Math.min(MAX_FRAME_HEIGHT_PX, Math.ceil(data.height)),
      );
      setFrameHeight(clamped);
    }

    window.addEventListener("message", handleMessage);
    return () => window.removeEventListener("message", handleMessage);
  }, [frameId]);

  useEffect(() => {
    return () => {
      if (copyTimerRef.current !== null) {
        window.clearTimeout(copyTimerRef.current);
        copyTimerRef.current = null;
      }
    };
  }, []);

  const srcDoc = useMemo(() => {
    void themeRevision;
    return buildSandboxedHtmlSrcDoc(code, frameId, collectActiveThemeVars());
  }, [code, frameId, themeRevision]);

  async function handleCopy() {
    if (copyTimerRef.current !== null) {
      window.clearTimeout(copyTimerRef.current);
      copyTimerRef.current = null;
    }
    try {
      await navigator.clipboard.writeText(code);
      setCopyState("copied");
      copyTimerRef.current = window.setTimeout(() => {
        copyTimerRef.current = null;
        setCopyState("idle");
      }, 1800);
    } catch {
      setCopyState("failed");
      copyTimerRef.current = window.setTimeout(() => {
        copyTimerRef.current = null;
        setCopyState("idle");
      }, 2200);
    }
  }

  return (
    <div className="md-code-block md-html-preview-block">
      <div className="md-code-head">
        <span className="md-code-lang">{language || "html"}</span>
        <div className="md-code-head-actions">
          <div
            className="md-preview-segmented"
            role="group"
            aria-label="HTML block view mode"
          >
            <button
              type="button"
              className={`md-preview-seg-btn${mode === "preview" ? " is-active" : ""}`}
              aria-pressed={mode === "preview"}
              onClick={() => {
                userToggledRef.current = true;
                setMode("preview");
              }}
            >
              Preview
            </button>
            <button
              type="button"
              className={`md-preview-seg-btn${mode === "code" ? " is-active" : ""}`}
              aria-pressed={mode === "code"}
              onClick={() => {
                userToggledRef.current = true;
                setMode("code");
              }}
            >
              Code
            </button>
          </div>
          <button
            type="button"
            className="md-code-copy-btn"
            onClick={() => void handleCopy()}
          >
            {copyState === "copied"
              ? "Copied"
              : copyState === "failed"
                ? "Copy failed"
                : "Copy"}
          </button>
        </div>
      </div>

      {mode === "preview" ? (
        <div className="md-html-preview-wrap">
          <iframe
            ref={iframeRef}
            className="md-html-preview-frame"
            sandbox="allow-scripts"
            referrerPolicy="no-referrer"
            title="Sandboxed HTML visualization"
            srcDoc={srcDoc}
            style={{ height: `${frameHeight}px` }}
          />
        </div>
      ) : (
        <pre className="md-code-pre">
          <code>{code}</code>
        </pre>
      )}
    </div>
  );
}
