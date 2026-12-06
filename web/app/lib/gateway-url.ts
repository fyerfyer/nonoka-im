const GATEWAY_PROTOCOLS = new Set(["ws:", "wss:"]);

/**
 * Merge the dispatch `gatewayUrl` with `gatewayUrls`, preserving the preferred
 * URL first, trimming blanks and dropping duplicates.
 */
export function mergeGatewayUrls(
  primary: string | null | undefined,
  urls?: readonly string[] | null
): string[] {
  const merged: string[] = [];
  const seen = new Set<string>();
  const add = (raw: string | null | undefined) => {
    if (!raw) return;
    const url = raw.trim();
    if (!url || seen.has(url)) return;
    seen.add(url);
    merged.push(url);
  };

  add(primary);
  for (const url of urls ?? []) add(url);
  return merged;
}

/**
 * Rotate gateway candidates so a reconnect starts at a different URL. The
 * returned array keeps every URL and never returns an entry twice.
 */
export function rotateGatewayUrls(
  urls: readonly string[],
  cursor: number
): string[] {
  const unique: string[] = [];
  const seen = new Set<string>();
  for (const raw of urls) {
    const url = raw.trim();
    if (!url || seen.has(url)) continue;
    seen.add(url);
    unique.push(url);
  }
  if (unique.length === 0) return [];

  const offset = Number.isFinite(cursor) ? Math.trunc(cursor) : 0;
  const start = ((offset % unique.length) + unique.length) % unique.length;
  if (start === 0) return unique;
  return [...unique.slice(start), ...unique.slice(0, start)];
}

/**
 * Normalize one configured gateway origin for a CSP connect-src entry.
 * Accepts HTTP(S) and WS(S) origins, strips paths, and rejects anything else.
 */
export function normalizeGatewayOrigin(raw: string): string[] {
  const value = raw.trim();
  if (!value) return [];
  try {
    const url = new URL(value);
    if (url.protocol === "http:" || url.protocol === "https:") {
      const wsProtocol = url.protocol === "https:" ? "wss:" : "ws:";
      return [`${url.protocol}//${url.host}`, `${wsProtocol}//${url.host}`];
    }
    if (GATEWAY_PROTOCOLS.has(url.protocol)) {
      const httpProtocol = url.protocol === "wss:" ? "https:" : "http:";
      return [`${url.protocol}//${url.host}`, `${httpProtocol}//${url.host}`];
    }
  } catch {
    // Ignore malformed entries; a typo must not break the build or CSP.
  }
  return [];
}
