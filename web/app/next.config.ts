import type { NextConfig } from "next";

import { normalizeGatewayOrigin } from "./lib/gateway-url";

const API_BASE_URL =
  process.env.NEXT_PUBLIC_API_BASE_URL || "http://127.0.0.1:8000";
const isDev = process.env.NODE_ENV !== "production";

// connect-src must cover both the HTTP API and its WebSocket gateway. The
// gateway URL is normally derived from the same host; custom deployments with
// dispatch.gateways must list their HTTP/WS origins in
// NEXT_PUBLIC_GATEWAY_ORIGINS (comma-separated).
function apiOrigins(): { http: string; ws: string } {
  try {
    const url = new URL(API_BASE_URL);
    const wsProtocol = url.protocol === "https:" ? "wss:" : "ws:";
    return {
      http: `${url.protocol}//${url.host}`,
      ws: `${wsProtocol}//${url.host}`,
    };
  } catch {
    return { http: "", ws: "" };
  }
}

const origins = apiOrigins();
const gatewayOrigins = (process.env.NEXT_PUBLIC_GATEWAY_ORIGINS || "")
  .split(",")
  .flatMap(normalizeGatewayOrigin);
const connectSrc = Array.from(
  new Set(["'self'", origins.http, origins.ws, ...gatewayOrigins])
)
  .filter(Boolean)
  .join(" ");

// Next injects inline bootstrap scripts/styles, so a strict nonce/hash policy
// needs framework coordination. Keep the basic policy permissive enough for
// next start while still locking down frames, objects and network origins.
const csp = [
  "default-src 'self'",
  `script-src 'self' 'unsafe-inline'${isDev ? " 'unsafe-eval'" : ""}`,
  "style-src 'self' 'unsafe-inline'",
  `img-src 'self' data: blob: ${origins.http}`.trim(),
  `media-src 'self' data: blob: ${origins.http}`.trim(),
  "font-src 'self' data:",
  `connect-src ${connectSrc}${isDev ? " ws: wss:" : ""}`,
  "frame-ancestors 'none'",
  "base-uri 'self'",
  "form-action 'self'",
  "object-src 'none'",
  "worker-src 'self' blob:",
].join("; ");

const nextConfig: NextConfig = {
  output: "standalone",
  devIndicators: false,
  // Keep local development working when the app is opened through either
  // localhost or 127.0.0.1; Next blocks cross-origin dev/HMR resources.
  allowedDevOrigins: ["localhost", "127.0.0.1"],
  async headers() {
    return [
      {
        source: "/(.*)",
        headers: [
          { key: "X-Content-Type-Options", value: "nosniff" },
          { key: "X-Frame-Options", value: "DENY" },
          {
            key: "Referrer-Policy",
            value: "strict-origin-when-cross-origin",
          },
          {
            key: "Permissions-Policy",
            value: "camera=(), microphone=(), geolocation=(), payment=(), usb=()",
          },
          { key: "Content-Security-Policy", value: csp },
        ],
      },
    ];
  },
};

export default nextConfig;
