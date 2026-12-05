import { test, expect } from "@playwright/test";

import {
  mergeGatewayUrls,
  normalizeGatewayOrigin,
  rotateGatewayUrls,
} from "../lib/gateway-url";

test.describe("gateway URL helpers", () => {
  test("merge keeps the selected URL first and dedupes", () => {
    expect(
      mergeGatewayUrls("ws://gw-a/ws", [
        "ws://gw-b/ws",
        " ws://gw-a/ws ",
        "",
        "ws://gw-c/ws",
      ])
    ).toEqual(["ws://gw-a/ws", "ws://gw-b/ws", "ws://gw-c/ws"]);
  });

  test("merge returns the fallback list when dispatch has no primary", () => {
    expect(mergeGatewayUrls("", ["ws://gw-a/ws", "ws://gw-b/ws"])).toEqual([
      "ws://gw-a/ws",
      "ws://gw-b/ws",
    ]);
  });

  test("rotate wraps around and preserves every unique URL once", () => {
    const urls = ["ws://gw-a/ws", "ws://gw-b/ws", "ws://gw-c/ws"];
    expect(rotateGatewayUrls(urls, 0)).toEqual(urls);
    expect(rotateGatewayUrls(urls, 1)).toEqual([
      "ws://gw-b/ws",
      "ws://gw-c/ws",
      "ws://gw-a/ws",
    ]);
    expect(rotateGatewayUrls(urls, 4)).toEqual([
      "ws://gw-b/ws",
      "ws://gw-c/ws",
      "ws://gw-a/ws",
    ]);
    expect(rotateGatewayUrls(["ws://gw-a/ws", "ws://gw-a/ws"], 0)).toEqual([
      "ws://gw-a/ws",
    ]);
    expect(rotateGatewayUrls([], 3)).toEqual([]);
  });

  test("normalize accepts HTTP(S)/WS(S), strips paths and rejects junk", () => {
    expect(normalizeGatewayOrigin("http://127.0.0.1:8001/path")).toEqual([
      "http://127.0.0.1:8001",
      "ws://127.0.0.1:8001",
    ]);
    expect(normalizeGatewayOrigin("wss://im.example.com/ws")).toEqual([
      "wss://im.example.com",
      "https://im.example.com",
    ]);
    expect(normalizeGatewayOrigin("javascript:alert(1)")).toEqual([]);
    expect(normalizeGatewayOrigin("not a url")).toEqual([]);
    expect(normalizeGatewayOrigin("")).toEqual([]);
  });
});
