import { lookup } from "node:dns/promises";
import { isIP } from "node:net";
import { Agent, fetch, type Headers } from "undici";
import { config } from "./config.js";

export type CollectionContext = {
  sourceTypeKey: string;
  connectionConfiguration: Record<string, unknown>;
  queryText: string | null;
  queryDefinition: Record<string, unknown>;
};

export type CollectedItem = {
  externalId: string | null;
  canonicalUrl: string | null;
  title: string | null;
  mediaType: string;
  bodyText: string | null;
  inlinePayload: unknown | null;
  sourceMetadata: Record<string, unknown>;
  publishedAt: string | null;
};

function isPrivateAddress(address: string): boolean {
  if (isIP(address) === 4) {
    const parts = address.split(".").map(Number);
    const [a, b] = parts;
    return a === 10 || a === 127 || a === 0 || (a === 169 && b === 254)
      || (a === 172 && b !== undefined && b >= 16 && b <= 31) || (a === 192 && b === 168)
      || (a === 100 && b !== undefined && b >= 64 && b <= 127) || (a === 198 && (b === 18 || b === 19));
  }
  const normalized = address.toLowerCase();
  return normalized === "::1" || normalized === "::" || normalized.startsWith("fc")
    || normalized.startsWith("fd") || normalized.startsWith("fe8") || normalized.startsWith("fe9")
    || normalized.startsWith("fea") || normalized.startsWith("feb") || normalized.startsWith("ff")
    || normalized.startsWith("::ffff:");
}

export async function assertPublicUrl(value: string): Promise<{ url: URL; address: string; family: 4 | 6 }> {
  const url = new URL(value);
  if (!(["http:", "https:"] as string[]).includes(url.protocol)) throw new Error("only http and https URLs are supported");
  if (url.username || url.password) throw new Error("URL credentials are not allowed");
  const addresses = await lookup(url.hostname, { all: true, verbatim: true });
  if (addresses.length === 0 || addresses.some(({ address }) => isPrivateAddress(address))) {
    throw new Error("private, loopback, and link-local source addresses are not allowed");
  }
  const selected = addresses[0]!;
  return { url, address: selected.address, family: selected.family === 6 ? 6 : 4 };
}

type PublicResponse = { url: string; status: number; headers: Headers; text: string };

async function fetchPublic(value: string, redirects = 0): Promise<PublicResponse> {
  if (redirects > 3) throw new Error("source redirected too many times");
  const resolved = await assertPublicUrl(value);
  const dispatcher = new Agent({
    connect: {
      lookup: (_hostname, _options, callback) => callback(null, resolved.address, resolved.family)
    }
  });
  try {
    const response = await fetch(resolved.url, {
      dispatcher,
      redirect: "manual",
      signal: AbortSignal.timeout(config.HTTP_TIMEOUT_MS),
      headers: { "user-agent": "SuncoastResearchCollector/0.1 (+https://suncoast.systems)" }
    });
    if ([301, 302, 303, 307, 308].includes(response.status)) {
      const location = response.headers.get("location");
      await response.body?.cancel();
      if (!location) throw new Error("source redirect omitted location");
      return fetchPublic(new URL(location, resolved.url).toString(), redirects + 1);
    }
    if (!response.ok) throw new Error(`source returned HTTP ${response.status}`);
    return { url: response.url || value, status: response.status, headers: response.headers, text: await response.text() };
  } finally {
    await dispatcher.close();
  }
}

function configuredUrls(context: CollectionContext): string[] {
  const urls = context.queryDefinition.urls;
  if (Array.isArray(urls)) return urls.filter((value): value is string => typeof value === "string");
  const configured = context.connectionConfiguration.url;
  const single = context.queryText || (typeof configured === "string" ? configured : null);
  return single ? [single] : [];
}

async function collectHttp(context: CollectionContext): Promise<CollectedItem[]> {
  const urls = configuredUrls(context);
  if (urls.length === 0) throw new Error("HTTP source requires query_text, configuration.url, or query_definition.urls");
  const items: CollectedItem[] = [];
  for (const value of urls.slice(0, 50)) {
    const response = await fetchPublic(value);
    const mediaType = response.headers.get("content-type")?.split(";", 1)[0] || "application/octet-stream";
    const text = response.text;
    const finalUrl = response.url || value;
    const parsedJson = mediaType.includes("json") ? JSON.parse(text) as unknown : null;
    items.push({
      externalId: finalUrl,
      canonicalUrl: finalUrl,
      title: typeof context.queryDefinition.title === "string" ? context.queryDefinition.title : finalUrl,
      mediaType,
      bodyText: parsedJson === null ? text : null,
      inlinePayload: parsedJson,
      sourceMetadata: {
        http_status: response.status,
        etag: response.headers.get("etag"),
        last_modified: response.headers.get("last-modified")
      },
      publishedAt: null
    });
  }
  return items;
}

function collectManualNote(context: CollectionContext): CollectedItem[] {
  const content = context.queryDefinition.content ?? context.queryText;
  if (typeof content !== "string" || content.trim().length === 0) throw new Error("manual note requires query_definition.content or query_text");
  const title = typeof context.queryDefinition.title === "string" ? context.queryDefinition.title : "Manual research note";
  return [{
    externalId: typeof context.queryDefinition.external_id === "string" ? context.queryDefinition.external_id : null,
    canonicalUrl: null,
    title,
    mediaType: "text/plain",
    bodyText: content,
    inlinePayload: null,
    sourceMetadata: { entered_manually: true },
    publishedAt: new Date().toISOString()
  }];
}

export async function collect(context: CollectionContext): Promise<CollectedItem[]> {
  switch (context.sourceTypeKey) {
    case "manual-note": return collectManualNote(context);
    case "public-web":
    case "public-api":
    case "rss-atom": return collectHttp(context);
    default: throw new Error(`connector ${context.sourceTypeKey} is registered but not implemented by this service version`);
  }
}
