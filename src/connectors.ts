import { createHash } from "node:crypto";
import { lookup } from "node:dns/promises";
import { isIP, type LookupFunction } from "node:net";
import { Agent, fetch, type Headers } from "undici";
import { XMLParser } from "fast-xml-parser";
import { config } from "./config.js";
import { collectGooglePlay } from "./google-play.js";

export type CollectionContext = {
  sourceTypeKey: string;
  connectionConfiguration: Record<string, unknown>;
  queryText: string | null;
  queryDefinition: Record<string, unknown>;
  credentialValue?: string | null;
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

type PublicResponse = { url: string; status: number; headers: Headers; text: string; bytes: number };

async function readLimitedText(response: Awaited<ReturnType<typeof fetch>>): Promise<{ text: string; bytes: number }> {
  const declaredLength = Number(response.headers.get("content-length"));
  if (Number.isFinite(declaredLength) && declaredLength > config.HTTP_MAX_RESPONSE_BYTES) {
    await response.body?.cancel();
    throw new Error(`source response exceeds ${config.HTTP_MAX_RESPONSE_BYTES} bytes`);
  }
  if (!response.body) return { text: "", bytes: 0 };
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    total += value.byteLength;
    if (total > config.HTTP_MAX_RESPONSE_BYTES) {
      await reader.cancel();
      throw new Error(`source response exceeds ${config.HTTP_MAX_RESPONSE_BYTES} bytes`);
    }
    chunks.push(value);
  }
  return { text: Buffer.concat(chunks.map((chunk) => Buffer.from(chunk)), total).toString("utf8"), bytes: total };
}

export function pinnedLookup(address: string, family: 4 | 6): LookupFunction {
  return (_hostname, options, callback) => {
    if (options.all) {
      callback(null, [{ address, family }]);
      return;
    }
    callback(null, address, family);
  };
}

type PublicRequest = { method?: string; headers?: Record<string, string>; body?: string; rejectRedirects?: boolean };

async function fetchPublic(value: string, request: PublicRequest = {}, redirects = 0): Promise<PublicResponse> {
  if (redirects > 3) throw new Error("source redirected too many times");
  const resolved = await assertPublicUrl(value);
  const dispatcher = new Agent({
    connect: {
      lookup: pinnedLookup(resolved.address, resolved.family)
    }
  });
  try {
    const response = await fetch(resolved.url, {
      dispatcher,
      redirect: "manual",
      signal: AbortSignal.timeout(config.HTTP_TIMEOUT_MS),
      method: request.method ?? "GET",
      body: request.body,
      headers: {
        "user-agent": "SuncoastResearchCollector/0.1 (+https://suncoast.systems)",
        ...request.headers,
      }
    });
    if ([301, 302, 303, 307, 308].includes(response.status)) {
      const location = response.headers.get("location");
      await response.body?.cancel();
      if (request.rejectRedirects) throw new Error("source redirect is not allowed for this connector");
      if (!location) throw new Error("source redirect omitted location");
      const nextUrl = new URL(location, resolved.url);
      const sameOrigin = nextUrl.origin === resolved.url.origin;
      const nextRequest = response.status === 303
        ? { method: "GET", headers: sameOrigin ? request.headers : undefined }
        : { ...request, headers: sameOrigin ? request.headers : undefined };
      return fetchPublic(nextUrl.toString(), nextRequest, redirects + 1);
    }
    if (!response.ok) throw new Error(`source returned HTTP ${response.status}`);
    const payload = await readLimitedText(response);
    return { url: response.url || value, status: response.status, headers: response.headers, ...payload };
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

function object(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

function stringMap(value: unknown, label: string): Record<string, string> {
  const result: Record<string, string> = {};
  for (const [key, entry] of Object.entries(object(value))) {
    if (typeof entry !== "string" && typeof entry !== "number" && typeof entry !== "boolean") {
      throw new Error(`${label}.${key} must be a string, number, or boolean`);
    }
    result[key] = String(entry);
  }
  return result;
}

export function valueAtPath(value: unknown, path: string): unknown {
  if (!path.trim()) return value;
  return path.split(".").reduce<unknown>((current, segment) => {
    if (Array.isArray(current) && /^\d+$/.test(segment)) return current[Number(segment)];
    return current && typeof current === "object" ? (current as Record<string, unknown>)[segment] : undefined;
  }, value);
}

export function validateJsonSchema(value: unknown, schemaValue: unknown, path = "response"): void {
  const schema = object(schemaValue);
  if (Object.keys(schema).length === 0) return;
  const type = typeof schema.type === "string" ? schema.type : null;
  const matches = type === null
    || (type === "object" && Boolean(value) && typeof value === "object" && !Array.isArray(value))
    || (type === "array" && Array.isArray(value))
    || (type === "string" && typeof value === "string")
    || (type === "number" && typeof value === "number" && Number.isFinite(value))
    || (type === "integer" && typeof value === "number" && Number.isInteger(value))
    || (type === "boolean" && typeof value === "boolean")
    || (type === "null" && value === null);
  if (!matches) throw new Error(`${path} does not match JSON schema type ${type}`);
  if (Array.isArray(schema.required)) {
    const candidate = object(value);
    for (const required of schema.required) {
      if (typeof required === "string" && !(required in candidate)) throw new Error(`${path}.${required} is required by the response schema`);
    }
  }
  const properties = object(schema.properties);
  const candidate = object(value);
  for (const [key, childSchema] of Object.entries(properties)) {
    if (key in candidate) validateJsonSchema(candidate[key], childSchema, `${path}.${key}`);
  }
  if (Array.isArray(value) && schema.items) {
    value.forEach((entry, index) => validateJsonSchema(entry, schema.items, `${path}[${index}]`));
  }
}

function mappedText(recordValue: unknown, path: unknown): string | null {
  if (typeof path !== "string" || !path.trim()) return null;
  const value = valueAtPath(recordValue, path);
  if (value === null || value === undefined) return null;
  return typeof value === "string" ? value.trim() || null : String(value);
}

export function mapPublicApiRecords(payload: unknown, queryDefinition: Record<string, unknown>, endpoint: string): CollectedItem[] {
  validateJsonSchema(payload, queryDefinition.response_schema);
  const mapping = object(queryDefinition.response);
  const recordsValue = valueAtPath(payload, typeof mapping.records_path === "string" ? mapping.records_path : "");
  const records = Array.isArray(recordsValue) ? recordsValue : recordsValue === undefined || recordsValue === null ? [] : [recordsValue];
  return records.map((entry) => {
    const serialized = JSON.stringify(entry);
    const externalId = mappedText(entry, mapping.id_path)
      ?? createHash("sha256").update(serialized).digest("hex");
    const content = mappedText(entry, mapping.content_path);
    return {
      externalId,
      canonicalUrl: mappedText(entry, mapping.url_path),
      title: mappedText(entry, mapping.title_path) ?? `API record ${externalId}`,
      mediaType: "application/json",
      bodyText: content ?? serialized,
      inlinePayload: entry,
      sourceMetadata: { provider: "public-api", endpoint },
      publishedAt: mappedText(entry, mapping.published_at_path),
    };
  });
}

const xmlParser = new XMLParser({ ignoreAttributes: false, attributeNamePrefix: "@_", textNodeName: "#text", trimValues: true });

export function parseSourceResponse(textValue: string, requestedFormat: unknown, contentType = ""): { format: "json" | "xml" | "text"; value: unknown } {
  const requested = ["json", "xml", "text"].includes(String(requestedFormat)) ? String(requestedFormat) : "auto";
  const normalizedType = contentType.toLowerCase();
  const format = requested !== "auto" ? requested
    : normalizedType.includes("json") ? "json"
      : normalizedType.includes("xml") || normalizedType.includes("rss") || normalizedType.includes("atom") ? "xml"
        : "text";
  if (format === "json") return { format, value: JSON.parse(textValue) };
  if (format === "xml") return { format, value: xmlParser.parse(textValue) as unknown };
  return { format: "text", value: textValue };
}

function textResponseItem(textValue: string, endpoint: string, mediaType = "text/plain"): CollectedItem {
  const externalId = createHash("sha256").update(`${endpoint}\n${textValue}`).digest("hex");
  return {
    externalId,
    canonicalUrl: endpoint,
    title: `Text response from ${new URL(endpoint).hostname}`,
    mediaType,
    bodyText: textValue,
    inlinePayload: null,
    sourceMetadata: { provider: "public-api", endpoint, response_format: "text" },
    publishedAt: null,
  };
}

function requestAuthentication(context: CollectionContext, url: URL, headers: Record<string, string>, oauthToken: string | null): void {
  const auth = object(context.connectionConfiguration.auth);
  const type = typeof auth.type === "string" ? auth.type : "none";
  if (type === "none") return;
  if (type === "oauth2-client-credentials") {
    if (!oauthToken) throw new Error("OAuth 2 token request returned no access token");
    headers.authorization = `Bearer ${oauthToken}`;
    return;
  }
  if (!context.credentialValue) throw new Error(`${type} authentication requires a Vault credential`);
  if (type === "bearer") {
    headers.authorization = `Bearer ${context.credentialValue}`;
    return;
  }
  if (type === "basic") {
    const username = typeof auth.username === "string" ? auth.username : "";
    if (!username) throw new Error("basic authentication requires a username");
    headers.authorization = `Basic ${Buffer.from(`${username}:${context.credentialValue}`).toString("base64")}`;
    return;
  }
  if (type === "api-key") {
    const name = typeof auth.api_key_name === "string" ? auth.api_key_name.trim() : "";
    if (!name) throw new Error("API key authentication requires a header or parameter name");
    if (auth.api_key_location === "query") url.searchParams.set(name, context.credentialValue);
    else headers[name] = context.credentialValue;
    return;
  }
  throw new Error(`unsupported authentication type ${type}`);
}

async function oauthClientCredentialsToken(context: CollectionContext): Promise<string | null> {
  const auth = object(context.connectionConfiguration.auth);
  if (auth.type !== "oauth2-client-credentials") return null;
  if (!context.credentialValue) throw new Error("OAuth 2 client credentials require a Vault client secret");
  const tokenUrl = typeof auth.token_url === "string" ? auth.token_url : "";
  const clientId = typeof auth.client_id === "string" ? auth.client_id : "";
  if (!tokenUrl || !clientId) throw new Error("OAuth 2 client credentials require token_url and client_id");
  const parameters = new URLSearchParams({
    grant_type: "client_credentials",
    client_id: clientId,
    client_secret: context.credentialValue,
  });
  if (typeof auth.scopes === "string" && auth.scopes.trim()) parameters.set("scope", auth.scopes.trim());
  if (typeof auth.audience === "string" && auth.audience.trim()) parameters.set("audience", auth.audience.trim());
  const response = await fetchPublic(tokenUrl, {
    method: "POST",
    headers: { accept: "application/json", "content-type": "application/x-www-form-urlencoded" },
    body: parameters.toString(),
  });
  const payload = JSON.parse(response.text) as unknown;
  const accessToken = object(payload).access_token;
  if (typeof accessToken !== "string" || !accessToken) throw new Error("OAuth 2 token response omitted access_token");
  return accessToken;
}

function positiveInteger(value: unknown, fallback: number, maximum: number): number {
  const parsed = Number(value);
  return Number.isInteger(parsed) && parsed > 0 ? Math.min(parsed, maximum) : fallback;
}

async function collectPublicApi(context: CollectionContext): Promise<CollectedItem[]> {
  const configuration = context.connectionConfiguration;
  const endpoint = typeof configuration.endpoint === "string" ? configuration.endpoint : context.queryText;
  if (!endpoint) throw new Error("public API source requires configuration.endpoint");
  const protocol = configuration.protocol === "graphql" ? "graphql" : "rest";
  const responseFormat = protocol === "graphql" ? "json" : String(configuration.response_format ?? "auto");
  const method = protocol === "graphql" ? "POST" : String(configuration.method ?? "GET").toUpperCase();
  if (!(["GET", "POST", "PUT", "PATCH"] as string[]).includes(method)) throw new Error(`unsupported public API method ${method}`);
  const baseHeaders = stringMap(configuration.headers, "headers");
  const forbidden = Object.keys(baseHeaders).find((key) => ["authorization", "proxy-authorization", "cookie", "set-cookie", "x-api-key"].includes(key.toLowerCase()));
  if (forbidden) throw new Error(`${forbidden} must be supplied through Vault-backed authentication`);
  const queryParameters = stringMap(configuration.query_parameters, "query_parameters");
  const pagination = object(configuration.pagination);
  const paginationType = typeof pagination.type === "string" ? pagination.type : "none";
  const pageSize = positiveInteger(pagination.page_size, 50, 500);
  const maxPages = positiveInteger(pagination.max_pages, 1, 20);
  const delayMs = Math.min(10_000, Math.max(0, Number(object(configuration.rate_limit).delay_ms) || 0));
  const items: CollectedItem[] = [];
  let cursor: string | null = null;
  let responseBytes = 0;
  const oauthToken = await oauthClientCredentialsToken(context);

  for (let pageIndex = 0; pageIndex < maxPages; pageIndex += 1) {
    const url = new URL(endpoint);
    for (const [key, value] of Object.entries(queryParameters)) url.searchParams.set(key, value);
    const accepted = responseFormat === "xml" ? "application/xml, text/xml;q=0.9"
      : responseFormat === "text" ? "text/plain, text/*;q=0.9"
        : responseFormat === "auto" ? "application/json, application/xml;q=0.9, text/plain;q=0.8, */*;q=0.5"
          : "application/json";
    const headers: Record<string, string> = { accept: accepted, ...baseHeaders };
    requestAuthentication(context, url, headers, oauthToken);
    const pageParameter = typeof pagination.page_parameter === "string" ? pagination.page_parameter : paginationType === "offset" ? "offset" : "page";
    const sizeParameter = typeof pagination.page_size_parameter === "string" ? pagination.page_size_parameter : "limit";
    const cursorParameter = typeof pagination.cursor_parameter === "string" ? pagination.cursor_parameter : "cursor";
    const pagingValues: Record<string, unknown> = {};
    if (paginationType === "page") pagingValues[pageParameter] = pageIndex + 1;
    if (paginationType === "offset") pagingValues[pageParameter] = pageIndex * pageSize;
    if (paginationType === "cursor" && cursor) pagingValues[cursorParameter] = cursor;
    if (paginationType !== "none") pagingValues[sizeParameter] = pageSize;

    let body: string | undefined;
    if (protocol === "graphql") {
      const query = typeof context.queryDefinition.graphql_query === "string" ? context.queryDefinition.graphql_query : "";
      if (!query.trim()) throw new Error("GraphQL collection requires query_definition.graphql_query");
      headers["content-type"] = "application/json";
      body = JSON.stringify({ query, variables: { ...object(context.queryDefinition.variables), ...pagingValues } });
    } else {
      if (method === "GET") {
        for (const [key, value] of Object.entries(pagingValues)) url.searchParams.set(key, String(value));
      } else {
        headers["content-type"] = "application/json";
        body = JSON.stringify({ ...object(context.queryDefinition.request_body), ...pagingValues });
      }
    }
    const response = await fetchPublic(url.toString(), { method, headers, body });
    responseBytes += response.bytes;
    if (responseBytes > config.HTTP_MAX_RUN_BYTES) throw new Error(`public API run exceeds ${config.HTTP_MAX_RUN_BYTES} response bytes`);
    const parsed = parseSourceResponse(response.text, responseFormat, response.headers.get("content-type") ?? "");
    const payload = parsed.value;
    const graphQlErrors = protocol === "graphql" ? object(payload).errors : undefined;
    if (Array.isArray(graphQlErrors) && graphQlErrors.length > 0) throw new Error("GraphQL API returned errors");
    const pageItems = parsed.format === "text"
      ? [textResponseItem(response.text, endpoint, response.headers.get("content-type")?.split(";", 1)[0] || "text/plain")]
      : mapPublicApiRecords(payload, context.queryDefinition, endpoint).map((item) => ({
        ...item,
        mediaType: parsed.format === "xml" ? "application/xml" : item.mediaType,
        sourceMetadata: { ...item.sourceMetadata, response_format: parsed.format },
      }));
    items.push(...pageItems);
    if (paginationType === "none") break;
    if (paginationType === "cursor") {
      const nextPath = typeof pagination.next_cursor_path === "string" ? pagination.next_cursor_path : "next_cursor";
      const next = valueAtPath(payload, nextPath);
      const nextCursor = typeof next === "string" || typeof next === "number" ? String(next) : null;
      if (!nextCursor || nextCursor === cursor) break;
      cursor = nextCursor;
    } else if (pageItems.length < pageSize) break;
    if (delayMs > 0 && pageIndex + 1 < maxPages) await new Promise((resolve) => setTimeout(resolve, delayMs));
  }
  return items;
}

async function collectHttp(context: CollectionContext): Promise<CollectedItem[]> {
  const urls = configuredUrls(context);
  if (urls.length === 0) throw new Error("HTTP source requires query_text, configuration.url, or query_definition.urls");
  const items: CollectedItem[] = [];
  const baseHeaders = stringMap(context.connectionConfiguration.headers, "headers");
  const forbidden = Object.keys(baseHeaders).find((key) => ["authorization", "proxy-authorization", "cookie", "set-cookie", "x-api-key"].includes(key.toLowerCase()));
  if (forbidden) throw new Error(`${forbidden} must be supplied through Vault-backed authentication`);
  const oauthToken = await oauthClientCredentialsToken(context);
  for (const value of urls.slice(0, 50)) {
    const url = new URL(value);
    const headers: Record<string, string> = { accept: "text/html, application/xhtml+xml, application/json;q=0.8, text/plain;q=0.7, */*;q=0.5", ...baseHeaders };
    requestAuthentication(context, url, headers, oauthToken);
    const response = await fetchPublic(url.toString(), { headers });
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

function normalizedTranscript(value: string): string {
  return value
    .replace(/^WEBVTT[^\n]*\n+/i, "")
    .replace(/^\d+\s*$/gm, "")
    .replace(/^\d{2}:\d{2}(?::\d{2})?[.,]\d{3}\s+-->\s+\d{2}:\d{2}(?::\d{2})?[.,]\d{3}.*$/gm, "")
    .replace(/<[^>]+>/g, "")
    .replace(/\n{3,}/g, "\n\n")
    .trim();
}

async function collectPublicVideo(context: CollectionContext): Promise<CollectedItem[]> {
  const configuration = context.connectionConfiguration;
  const videoUrl = typeof configuration.video_url === "string" ? configuration.video_url : context.queryText;
  if (!videoUrl) throw new Error("video source requires configuration.video_url");
  await assertPublicUrl(videoUrl);
  const mode = String(configuration.transcript_mode ?? "provided");
  const title = typeof context.queryDefinition.title === "string" && context.queryDefinition.title.trim()
    ? context.queryDefinition.title.trim() : `Video transcript from ${new URL(videoUrl).hostname}`;
  let transcript: string | null = null;
  let provider = mode;
  if (mode === "provided") {
    transcript = typeof context.queryDefinition.transcript === "string" ? context.queryDefinition.transcript.trim() : "";
    if (!transcript) throw new Error("provided transcript is empty");
  } else if (mode === "transcript-url") {
    const transcriptUrl = typeof context.queryDefinition.transcript_url === "string" ? context.queryDefinition.transcript_url : "";
    if (!transcriptUrl) throw new Error("transcript URL is required");
    const response = await fetchPublic(transcriptUrl, { headers: { accept: "text/plain, text/vtt, application/x-subrip, application/json, application/xml" } });
    const parsed = parseSourceResponse(response.text, context.queryDefinition.transcript_response_format, response.headers.get("content-type") ?? "");
    const path = typeof context.queryDefinition.transcript_text_path === "string" ? context.queryDefinition.transcript_text_path : "text";
    transcript = parsed.format === "text" ? normalizedTranscript(response.text) : mappedText(parsed.value, path);
  } else if (mode === "transcription-api") {
    const endpoint = typeof configuration.transcript_endpoint === "string" ? configuration.transcript_endpoint : "";
    if (!endpoint) throw new Error("transcription API endpoint is required");
    const url = new URL(endpoint);
    const headers: Record<string, string> = { accept: "application/json, application/xml, text/plain", "content-type": "application/json", ...stringMap(configuration.headers, "headers") };
    const oauthToken = await oauthClientCredentialsToken(context);
    requestAuthentication(context, url, headers, oauthToken);
    const response = await fetchPublic(url.toString(), { method: "POST", headers, body: JSON.stringify({ url: videoUrl, language: context.queryDefinition.language ?? null }) });
    const parsed = parseSourceResponse(response.text, context.queryDefinition.transcript_response_format, response.headers.get("content-type") ?? "");
    const path = typeof context.queryDefinition.transcript_text_path === "string" ? context.queryDefinition.transcript_text_path : "text";
    transcript = parsed.format === "text" ? normalizedTranscript(response.text) : mappedText(parsed.value, path);
  } else if (mode !== "openwebui") {
    throw new Error(`unsupported transcript mode ${mode}`);
  }
  if (mode !== "openwebui" && !transcript) throw new Error("transcription source returned no transcript text");
  return [{
    externalId: videoUrl,
    canonicalUrl: videoUrl,
    title,
    mediaType: mode === "openwebui" ? "application/vnd.suncoast.video-pending-transcript+json" : "text/plain",
    bodyText: transcript,
    inlinePayload: mode === "openwebui" ? { video_url: videoUrl, language: context.queryDefinition.language ?? null } : null,
    sourceMetadata: { provider: "public-video", video_url: videoUrl, transcript_provider: provider, transcript_pending: mode === "openwebui" },
    publishedAt: null,
  }];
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

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

function text(value: unknown): string | null {
  return typeof value === "string" && value.trim() ? value.trim() : null;
}

function number(value: unknown): number | null {
  const parsed = typeof value === "number" ? value : typeof value === "string" ? Number(value) : Number.NaN;
  return Number.isFinite(parsed) ? parsed : null;
}

function stripHtml(value: string): string {
  return value.replace(/<[^>]+>/g, " ").replace(/&quot;/g, '"').replace(/&#x27;|&#39;/g, "'")
    .replace(/&amp;/g, "&").replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/\s+/g, " ").trim();
}

export function discoverLinks(body: string, baseUrl: string, maximum = 40): string[] {
  const found = new Set<string>();
  const hrefPattern = /\bhref\s*=\s*["']([^"']+)["']/gi;
  for (const match of body.matchAll(hrefPattern)) {
    try {
      const url = new URL(match[1]!, baseUrl);
      if (!(url.protocol === "http:" || url.protocol === "https:")) continue;
      url.hash = "";
      for (const key of [...url.searchParams.keys()]) {
        if (/^(utm_|fbclid$|gclid$)/i.test(key)) url.searchParams.delete(key);
      }
      found.add(url.toString());
      if (found.size >= maximum) break;
    } catch {
      // Ignore malformed or non-web links discovered in source markup.
    }
  }
  return [...found];
}

export function parseAppleSearchPayload(payload: unknown, targetName: string): CollectedItem[] {
  const results = Array.isArray(record(payload).results) ? record(payload).results as unknown[] : [];
  return results.map((raw) => {
    const item = record(raw);
    const trackId = String(item.trackId ?? item.collectionId ?? "");
    const name = text(item.trackName) ?? text(item.collectionName) ?? "Apple application";
    const price = number(item.price);
    const formattedPrice = text(item.formattedPrice) ?? (price === 0 ? "Free" : price === null ? "Unknown" : String(price));
    const description = text(item.description) ?? "";
    const genres = Array.isArray(item.genres) ? item.genres.filter((value): value is string => typeof value === "string") : [];
    const canonicalUrl = text(item.trackViewUrl);
    const body = [
      `Product: ${name}`,
      `Developer: ${text(item.artistName) ?? "Unknown"}`,
      `Price: ${formattedPrice}`,
      `Currency: ${text(item.currency) ?? "Unknown"}`,
      `Rating: ${number(item.averageUserRating) ?? "Unknown"}`,
      `Rating count: ${number(item.userRatingCount) ?? 0}`,
      `Version: ${text(item.version) ?? "Unknown"}`,
      `Categories: ${genres.join(", ") || "Unknown"}`,
      `Matched research target: ${targetName}`,
      description
    ].filter(Boolean).join("\n");
    return {
      externalId: `apple-app:${trackId}:listing`,
      canonicalUrl,
      title: name,
      mediaType: "application/vnd.suncoast.software-listing+json",
      bodyText: body,
      inlinePayload: null,
      sourceMetadata: {
        provider: "apple-app-store", record_kind: "listing", track_id: trackId,
        developer: text(item.artistName), bundle_id: text(item.bundleId), price,
        formatted_price: formattedPrice, currency: text(item.currency),
        rating: number(item.averageUserRating), rating_count: number(item.userRatingCount),
        version: text(item.version), genres, target_name: targetName
      },
      publishedAt: text(item.currentVersionReleaseDate) ?? text(item.releaseDate)
    };
  }).filter((item) => !item.externalId.endsWith("::listing"));
}

export function parseAppleReviewPayload(payload: unknown, trackId: string, appName: string, targetName: string, reviewOnly = false): CollectedItem[] {
  const feed = record(record(payload).feed);
  const entries = Array.isArray(feed.entry) ? feed.entry : [];
  return entries.flatMap((raw) => {
    const entry = record(raw);
    const content = text(record(entry.content).label);
    const reviewId = text(record(entry.id).label);
    if (!content || !reviewId) return [];
    const title = text(record(entry.title).label) ?? `Review of ${appName}`;
    const author = text(record(record(entry.author).name).label);
    const rating = number(record(entry["im:rating"]).label);
    return [{
      externalId: `apple-app:${trackId}:review:${reviewId}`,
      canonicalUrl: text(record(record(entry.link).attributes).href) ?? text(record(entry.link).href),
      title,
      mediaType: "application/vnd.suncoast.software-review+json",
      bodyText: reviewOnly ? content : [`Review of ${appName}`, `Rating: ${rating ?? "Unknown"}`, `Author: ${author ?? "Unknown"}`, content].join("\n"),
      inlinePayload: null,
      sourceMetadata: {
        provider: "apple-app-store", record_kind: "review", track_id: trackId,
        app_name: appName, review_id: reviewId, author, rating, target_name: targetName
      },
      publishedAt: text(record(entry.updated).label)
    }];
  });
}

export async function collectAppleAppStore(
  context: CollectionContext,
  request: (url: string) => Promise<{ text: string }> = fetchPublic,
): Promise<CollectedItem[]> {
  const query = context.queryDefinition;
  const extraction = record(query.ai_extraction);
  const reviewOnly = extraction.enabled === true && extraction.profile === "review-v1";
  const pin = reviewOnly ? query.track_id : undefined;
  if (pin !== undefined && (typeof pin !== "string" || !/^[0-9]{1,20}$/.test(pin))) {
    throw new Error("Apple track_id must be a string of 1 to 20 digits");
  }
  const targetName = text(query.target_name) ?? text(context.queryText) ?? pin;
  if (!targetName) throw new Error("Apple App Store collection requires a target name or query text");
  const country = (text(query.country) ?? "us").toLowerCase().replace(/[^a-z]/g, "").slice(0, 2) || "us";
  const limit = Math.min(50, Math.max(1, number(query.limit) ?? 20));
  const reviewLimit = Math.trunc(Math.min(100, Math.max(0, number(query.review_limit) ?? 25)));
  if (reviewOnly && !reviewLimit) throw new Error("Review analysis requires a positive review_limit");
  const search = await request(pin
    ? `https://itunes.apple.com/lookup?id=${pin}&country=${country}&entity=software`
    : `https://itunes.apple.com/search?term=${encodeURIComponent(targetName)}&country=${country}&entity=software&limit=${limit}`);
  const minRatings = query.min_rating_count === undefined ? null : query.min_rating_count;
  const maxRating = query.max_rating === undefined ? null : query.max_rating;
  const maxApps = query.max_apps === undefined ? 10 : query.max_apps;
  if ((minRatings !== null && (typeof minRatings !== "number" || !Number.isSafeInteger(minRatings) || minRatings < 0)) ||
      (maxRating !== null && (typeof maxRating !== "number" || !Number.isFinite(maxRating) || maxRating < 1 || maxRating > 5)) ||
      typeof maxApps !== "number" || !Number.isInteger(maxApps) || maxApps < 1 || maxApps > 25) {
    throw new Error("invalid Apple marketplace filter");
  }
  if (query.min_downloads !== undefined) throw new Error("Apple does not publish download counts; use min_rating_count instead");
  const candidates = parseAppleSearchPayload(JSON.parse(search.text), targetName)
    .filter((item) => !pin || item.sourceMetadata.track_id === pin);
  const listings = candidates.filter(item => {
    const rating = item.sourceMetadata.rating, count = item.sourceMetadata.rating_count;
    return (minRatings === null || typeof count === "number" && count >= minRatings) &&
      (maxRating === null || typeof rating === "number" && rating >= 1 && rating <= maxRating);
  });
  for (const item of listings) Object.assign(item.sourceMetadata, { country, app_name:item.title,
    app_rating:item.sourceMetadata.rating, app_rating_count:item.sourceMetadata.rating_count,
    downloads_lower_bound:null, audience_measure:"rating-count-proxy" });
  if (pin && !candidates.length) throw new Error(`Apple app ${pin} unavailable in ${country}`);
  const batches: CollectedItem[][] = [];
  let remaining = reviewLimit;
  let failed = 0;
  for (const listing of listings.slice(0, maxApps)) {
    if (!remaining || (reviewOnly && batches.length >= reviewLimit)) break;
    const trackId = String(listing.sourceMetadata.track_id ?? "");
    if (!trackId) continue;
    try {
      const response = await request(`https://itunes.apple.com/${country}/rss/customerreviews/id=${encodeURIComponent(trackId)}/sortBy=mostRecent/json`);
      const parsed = parseAppleReviewPayload(JSON.parse(response.text), trackId, listing.title ?? "Application", targetName, reviewOnly);
      if (!parsed.length) continue;
      for (const item of parsed) {
        if (reviewOnly) item.canonicalUrl ??= listing.canonicalUrl;
        Object.assign(item.sourceMetadata, { country, app_rating:listing.sourceMetadata.rating,
          app_rating_count:listing.sourceMetadata.rating_count, downloads_lower_bound:null,
          audience_measure:"rating-count-proxy" });
      }
      batches.push(parsed.slice(0, remaining));
      if (!reviewOnly) remaining = Math.max(0, remaining - parsed.length);
    } catch (error) {
      failed++;
      console.warn(`[research-collection-service] Apple reviews unavailable for ${trackId}:`, error instanceof Error ? error.message : error);
    }
  }
  if (!reviewOnly) return [...listings, ...batches.flat()];
  if (failed && !batches.length) throw new Error("Apple review feeds unavailable. No reviews collected");
  // Keep the global limit while giving more than the first search hit a voice.
  const reviews: CollectedItem[] = [];
  for (let i = 0; reviews.length < reviewLimit && batches.some((batch) => batch[i]); i++) {
    for (const batch of batches) {
      const review = batch[i];
      if (review && reviews.length < reviewLimit) reviews.push(review);
    }
  }
  return query.include_listings === true ? [...listings.slice(0, maxApps), ...reviews] : reviews;
}

export function parseHackerNewsPayload(payload: unknown, targetName: string): CollectedItem[] {
  const hits = Array.isArray(record(payload).hits) ? record(payload).hits as unknown[] : [];
  return hits.flatMap((raw) => {
    const hit = record(raw);
    const objectId = text(hit.objectID);
    const title = text(hit.title) ?? text(hit.story_title) ?? `Discussion mentioning ${targetName}`;
    const content = text(hit.story_text) ?? text(hit.comment_text) ?? title;
    if (!objectId || !content) return [];
    const storyId = text(hit.story_id) ?? objectId;
    const url = text(hit.url) ?? text(hit.story_url) ?? `https://news.ycombinator.com/item?id=${storyId}`;
    return [{
      externalId: `hacker-news:${objectId}`,
      canonicalUrl: url,
      title,
      mediaType: "application/vnd.suncoast.community-post+json",
      bodyText: [`Discussion target: ${targetName}`, `Title: ${title}`, stripHtml(content)].join("\n"),
      inlinePayload: null,
      sourceMetadata: {
        provider: "hacker-news", record_kind: hit.comment_text ? "comment" : "story",
        object_id: objectId, story_id: storyId, author: text(hit.author),
        points: number(hit.points), comment_count: number(hit.num_comments), target_name: targetName
      },
      publishedAt: text(hit.created_at)
    }];
  });
}

async function collectHackerNews(context: CollectionContext): Promise<CollectedItem[]> {
  const targetName = text(context.queryDefinition.target_name) ?? context.queryText;
  if (!targetName) throw new Error("Hacker News collection requires a target name or query text");
  const limit = Math.min(100, Math.max(1, number(context.queryDefinition.limit) ?? 30));
  const response = await fetchPublic(`https://hn.algolia.com/api/v1/search_by_date?query=${encodeURIComponent(targetName)}&hitsPerPage=${limit}`);
  return parseHackerNewsPayload(JSON.parse(response.text), targetName);
}

export async function collect(context: CollectionContext): Promise<CollectedItem[]> {
  switch (context.sourceTypeKey) {
    case "manual-note": return collectManualNote(context);
    case "apple-app-store": return collectAppleAppStore(context);
    case "google-play": {
      if (context.credentialValue) throw new Error("Google Play public storefront does not use credentials");
      if (context.connectionConfiguration.provider !== undefined && context.connectionConfiguration.provider !== "public-storefront") throw new Error("unsupported Google Play provider");
      let bytes = 0, requests = 0;
      return collectGooglePlay(context, async (url) => {
        if (requests++ > 0) await new Promise(resolve => setTimeout(resolve, 500));
        const response = await fetchPublic(url, { headers: { accept: "text/html, text/plain" }, rejectRedirects: true });
        bytes += response.bytes;
        if (bytes > config.HTTP_MAX_RUN_BYTES) throw new Error("Google Play run exceeds response byte limit");
        return response;
      });
    }
    case "hacker-news": return collectHackerNews(context);
    case "public-api": return collectPublicApi(context);
    case "public-video": return collectPublicVideo(context);
    case "public-web":
    case "rss-atom": return collectHttp(context);
    default: throw new Error(`connector ${context.sourceTypeKey} is registered but not implemented by this service version`);
  }
}

