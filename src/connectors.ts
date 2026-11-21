import { lookup } from "node:dns/promises";
import { isIP, type LookupFunction } from "node:net";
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

export function pinnedLookup(address: string, family: 4 | 6): LookupFunction {
  return (_hostname, options, callback) => {
    if (options.all) {
      callback(null, [{ address, family }]);
      return;
    }
    callback(null, address, family);
  };
}

async function fetchPublic(value: string, redirects = 0): Promise<PublicResponse> {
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

export function parseAppleReviewPayload(payload: unknown, trackId: string, appName: string, targetName: string): CollectedItem[] {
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
      canonicalUrl: text(record(entry.link).href),
      title,
      mediaType: "application/vnd.suncoast.software-review+json",
      bodyText: [`Review of ${appName}`, `Rating: ${rating ?? "Unknown"}`, `Author: ${author ?? "Unknown"}`, content].join("\n"),
      inlinePayload: null,
      sourceMetadata: {
        provider: "apple-app-store", record_kind: "review", track_id: trackId,
        app_name: appName, review_id: reviewId, author, rating, target_name: targetName
      },
      publishedAt: text(record(entry.updated).label)
    }];
  });
}

async function collectAppleAppStore(context: CollectionContext): Promise<CollectedItem[]> {
  const targetName = text(context.queryDefinition.target_name) ?? context.queryText;
  if (!targetName) throw new Error("Apple App Store collection requires a target name or query text");
  const country = (text(context.queryDefinition.country) ?? "us").toLowerCase().replace(/[^a-z]/g, "").slice(0, 2) || "us";
  const limit = Math.min(50, Math.max(1, number(context.queryDefinition.limit) ?? 20));
  const reviewLimit = Math.min(100, Math.max(0, number(context.queryDefinition.review_limit) ?? 25));
  const search = await fetchPublic(`https://itunes.apple.com/search?term=${encodeURIComponent(targetName)}&country=${country}&entity=software&limit=${limit}`);
  const listings = parseAppleSearchPayload(JSON.parse(search.text), targetName);
  const reviews: CollectedItem[] = [];
  for (const listing of listings.slice(0, 10)) {
    if (reviews.length >= reviewLimit) break;
    const trackId = String(listing.sourceMetadata.track_id ?? "");
    if (!trackId) continue;
    try {
      const response = await fetchPublic(`https://itunes.apple.com/${country}/rss/customerreviews/id=${encodeURIComponent(trackId)}/sortBy=mostRecent/json`);
      const parsed = parseAppleReviewPayload(JSON.parse(response.text), trackId, listing.title ?? "Application", targetName);
      reviews.push(...parsed.slice(0, Math.max(0, reviewLimit - reviews.length)));
    } catch (error) {
      console.warn(`[research-collection-service] Apple reviews unavailable for ${trackId}:`, error instanceof Error ? error.message : error);
    }
  }
  return [...listings, ...reviews];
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
    case "hacker-news": return collectHackerNews(context);
    case "public-web":
    case "public-api":
    case "rss-atom": return collectHttp(context);
    default: throw new Error(`connector ${context.sourceTypeKey} is registered but not implemented by this service version`);
  }
}
