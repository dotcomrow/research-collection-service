import { parse, defaultTreeAdapter, type DefaultTreeAdapterTypes } from "parse5";
import type { CollectionContext, CollectedItem } from "./connectors.js";

const origin = "https://play.google.com";
const userAgent = "SuncoastResearchCollector";
const packagePattern = /^[A-Za-z][A-Za-z0-9_]*(?:\.[A-Za-z][A-Za-z0-9_]*)+$/;
const categoryPattern = /^[A-Z][A-Z0-9_]{1,49}$/;
const countryPattern = /^[a-z]{2}$/;
const packageId = (value: unknown): value is string =>
  typeof value === "string" && value.length <= 255 && packagePattern.test(value);
const str = (v: unknown): string | null => typeof v === "string" && v.trim() ? v.trim() : null;
const obj = (v: unknown): Record<string, unknown> => v && typeof v === "object" && !Array.isArray(v) ? v as Record<string, unknown> : {};
const num = (v: unknown): number | null =>
  (typeof v === "number" || typeof v === "string" && v.trim() !== "") && Number.isFinite(Number(v)) ? Number(v) : null;
const integer = (v: unknown): number | null => {
  const n = num(v);
  return n !== null && Number.isSafeInteger(n) && n >= 0 ? n : null;
};
function bounded(v: unknown, fallback: number, low: number, high: number, label: string) {
  if (v === undefined) return fallback;
  if (typeof v !== "number" || !Number.isInteger(v) || v < low || v > high) throw new Error("invalid Google Play " + label);
  return v;
}

type HtmlNode = { tag: string; attr: Record<string, unknown>; children: HtmlNode[]; text?: string };
type StorefrontDocument = { tree: HtmlNode[]; jsonLd: string[] };
const ignoredElements = new Set(["style", "noscript", "template", "iframe", "object", "embed"]);

/** Parse untrusted HTML as inert data; never execute, serialize, or reparse markup.
 * Collect JSON-LD from actual HTML script nodes only, and exclude non-rendered
 * nodes from the evidence tree. HTML parsing does not process XML DTD entities.
 */
function parseStorefront(html: string): StorefrontDocument {
  const jsonLd: string[] = [];
  let nodeCount = 0;
  const visit = (children: DefaultTreeAdapterTypes.ChildNode[], depth: number): HtmlNode[] => {
    if (depth > 128) throw new Error("Google Play document exceeds nesting limit");
    const result: HtmlNode[] = [];
    for (const node of children) {
      if (++nodeCount > 200000) throw new Error("Google Play document exceeds node limit");
      if (defaultTreeAdapter.isTextNode(node)) {
        result.push({ tag: "#text", attr: {}, children: [], text: node.value });
        continue;
      }
      // Comments, doctypes, and foreign content are not listing/review evidence.
      if (!defaultTreeAdapter.isElementNode(node) || node.namespaceURI !== "http://www.w3.org/1999/xhtml") continue;
      const tag = node.tagName;
      const attr = Object.fromEntries(node.attrs.filter(a => !a.namespace).map(a => [a.name, a.value]));
      if (tag === "script") {
        if (attr.type?.trim().toLowerCase() === "application/ld+json") {
          jsonLd.push(node.childNodes.filter(defaultTreeAdapter.isTextNode).map(n => n.value).join(""));
        }
        continue;
      }
      if (ignoredElements.has(tag) || Object.hasOwn(attr, "hidden")) continue;
      result.push({ tag, attr, children: visit(node.childNodes, depth + 1) });
    }
    return result;
  };
  const document = parse(html, { scriptingEnabled: true });
  return { tree: visit(document.childNodes, 0), jsonLd };
}

function* walk(items: HtmlNode[], parent?: HtmlNode): Generator<{ node: HtmlNode; parent: HtmlNode | undefined }> {
  for (const node of items) {
    yield { node, parent };
    yield* walk(node.children, node);
  }
}

const hasClass = (node: HtmlNode, name: string) => String(node.attr.class ?? "").split(/\s+/).includes(name);
const content = (n: HtmlNode): string => n.tag === "#text" ? n.text ?? "" : n.tag === "br" ? "\n" : n.children.map(content).join("");
const first = (items: HtmlNode[], predicate: (node: HtmlNode) => boolean): HtmlNode | undefined => {
  for (const { node } of walk(items)) if (predicate(node)) return node;
  return undefined;
};

function publicAppUrl(id: string, country: string): URL {
  const url = new URL("/store/apps/details", origin);
  url.searchParams.set("id", id);
  url.searchParams.set("gl", country);
  // Stable English display labels/dates; the requested country remains explicit.
  url.searchParams.set("hl", "en");
  return url;
}

// Play emits both /store/apps/details?id=... and
// /store/apps/details/App_Name?id=... in public HTML. Treat the package ID as
// the identity, never the cosmetic slug. Requests still use publicAppUrl so
// discovered URLs are not followed directly.
function publicListingPackage(value: string): string | null {
  try {
    const url = new URL(value, origin);
    if (url.origin !== origin || url.username || url.password) return null;
    if (!/^\/store\/apps\/details(?:\/[^/]+)?$/.test(url.pathname)) return null;
    const ids = url.searchParams.getAll("id");
    const id = ids.length === 1 ? ids[0] : null;
    return packageId(id) ? id : null;
  } catch { return null; }
}

export function parsePlayDownloadBand(label: unknown): number | null {
  if (typeof label !== "string") return null;
  const match = /^(\d+(?:,\d{3})*(?:\.\d+)?)\s*([KMBT]?)\s*\+$/i.exec(label.trim());
  if (!match) return null;
  const factor: Record<string, number> = { "": 1, K: 1e3, M: 1e6, B: 1e9, T: 1e12 };
  const value = Number(match[1]!.replace(/,/g, "")) * factor[match[2]!.toUpperCase()]!;
  return Number.isSafeInteger(value) && value >= 0 ? value : null;
}

export function discoverGooglePlayPackageIds(html: string, maximum: number): string[] {
  const found = new Set<string>();
  for (const { node } of walk(parseStorefront(html).tree)) {
    if (node.tag !== "a" || typeof node.attr.href !== "string") continue;
    const id = publicListingPackage(node.attr.href);
    if (id !== null) found.add(id);
    if (found.size >= maximum) break;
  }
  return [...found];
}

function jsonLdApplication(blocks: string[], id: string): Record<string, unknown> {
  const candidates: Record<string, unknown>[] = [];
  const visit = (value: unknown) => {
    if (Array.isArray(value)) { for (const x of value) visit(x); return; }
    const v = obj(value);
    const types = Array.isArray(v["@type"]) ? v["@type"] : [v["@type"]];
    if (types.includes("SoftwareApplication")) candidates.push(v);
    if (Array.isArray(v["@graph"])) visit(v["@graph"]);
  };
  for (const block of blocks) {
    try { visit(JSON.parse(block)); } catch { /* a malformed block is not evidence */ }
  }
  const matching = candidates.find(v => {
    if (!str(v.name) || !str(v.url)) return false;
    return publicListingPackage(String(v.url)) === id;
  });
  if (!matching) throw new Error("Google Play page omitted a matching public SoftwareApplication listing");
  return matching;
}

const months = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];
function reviewDate(display: string | null): string | null {
  if (!display) return null;
  const m = /^([A-Za-z]+) (\d{1,2}), (\d{4})$/.exec(display);
  if (!m) return null;
  const month = months.indexOf(m[1]!);
  const year = Number(m[3]), day = Number(m[2]);
  if (month < 0 || year < 2008 || day < 1 || day > 31) return null;
  const date = new Date(Date.UTC(year, month, day));
  return date.getUTCMonth() === month && date.getUTCDate() === day ? date.toISOString().slice(0, 10) : null;
}

export function parseGooglePlayDetail(html: string, id: string, country: string, targetName: string): { listing: CollectedItem; reviews: CollectedItem[] } {
  if (!packageId(id) || !countryPattern.test(country)) throw new Error("invalid Google Play listing identity");
  const { tree, jsonLd } = parseStorefront(html);
  const ld = jsonLdApplication(jsonLd, id);
  const appName = str(ld.name)!;
  const badge = first(tree, n => n.attr["aria-label"] === "Information badges");
  let downloadLabel: string | null = null;
  if (badge) {
    for (const { node, parent } of walk(badge.children, badge)) {
      if (content(node).trim() !== "Downloads" || !parent) continue;
      const match = /^([\d.,]+\s*[KMBT]?\s*\+)\s*Downloads$/i.exec(content(parent).trim());
      if (match && parsePlayDownloadBand(match[1]) !== null) { downloadLabel = match[1]!.trim(); break; }
    }
  }
  const downloadMin = parsePlayDownloadBand(downloadLabel);
  const agg = obj(ld.aggregateRating);
  const rawRating = num(agg.ratingValue);
  const rating = rawRating !== null && rawRating >= 1 && rawRating <= 5 ? rawRating : null;
  const ratingCount = integer(agg.ratingCount);
  const reviewCount = integer(agg.reviewCount);
  const author = Array.isArray(ld.author) ? obj(ld.author[0]) : obj(ld.author);
  const offer = Array.isArray(ld.offers) ? obj(ld.offers[0]) : obj(ld.offers);
  const price = num(offer.price);
  const description = str(ld.description);
  const canonicalUrl = publicAppUrl(id, country).toString();
  const common = {
    provider: "google-play", data_provider: "public-storefront", package_id: id, app_name: appName,
    target_name: targetName, country, requested_language: "en", app_rating: rating, app_rating_count: ratingCount,
    app_review_count: reviewCount, downloads_label: downloadLabel, downloads_lower_bound: downloadMin,
  };
  const listing: CollectedItem = {
    externalId: "google-play:" + id + ":" + country + ":listing",
    canonicalUrl, title: appName, mediaType: "application/vnd.suncoast.software-listing+json",
    bodyText: [
      "Product: " + appName, "Package: " + id, "Developer: " + (str(author.name) ?? "Unknown"),
      "Price: " + (price === null ? "Unknown" : String(price)) + " " + (str(offer.priceCurrency) ?? ""),
      "Rating: " + (rating ?? "Unknown"), "Rating count: " + (ratingCount ?? "Unknown"),
      "Downloads (displayed lower bound): " + (downloadLabel ?? "Unknown"),
      "Category: " + (str(ld.applicationCategory) ?? "Unknown"), description ?? "",
    ].join("\n"),
    inlinePayload: null,
    sourceMetadata: { ...common, record_kind: "listing", developer: str(author.name), rating, rating_count: ratingCount,
      review_count: reviewCount, price, currency: str(offer.priceCurrency), category: str(ld.applicationCategory) },
    publishedAt: null,
  };
  const reviews: CollectedItem[] = [];
  const seen = new Set<string>();
  let visibleHeaders = 0;
  for (const { node, parent } of walk(tree)) {
    if (node.tag !== "header" || typeof node.attr["data-review-id"] !== "string" || !parent) continue;
    visibleHeaders++;
    const reviewId = node.attr["data-review-id"];
    if (!/^[A-Za-z0-9_-]{1,128}$/.test(reviewId) || seen.has(reviewId)) continue;
    const bodyNode = parent.children.find(n => n.attr.itemprop === "reviewBody" || hasClass(n, "h3YV2d"));
    const body = bodyNode && content(bodyNode).trim();
    if (!body) continue;
    const ratingNode = first(node.children, n => typeof n.attr["aria-label"] === "string" && /^Rated [1-5] stars? out of five stars$/i.test(n.attr["aria-label"]));
    const reviewRating = ratingNode ? Number(/^Rated ([1-5])/i.exec(String(ratingNode.attr["aria-label"]))?.[1]) : null;
    const dateNode = first(node.children, n => hasClass(n, "bp9Aid") || n.tag === "time");
    const dateLabel = dateNode ? str(content(dateNode)) : null;
    const date = reviewDate(dateLabel);
    const voteNode = parent.children.find(n => n.attr["data-review-id"] === reviewId && n.attr["data-original-thumbs-up-count"] !== undefined);
    seen.add(reviewId);
    reviews.push({
      externalId: "google-play:" + id + ":review:" + reviewId,
      canonicalUrl, title: "Review of " + appName, mediaType: "application/vnd.suncoast.software-review+json",
      bodyText: body, inlinePayload: null, publishedAt: date,
      sourceMetadata: { ...common, record_kind: "review", review_id: reviewId, rating: reviewRating,
        review_date_label: dateLabel, date_precision: date ? "day" : null,
        helpful_count: integer(voteNode?.attr["data-original-thumbs-up-count"]), review_sample_type: "public-detail-visible" },
    });
  }
  if (visibleHeaders && !reviews.length) throw new Error("Google Play page contained review headers but no parseable visible review body");
  return { listing, reviews };
}

// Respect the public store's current robots rules. Only fixed public detail and
// category paths are generated; no internal search, RPC, review pagination,
// account endpoints, proxy or CAPTCHA avoidance.
export function playRobotsAllows(robots: string, path: string): boolean {
  if (!/^user-agent\s*:/im.test(robots)) throw new Error("Google Play robots policy is unavailable");
  type Rule = { allow: boolean; pattern: string };
  const groups: { agents: string[]; rules: Rule[] }[] = [];
  let group: { agents: string[]; rules: Rule[] } | undefined;
  let sawRule = false;
  for (const line of robots.split(/\r?\n/)) {
    const clean = line.split("#")[0]!.trim();
    const match = /^([^:]+):\s*(.*)$/.exec(clean);
    if (!match) continue;
    const key = match[1]!.trim().toLowerCase(), value = match[2]!.trim();
    if (key === "user-agent") {
      if (!group || sawRule) { group = { agents: [], rules: [] }; groups.push(group); sawRule = false; }
      group.agents.push(value.toLowerCase());
    } else if (group && (key === "allow" || key === "disallow")) {
      sawRule = true;
      if (value) group.rules.push({ allow: key === "allow", pattern: value });
    }
  }
  const product = userAgent.toLowerCase();
  const specificity = (agents: string[]) => Math.max(-1, ...agents.map(a => a === "*" ? 0 : product.startsWith(a) ? a.length : -1));
  const best = Math.max(-1, ...groups.map(g => specificity(g.agents)));
  const rules = best < 0 ? [] : groups.filter(g => specificity(g.agents) === best).flatMap(g => g.rules);
  let selected: { allow: boolean; length: number } | undefined;
  for (const rule of rules) {
    const end = rule.pattern.endsWith("$");
    const literal = end ? rule.pattern.slice(0, -1) : rule.pattern;
    const regex = "^" + literal.split("*").map(x => x.replace(/[.*+?^\${}()|[\]\\]/g, "\\$&")).join(".*") + (end ? "$" : "");
    if (!new RegExp(regex).test(path)) continue;
    const length = literal.replace(/\*/g, "").length;
    if (!selected || length > selected.length || length === selected.length && rule.allow) selected = { allow: rule.allow, length };
  }
  return selected?.allow ?? true;
}

export async function collectGooglePlay(context: CollectionContext, request: (url: string) => Promise<{ text: string }>): Promise<CollectedItem[]> {
  const query = context.queryDefinition;
  const country = str(query.country)?.toLowerCase() ?? "us";
  if (!countryPattern.test(country)) throw new Error("Google Play country must be a two-letter country code");
  const appLimit = bounded(query.max_apps, 10, 1, 25, "max_apps");
  const reviewLimit = bounded(query.review_limit, 25, 0, 100, "review_limit");
  const minDownloads = query.min_downloads === undefined ? null : integer(query.min_downloads);
  const maxRating = query.max_rating === undefined ? null : num(query.max_rating);
  const minRatings = query.min_rating_count === undefined ? null : integer(query.min_rating_count);
  if (query.min_downloads !== undefined && minDownloads === null || query.min_rating_count !== undefined && minRatings === null ||
      query.max_rating !== undefined && (maxRating === null || maxRating < 1 || maxRating > 5)) throw new Error("invalid Google Play market filter");
  const extraction = obj(query.ai_extraction);
  const reviewOnly = extraction.enabled === true && extraction.profile === "review-v1";
  if (reviewOnly && !reviewLimit) throw new Error("Review analysis requires a positive review_limit");
  const pin = query.package_id ?? (packageId(context.queryText) ? context.queryText : undefined);
  if (pin !== undefined && !packageId(pin)) throw new Error("Google Play package_id is invalid");
  const category = str(query.category) ?? (context.queryText && categoryPattern.test(context.queryText) ? context.queryText : null);
  if (query.category !== undefined && (!category || !categoryPattern.test(category))) throw new Error("Google Play category is invalid");
  if (!pin && (!category || !categoryPattern.test(category))) throw new Error("Google Play needs a package ID or public category");
  if (pin && query.category !== undefined) throw new Error("choose a Google Play package ID or category, not both");
  const target = str(query.target_name) ?? str(context.queryText) ?? pin ?? category!;
  const keyword = str(query.keyword)?.toLowerCase() ?? null;
  const robots = (await request(origin + "/robots.txt")).text;
  const fetchAllowed = async (url: URL) => {
    if (url.origin !== origin || !playRobotsAllows(robots, url.pathname + url.search)) throw new Error("Google Play robots policy disallows this public path");
    return (await request(url.toString())).text;
  };
  let ids: string[];
  if (pin) ids = [pin];
  else {
    const url = new URL("/store/apps/category/" + category, origin);
    url.searchParams.set("gl", country); url.searchParams.set("hl", "en");
    ids = discoverGooglePlayPackageIds(await fetchAllowed(url), appLimit);
    if (!ids.length) throw new Error("Google Play category returned no discoverable public app detail links");
  }
  const listings: CollectedItem[] = [], batches: CollectedItem[][] = [];
  for (const id of ids.slice(0, appLimit)) {
    const parsed = parseGooglePlayDetail(await fetchAllowed(publicAppUrl(id, country)), id, country, target);
    const meta = parsed.listing.sourceMetadata;
    const downloads = integer(meta.downloads_lower_bound), rating = num(meta.rating), count = integer(meta.rating_count);
    if (minDownloads !== null && (downloads === null || downloads < minDownloads) ||
        maxRating !== null && (rating === null || rating > maxRating) ||
        minRatings !== null && (count === null || count < minRatings) ||
        keyword && !parsed.listing.bodyText?.toLowerCase().includes(keyword)) continue;
    for (const item of [parsed.listing, ...parsed.reviews]) item.sourceMetadata.discovery_category = pin ? null : category;
    listings.push(parsed.listing);
    if (reviewLimit) batches.push(parsed.reviews);
  }
  const reviews: CollectedItem[] = [];
  for (let i = 0; reviews.length < reviewLimit && batches.some(batch => batch[i]); i++) {
    for (const batch of batches) {
      const review = batch[i];
      if (review && reviews.length < reviewLimit) reviews.push(review);
    }
  }
  return reviewOnly && query.include_listings !== true ? reviews : [...listings, ...reviews];
}


