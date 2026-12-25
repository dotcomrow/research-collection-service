import assert from "node:assert/strict";
import test from "node:test";
import { collectGooglePlay, discoverGooglePlayPackageIds, parseGooglePlayDetail, parsePlayDownloadBand, playRobotsAllows } from "../src/google-play.js";
import type { CollectionContext } from "../src/connectors.js";

const policy = "User-agent: *\nDisallow: /store/search\nDisallow: /store/getreviews\nDisallow: /_\n";
function detail(id: string, rating = 3.1, downloads = "1M+", reviewIds = ["r-a", "r-b"]) {
  const json = JSON.stringify({ "@type": "SoftwareApplication", name: "Fixture Scheduler",
    url: "https://play.google.com/store/apps/details?id=" + id, author: { name: "Fixture developer" },
    aggregateRating: { ratingValue: String(rating), ratingCount: "3175" },
    offers: [{price: "0", priceCurrency: "USD"}], description: "Work schedule planning.", applicationCategory: "Business" });
  const reviews = reviewIds.map((reviewId, i) => '<div class="EGFGHd"><header data-review-id="'+reviewId+'"><div class="YNR7H">Fixture reviewer</div>'+
    '<div aria-label="Rated '+(i ? "5" : "2")+' stars out of five stars"></div><span class="bp9Aid">December 8, 2026</span></header>'+
    '<div class="h3YV2d">'+(i ? "The reminders work." : "I paid &amp; shifts still don&#39;t sync.<br>Manual workaround.")+'</div>'+
    '<div data-review-id="'+reviewId+'" data-original-thumbs-up-count="3"><footer>Did you find this helpful?</footer></div>'+
    '<div class="developer-reply">Do not classify this as the review.</div></div>').join("");
  return '<!doctype html><html><head><meta charset="UTF-8"><script type="application/ld+json">'+json+'</script>'+
    '<script>const x = "<script-like>";</script></head><body>'+
    '<div aria-label="Information badges"><div><div>3.18K reviews</div></div><div><div>'+downloads+'</div><div>Downloads</div></div></div>'+
    '<div data-g-id="reviews">'+reviews+'</div></body></html>';
}

function task(queryDefinition: Record<string,unknown>): CollectionContext {
  return {sourceTypeKey:"google-play",queryText:null,connectionConfiguration:{},queryDefinition};
}

test("public listing preserves distinct download band and rating count; review bodies exclude unrelated text", () => {
  const result = parseGooglePlayDetail(detail("com.fixture.scheduler"), "com.fixture.scheduler", "us", "scheduling");
  const { listing, reviews } = result;
  assert.equal(listing.externalId, "google-play:com.fixture.scheduler:us:listing");
  assert.equal(listing.sourceMetadata.downloads_lower_bound, 1000000);
  assert.equal(listing.sourceMetadata.downloads_label, "1M+");
  assert.equal(listing.sourceMetadata.rating_count, 3175);
  assert.equal(listing.sourceMetadata.review_count, null);
  assert.equal(listing.sourceMetadata.rating, 3.1);
  assert.equal(reviews.length, 2);
  assert.equal(reviews[0]?.bodyText, "I paid & shifts still don't sync.\nManual workaround.");
  assert.equal(reviews[0]?.externalId, "google-play:com.fixture.scheduler:review:r-a");
  assert.equal(reviews[0]?.sourceMetadata.rating, 2);
  assert.equal(reviews[1]?.sourceMetadata.rating, 5);
  assert.equal(reviews[0]?.publishedAt, "2026-12-08");
  assert.equal(reviews[0]?.sourceMetadata.helpful_count, 3);
  assert.equal(reviews[0]?.sourceMetadata.review_sample_type, "public-detail-visible");
  assert(!JSON.stringify(reviews).includes("Fixture reviewer"));
  assert(!JSON.stringify(reviews).includes("developer-reply"));
});

test("preserve unknown demand and refuse mismatched or unparseable product evidence", () => {
  assert.equal(parsePlayDownloadBand("1.5M+"), 1500000);
  assert.equal(parsePlayDownloadBand("10,000+"), 10000);
  assert.equal(parsePlayDownloadBand("1.5K reviews"), null);
  assert.equal(parsePlayDownloadBand("unknown"), null);
  const missing = parseGooglePlayDetail(detail("com.fixture.scheduler", 3, ""), "com.fixture.scheduler", "us", "scheduling");
  assert.equal(missing.listing.sourceMetadata.downloads_lower_bound, null);
  const reviewOnlyCount = parseGooglePlayDetail(detail("com.fixture.scheduler").replace('"ratingCount":"3175"', '"reviewCount":"3175"'), "com.fixture.scheduler", "us", "scheduling");
  assert.equal(reviewOnlyCount.listing.sourceMetadata.rating_count, null);
  assert.equal(reviewOnlyCount.listing.sourceMetadata.review_count, 3175);
  assert.throws(() => parseGooglePlayDetail(detail("com.fixture.scheduler"), "com.other.app", "us", "scheduling"), /matching public SoftwareApplication/);
  assert.throws(() => parseGooglePlayDetail("<html>Access denied</html>", "com.fixture.scheduler", "us", "scheduling"), /matching public SoftwareApplication/);
  assert.throws(() => parseGooglePlayDetail(detail("com.fixture.scheduler").replaceAll('class="h3YV2d"', 'class="changed"'), "com.fixture.scheduler", "us", "scheduling"), /no parseable visible review body/);
});

test("category discovery uses only exact public same-origin app detail links", () => {
  const html = '<div><a href="/store/apps/details?id=com.fixture.one&amp;hl=en">One</a>'+
    '<a href="https://play.google.com/store/apps/details?id=com.fixture.two">Two</a>'+
    '<a href="/store/apps/details?id=com.fixture.one">Duplicate</a>'+
    '<a href="https://evil.example/store/apps/details?id=com.fixture.bad">Foreign</a>'+
    '<a href="/store/apps/editorial?id=com.fixture.bad">Not an app</a></div>';
  assert.deepEqual(discoverGooglePlayPackageIds(html, 5), ["com.fixture.one", "com.fixture.two"]);
  assert.deepEqual(discoverGooglePlayPackageIds(html, 1), ["com.fixture.one"]);
});

test("robots parser honors named agent, wildcard, longest allow, and disallow", () => {
  assert.equal(playRobotsAllows(policy, "/store/apps/details?id=com.fixture.one"), true);
  assert.equal(playRobotsAllows(policy, "/store/apps/category/BUSINESS"), true);
  assert.equal(playRobotsAllows(policy, "/store/search?q=work"), false);
  assert.equal(playRobotsAllows(policy, "/store/getreviews"), false);
  const specific = "User-agent: *\nDisallow: /store\nUser-agent: SuncoastResearchCollector\nDisallow: /store/apps/*\nAllow: /store/apps/details?*id=com.fixture.one$\n";
  assert.equal(playRobotsAllows(specific, "/store/apps/details?id=com.fixture.one"), true);
  assert.equal(playRobotsAllows(specific, "/store/apps/details?id=com.fixture.two"), false);
  assert.throws(() => playRobotsAllows("<html>blocked</html>", "/store/apps/details"), /policy is unavailable/);
});

test("pinned review-v1 tasks stay review-only, do not fetch hidden bulk endpoints, honor cap and metadata", async () => {
  const calls: string[] = [];
  const items = await collectGooglePlay(task({ package_id:"com.fixture.one", country:"us", review_limit:1, ai_extraction:{enabled:true,profile:"review-v1"} }), async u => {
    calls.push(u);
    return {text:u.endsWith("/robots.txt") ? policy : detail("com.fixture.one")};
  });
  assert.deepEqual(calls, ["https://play.google.com/robots.txt","https://play.google.com/store/apps/details?id=com.fixture.one&gl=us&hl=en"]);
  assert.equal(items.length, 1);
  assert.equal(items[0]?.sourceMetadata.record_kind, "review");
  assert.equal(items[0]?.sourceMetadata.downloads_lower_bound, 1000000);
  assert.equal(items[0]?.sourceMetadata.app_rating_count, 3175);
  assert.equal(items[0]?.sourceMetadata.app_name, "Fixture Scheduler");
});

test("category scans filter listing demand and preserve favorable reviews with global round-robin cap", async () => {
  const calls: URL[] = [];
  const results = await collectGooglePlay(task({ category:"BUSINESS", max_apps:3, min_downloads:100000, max_rating:3.5, min_rating_count:500, review_limit:3 }), async u => {
    const url = new URL(u); calls.push(url);
    if (url.pathname === "/robots.txt") return {text:policy};
    if (url.pathname.includes("/category/")) return {text:'<a href="/store/apps/details?id=com.fixture.one">One</a><a href="/store/apps/details?id=com.fixture.two">Two</a><a href="/store/apps/details?id=com.fixture.three">Three</a>'};
    const id = url.searchParams.get("id")!;
    return {text:detail(id,id.endsWith("three") ? 4.8 : 3.1)};
  });
  assert.equal(calls.length, 5);
  assert.equal(results.filter(x => x.sourceMetadata.record_kind === "listing").length, 2);
  const reviews = results.filter(x => x.sourceMetadata.record_kind === "review");
  assert.deepEqual(reviews.map(x=>x.sourceMetadata.package_id),["com.fixture.one","com.fixture.two","com.fixture.one"]);
  assert.deepEqual(reviews.map(x=>x.sourceMetadata.rating),[2,2,5]);
  assert(reviews.every(x=>x.sourceMetadata.discovery_category==="BUSINESS"));
});

test("disallowed or malformed collection fails honestly instead of skipping restrictions", async () => {
  let calls=0;
  await assert.rejects(()=>collectGooglePlay(task({package_id:"com.fixture.one"}),async()=>{calls++;return{text:"User-agent: *\nDisallow: /store/apps/details\n"}}),/robots policy disallows/);
  assert.equal(calls,1);
  await assert.rejects(()=>collectGooglePlay(task({package_id:"https://bad.example"}),async()=>{throw Error("must not request")}),/package_id is invalid/);
  await assert.rejects(()=>collectGooglePlay(task({category:"BUSINESS",review_limit:101}),async()=>{throw Error("must not request")}),/review_limit/);
});


test("HTML parsing does not discover links from comments, scripts, styles or inert elements", () => {
  const link = (id: string) => '<a href="/store/apps/details?id=com.fixture.' + id + '">App</a>';
  const page = '<!-- ' + link("comment") + ' -->' +
    '<script>const markup = ' + JSON.stringify(link("script")) + ';</script ignored>' +
    '<style>' + link("style") + '</style>' +
    '<template>' + link("template") + '</template>' +
    '<noscript>' + link("noscript") + '</noscript>' +
    '<div hidden>' + link("hidden") + '</div>' +
    link("real");
  assert.deepEqual(discoverGooglePlayPackageIds(page, 20), ["com.fixture.real"]);
});

test("JSON-LD must be an actual script element; tolerant HTML closing tags preserve genuine evidence", () => {
  const id = "com.fixture.scheduler";
  const fakeData = JSON.stringify({"@type":"SoftwareApplication",name:"Fake listing",
    url:"https://play.google.com/store/apps/details?id=" + id});
  const fake = '<script type="application/ld+json">' + fakeData + '</script>';
  const real = detail(id).replace('<script type="application/ld+json">','<SCRIPT TYPE=application/ld+json>')
    .replace('</script>', '</SCRIPT ignored>');
  const page = real.replace('<head>', '<head><!--' + fake + '-->')
    .replace('<body>', '<body><template>' + fake + '</template><noscript>' + fake + '</noscript>');
  const result = parseGooglePlayDetail(page, id, "us", "scheduling");
  assert.equal(result.listing.title, "Fixture Scheduler");
  assert.equal(result.reviews[0]?.bodyText, "I paid & shifts still don't sync.\nManual workaround.");
  assert.throws(() => parseGooglePlayDetail('<!--' + fake + '--><template>' + fake + '</template>', id, "us", "scheduling"),
    /matching public SoftwareApplication/);
});

test("only visible review body text is collected; script and comment text cannot pollute evidence", () => {
  const id = "com.fixture.scheduler";
  const page = detail(id).replace("Manual workaround.", "Manual workaround.<!-- hidden comment -->" +
    '<script>hidden script</script ignored><style>hidden CSS</style><template>hidden template</template>' +
    '<span hidden>hidden span</span>');
  const result = parseGooglePlayDetail(page, id, "us", "scheduling");
  assert.equal(result.reviews[0]?.bodyText, "I paid & shifts still don't sync.\nManual workaround.");
});

test("oversized nesting fails before recursive evidence-tree processing", () => {
  const deep = "<div>".repeat(150) + "App" + "</div>".repeat(150);
  assert.throws(() => discoverGooglePlayPackageIds(deep, 10), /nesting limit/);
});

test("public Google Play JSON-LD app-name slug still identifies the exact package", () => {
  // The live storefront emits this pathname form in its SoftwareApplication URL.
  const id = "com.fixture.scheduler";
  const page = detail(id).replace("/store/apps/details?id=", "/store/apps/details/Fixture_Scheduler?id=")
    .replace('id=' + id + '"', 'id=' + id + '&hl=en"');
  const {listing, reviews} = parseGooglePlayDetail(page, id, "us", "scheduling");
  assert.equal(listing.externalId, "google-play:" + id + ":us:listing");
  assert.equal(listing.canonicalUrl, "https://play.google.com/store/apps/details?id=" + id + "&gl=us&hl=en");
  assert.equal(listing.sourceMetadata.downloads_lower_bound, 1000000);
  assert.equal(listing.sourceMetadata.rating_count, 3175);
  assert.equal(reviews.length, 2);
  for (const wrong of [
    page.replace(id, "com.fixture.different"),
    page.replace("https://play.google.com", "https://example.com"),
    page.replace("/store/apps/details/Fixture_Scheduler", "/store/apps/editorial/Fixture_Scheduler"),
    page.replace("/store/apps/details/Fixture_Scheduler", "/store/apps/details/nested/Fixture_Scheduler"),
    page.replace("&hl=en", "&id=com.fixture.other"),
    page.replace("https://play.google.com", "https://user@play.google.com"),
  ]) assert.throws(() => parseGooglePlayDetail(wrong, id, "us", "scheduling"), /matching public SoftwareApplication/);
});

test("category discovery recognizes public slug links but will only request canonical detail paths", async () => {
  const html = '<a href="/store/apps/details/Fixture_One?id=com.fixture.one&amp;hl=en">One</a>' +
    '<a href="/store/apps/details?id=com.fixture.one">Duplicate</a>' +
    '<a href="/store/apps/details/Fixture_Two?id=com.fixture.two">Two</a>' +
    '<a href="/store/apps/details/Bad?id=com.fixture.bad&amp;id=com.fixture.other">Ambiguous</a>' +
    '<a href="/store/apps/detailsExtra?id=com.fixture.bad">Wrong</a>';
  assert.deepEqual(discoverGooglePlayPackageIds(html, 10), ["com.fixture.one", "com.fixture.two"]);
  const calls: string[] = [];
  const results = await collectGooglePlay(task({category:"BUSINESS",max_apps:2,review_limit:1}), async url => {
    calls.push(url);
    const parsed = new URL(url);
    if (parsed.pathname === "/robots.txt") return {text:policy};
    if (parsed.pathname.includes("/category/")) return {text:html};
    const id = parsed.searchParams.get("id")!;
    return {text:detail(id).replace("/store/apps/details?id=", "/store/apps/details/Fixture_App?id=")};
  });
  assert.equal(results.filter(r => r.sourceMetadata.record_kind==="listing").length, 2);
  assert.equal(results.filter(r => r.sourceMetadata.record_kind==="review").length,1);
  assert.equal(calls.length,4);
  assert(calls.slice(2).every(url=>new URL(url).pathname==="/store/apps/details"));
});


test("scheduled review analysis can also preserve the current marketplace listing", async () => {
 const result = await collectGooglePlay(task({package_id:"com.fixture.scheduler",include_listings:true,
   review_limit:1,ai_extraction:{enabled:true,profile:"review-v1"}}), async url =>
   ({text:url.endsWith("robots.txt") ? policy : detail("com.fixture.scheduler")}));
 assert.equal(result.length,2);
 assert.equal(result[0]?.sourceMetadata.record_kind,"listing");
 assert.equal(result[1]?.sourceMetadata.record_kind,"review");
});
