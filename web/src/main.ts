import "./styles.css";
import { api, ApiError, clearApiKey, getApiKey, hasApiKey, setApiKey } from "./api";
import {
  EVENT_TYPES,
  type AreaDisruption,
  type EventDetail,
  type EventRecord,
  type EventType,
  type Overview,
  type Summary,
} from "./types";
import {
  TYPE_META,
  compactNumber,
  durationSeconds,
  formatDateTime,
  formatLatency,
  relativeTime,
  sourceLabel,
  typeMeta,
} from "./format";
import { EventMap } from "./map";
import {
  renderDetail,
  renderDetailEmpty,
  renderDetailError,
  renderDetailLoading,
} from "./detail";
import { $, el, errorMessage, prefersDrawer } from "./ui";

const WINDOW_SECONDS = 86_400;
const REFRESH_MS = 10_000;
const OFFLINE_BASEMAP =
  (((import.meta.env.VITE_BASEMAP_MODE as string | undefined) ?? "offline").toLowerCase()) ===
  "offline";

interface DashboardState {
  events: EventRecord[];
  summary: Summary | null;
  areas: AreaDisruption[];
  overview: Overview | null;
  selectedId: string | null;
  selected: EventDetail | null;
  filterType: EventType | "all";
  search: string;
  neighborhood: string | null;
  neighborhoodName: string;
  nextCursor: string | null;
  since: string;
  loading: boolean;
  loadingMore: boolean;
  initialized: boolean;
  lastUpdated: Date | null;
  autoRefresh: boolean;
  showAreas: boolean;
  apiError: string | null;
  detailSeq: number;
}

const state: DashboardState = {
  events: [],
  summary: null,
  areas: [],
  overview: null,
  selectedId: null,
  selected: null,
  filterType: "all",
  search: "",
  neighborhood: null,
  neighborhoodName: "",
  nextCursor: null,
  since: windowSince(),
  loading: false,
  loadingMore: false,
  initialized: false,
  lastUpdated: null,
  autoRefresh: true,
  showAreas: true,
  apiError: null,
  detailSeq: 0,
};

const dom = {
  metrics: $("metrics"),
  sparkline: $<SVGSVGElement>("sparkline"),
  sparklineMeta: $("sparkline-meta"),
  sparklineTotal: $("sparkline-total"),
  typeBreakdown: $("type-breakdown"),
  areaList: $("area-list"),
  pipeline: $("pipeline"),
  pipelineVersion: $("pipeline-version"),
  legend: $("map-legend"),
  chips: $("type-chips"),
  feedCount: $("feed-count"),
  feedSub: $("feed-sub"),
  feedList: $("feed-list"),
  feedEmpty: $("feed-empty"),
  feedScroll: $("feed-scroll"),
  search: $<HTMLInputElement>("search"),
  loadMore: $<HTMLButtonElement>("load-more"),
  neighborhoodFilter: $("neighborhood-filter"),
  neighborhoodName: $("neighborhood-name"),
  mapStatus: $("map-status"),
  areasToggle: $<HTMLInputElement>("areas-toggle"),
  resetView: $<HTMLButtonElement>("reset-view"),
  refresh: $<HTMLButtonElement>("refresh-btn"),
  retry: $<HTMLButtonElement>("retry-btn"),
  autoRefresh: $<HTMLInputElement>("auto-refresh"),
  errorBanner: $("error-banner"),
  errorMessage: $("error-message"),
  updatedAt: $("updated-at"),
  statusDot: $("status-dot"),
  statusLabel: $("status-label"),
  statusDetail: $("status-detail"),
  detail: $("detail"),
  detailContent: $("detail-content"),
  backdrop: $("drawer-backdrop"),
  clearNeighborhood: $<HTMLButtonElement>("clear-neighborhood"),
  apiKeyBtn: $<HTMLButtonElement>("api-key-btn"),
  apiKeyLabel: $("api-key-label"),
  authDialog: $<HTMLElement>("auth-dialog"),
  authBackdrop: $<HTMLElement>("auth-backdrop"),
  authForm: $<HTMLFormElement>("auth-form"),
  authInput: $<HTMLInputElement>("api-key-input"),
  authError: $("auth-error"),
  authCancel: $<HTMLButtonElement>("auth-cancel"),
  authForget: $<HTMLButtonElement>("auth-forget"),
} as const;

let map: EventMap | null = null;
let searchTimer: number | undefined;
let neighborhoodsLoaded = false;

function windowSince(): string {
  return new Date(Date.now() - WINDOW_SECONDS * 1000).toISOString();
}

function updateAuthButton(): void {
  const configured = hasApiKey();
  dom.apiKeyLabel.textContent = configured ? "Key set" : "API key";
  dom.apiKeyBtn.classList.toggle("is-set", configured);
  dom.apiKeyBtn.setAttribute("aria-label", configured ? "API key is set; change it" : "Set API key");
  dom.authForget.hidden = !configured;
}

function openAuthDialog(message = ""): void {
  dom.authInput.value = getApiKey();
  dom.authError.textContent = message;
  dom.authError.hidden = message === "";
  dom.authDialog.hidden = false;
  dom.authBackdrop.hidden = false;
  updateAuthButton();
  window.setTimeout(() => dom.authInput.focus(), 0);
}

function closeAuthDialog(): void {
  dom.authDialog.hidden = true;
  dom.authBackdrop.hidden = true;
}

function handleAuthError(error: unknown): boolean {
  if (!(error instanceof ApiError) || error.status !== 401) return false;
  openAuthDialog(
    hasApiKey()
      ? "That API key was rejected. Check the tenant and try again."
      : "This API requires a tenant key. Paste one to connect.",
  );
  return true;
}

function visibleEvents(): EventRecord[] {
  const query = state.search.trim().toLowerCase();
  return state.events.filter((event) => {
    if (state.filterType !== "all" && event.type !== state.filterType) return false;
    if (
      state.neighborhood &&
      !(event.affected_areas ?? []).some((area) => area.neighborhood_id === state.neighborhood)
    ) {
      return false;
    }
    if (!query) return true;
    const haystack = [
      event.description,
      event.source,
      event.id,
      typeMeta(event.type).label,
      ...(event.affected_areas ?? []).map((area) => area.name),
    ]
      .join(" ")
      .toLowerCase();
    return haystack.includes(query);
  });
}

async function refresh(initial = false): Promise<void> {
  if (state.loading) return;
  state.loading = true;
  setRefreshBusy(true);
  state.since = windowSince();
  try {
    const [summary, areas, page, overview] = await Promise.all([
      api.summary("24h"),
      api.areas({ window: "24h", limit: 8 }),
      api.listEvents({ limit: 100, since: state.since }),
      api.overview(),
    ]);
    state.summary = summary.data;
    state.areas = areas.data;
    state.events = page.data;
    state.overview = overview.data;
    state.nextCursor = (page.meta?.next_cursor as string | null | undefined) ?? null;
    state.lastUpdated = new Date();
    state.apiError = null;
    state.initialized = true;
    hideError();
    renderAll();
    if (OFFLINE_BASEMAP && !neighborhoodsLoaded) void loadNeighborhoods();
    if (initial) map?.fitEvents(state.events);
  } catch (error) {
    state.apiError = errorMessage(error);
    showError(state.apiError);
    handleAuthError(error);
    if (!state.initialized) {
      setMapStatus("Unable to load events from the API. Retrying automatically.", true);
    }
  } finally {
    state.loading = false;
    setRefreshBusy(false);
  }
}

async function loadNeighborhoods(): Promise<void> {
  if (!map || neighborhoodsLoaded) return;
  neighborhoodsLoaded = true;
  try {
    const response = await api.neighborhoods();
    map.setNeighborhoods(response.data);
  } catch (error) {
    neighborhoodsLoaded = false;
    console.warn("neighborhood basemap unavailable", error);
  }
}

function renderAll(): void {
  renderMetrics();
  renderSparkline();
  renderTypeBreakdown();
  renderAreas();
  renderPipeline();
  renderChips();
  renderFeed();
  renderNeighborhoodFilter();
  renderMap();
  renderStatus();
}

function renderMetrics(): void {
  const summary = state.summary;
  const processed = summary?.status_counts.processed ?? 0;
  const total = summary?.total_events ?? 0;
  const critical =
    (summary?.by_severity["4"] ?? 0) + (summary?.by_severity["5"] ?? 0);
  const latency = summary?.processing_latency_ms;
  const dead = summary?.dead_lettered_total ?? 0;
  const processedPct = total > 0 ? Math.round((processed / total) * 100) : 0;

  const cards = [
    metricCard("Events", compactNumber(total), "last 24 hours", "is-accent"),
    metricCard("Processed", compactNumber(processed), processedPct + "% of window", "is-ok"),
    metricCard(
      "Pipeline latency",
      latency ? formatLatency(latency.average_ms) : "—",
      latency ? "p95 " + formatLatency(latency.p95_ms) : "not measured",
      "",
    ),
    metricCard(
      "Dead letters",
      compactNumber(dead),
      dead > 0 ? "operator review needed" : "queue is clear",
      dead > 0 ? "is-bad" : "",
    ),
    metricCard("High severity", compactNumber(critical), "severity 4 and 5", ""),
    metricCard(
      "Event types",
      String(summary?.by_type.length ?? 0),
      "active in window",
      "",
    ),
  ];
  dom.metrics.replaceChildren(...cards);
}

function metricCard(label: string, value: string, sub: string, modifier: string): HTMLElement {
  const card = el("div", "metric " + modifier);
  card.append(
    el("span", "metric-label", label),
    el("span", "metric-value", value),
    el("span", "metric-sub", sub),
  );
  return card;
}

function renderSparkline(): void {
  const summary = state.summary;
  if (!summary) {
    dom.sparkline.replaceChildren();
    dom.sparklineMeta.textContent = "waiting for data";
    dom.sparklineTotal.textContent = "0 processed";
    return;
  }
  const counts = new Map<string, number>();
  for (const point of summary.throughput_last_30m) {
    counts.set(new Date(point.minute).toISOString().slice(0, 16), point.count);
  }
  const generated = new Date(summary.generated_at);
  generated.setUTCSeconds(0, 0);
  const values: number[] = [];
  for (let index = 29; index >= 0; index -= 1) {
    const minute = new Date(generated.getTime() - index * 60_000);
    values.push(counts.get(minute.toISOString().slice(0, 16)) ?? 0);
  }
  const max = Math.max(1, ...values);
  const coords = values.map((value, index) => {
    const x = (index / 29) * 240;
    const y = 50 - (value / max) * 40;
    return [x, y] as const;
  });
  const line = coords.map(([x, y], index) => (index === 0 ? "M" : "L") + x.toFixed(1) + " " + y.toFixed(1)).join(" ");
  const area = line + " L240 56 L0 56 Z";
  const last = coords[coords.length - 1];
  dom.sparkline.innerHTML =
    '<defs><linearGradient id="spark-fill" x1="0" y1="0" x2="0" y2="1">' +
    '<stop offset="0%" stop-color="#ffb454" stop-opacity=".28"/>' +
    '<stop offset="100%" stop-color="#ffb454" stop-opacity="0"/>' +
    "</linearGradient></defs>" +
    '<path d="' + area + '" fill="url(#spark-fill)"/>' +
    '<path d="' + line + '" fill="none" stroke="#ffb454" stroke-width="1.6" stroke-linejoin="round" stroke-linecap="round"/>' +
    '<circle cx="' + last[0].toFixed(1) + '" cy="' + last[1].toFixed(1) + '" r="2.3" fill="#ffb454"/>';
  const total = values.reduce((sum, value) => sum + value, 0);
  dom.sparklineMeta.textContent = "peak " + max + "/min";
  dom.sparklineTotal.textContent = total + " processed";
}

function renderTypeBreakdown(): void {
  const summary = state.summary;
  if (!summary) {
    dom.typeBreakdown.replaceChildren(el("p", "empty-copy", "Loading event mix…"));
    return;
  }
  const rows = [...summary.by_type].sort((a, b) => b.count - a.count);
  if (rows.length === 0) {
    dom.typeBreakdown.replaceChildren(el("p", "empty-copy", "No events in this window."));
    return;
  }
  const max = Math.max(...rows.map((row) => row.count), 1);
  const nodes = rows.map((row) => {
    const meta = TYPE_META[row.type] ?? typeMeta(row.type);
    const line = el("div", "type-row");
    const dot = el("span", "type-dot");
    dot.style.setProperty("--dot", meta.color);
    const track = el("div", "type-track");
    const fill = el("i", "type-fill");
    fill.style.width = Math.max(2, (row.count / max) * 100) + "%";
    fill.style.setProperty("--dot", meta.color);
    track.append(fill);
    line.append(dot, el("span", "type-name", meta.label), el("span", "type-count", String(row.count)), track);
    return line;
  });
  dom.typeBreakdown.replaceChildren(...nodes);
}

function renderAreas(): void {
  const areas = state.summary?.top_areas ?? [];
  if (areas.length === 0) {
    dom.areaList.replaceChildren(el("p", "empty-copy", "No affected neighborhoods in this window."));
    return;
  }
  const max = Math.max(...areas.map((area) => area.disruption_score), 1);
  const nodes = areas.map((area, index) => {
    const row = el("button", "area-row");
    row.type = "button";
    row.classList.toggle("is-active", state.neighborhood === area.neighborhood_id);
    row.setAttribute("aria-pressed", String(state.neighborhood === area.neighborhood_id));
    const main = el("span", "area-main");
    main.append(el("span", "area-name", area.name));
    const bar = el("span", "area-bar");
    const fill = el("i");
    fill.style.width = Math.max(3, (area.disruption_score / max) * 100) + "%";
    bar.append(fill);
    main.append(bar);
    const stats = el("span", "area-stats");
    stats.append(
      el("span", "area-score", area.disruption_score.toFixed(1)),
      el("span", "area-events", area.event_count + " events"),
    );
    row.append(el("span", "area-rank", String(index + 1).padStart(2, "0")), main, stats);
    row.addEventListener("click", () => applyNeighborhood(area.neighborhood_id, area.name));
    return row;
  });
  dom.areaList.replaceChildren(...nodes);
}

function renderPipeline(): void {
  const overview = state.overview;
  if (!overview) {
    dom.pipeline.replaceChildren(el("p", "empty-copy", "Pipeline status unavailable."));
    dom.pipelineVersion.textContent = "—";
    return;
  }
  const backlog = overview.consumer.pending + overview.consumer.ack_pending;
  const entries: [string, string, string][] = [
    ["Workers", String(overview.workers), ""],
    ["Queue", String(overview.queue_capacity), ""],
    ["JetStream pending", String(overview.consumer.pending), overview.consumer.pending > 0 ? "is-warn" : "is-ok"],
    ["Unacked", String(overview.consumer.ack_pending), overview.consumer.ack_pending > 0 ? "is-warn" : "is-ok"],
    ["Uptime", durationSeconds(overview.uptime_seconds), ""],
    ["Environment", overview.environment, ""],
  ];
  const nodes = entries.map(([label, value, modifier]) => {
    const cell = el("div");
    const dd = el("dd", modifier, value);
    cell.append(el("dt", undefined, label), dd);
    return cell;
  });
  dom.pipeline.replaceChildren(...nodes);
  dom.pipelineVersion.textContent =
    "v" + overview.version.version + " · backlog " + compactNumber(backlog);
}

function renderChips(): void {
  const counts = new Map<string, number>();
  for (const event of state.events) {
    counts.set(event.type, (counts.get(event.type) ?? 0) + 1);
  }
  const all = el("button", "chip chip-all" + (state.filterType === "all" ? " is-active" : ""));
  all.type = "button";
  all.setAttribute("aria-pressed", String(state.filterType === "all"));
  all.append("All events", el("span", "chip-count", String(state.events.length)));
  all.addEventListener("click", () => setFilterType("all"));
  const chips = EVENT_TYPES.map((type) => {
    const meta = TYPE_META[type];
    const button = el("button", "chip" + (state.filterType === type ? " is-active" : ""));
    button.type = "button";
    button.style.setProperty("--dot", meta.color);
    button.setAttribute("aria-pressed", String(state.filterType === type));
    const dot = el("span", "legend-dot");
    dot.style.setProperty("--dot", meta.color);
    button.append(dot, meta.short, el("span", "chip-count", String(counts.get(type) ?? 0)));
    button.addEventListener("click", () => setFilterType(state.filterType === type ? "all" : type));
    return button;
  });
  dom.chips.replaceChildren(all, ...chips);
}

function renderFeed(): void {
  const events = visibleEvents();
  dom.feedCount.textContent = String(events.length);
  dom.feedSub.textContent =
    "Last 24h · " + state.events.length + " loaded";
  dom.loadMore.hidden = !state.nextCursor;

  if (events.length === 0) {
    dom.feedList.replaceChildren();
    dom.feedEmpty.hidden = false;
    return;
  }
  dom.feedEmpty.hidden = true;
  const fragment = document.createDocumentFragment();
  for (const event of events) {
    fragment.append(eventRow(event));
  }
  dom.feedList.replaceChildren(fragment);
}

function eventRow(event: EventRecord): HTMLButtonElement {
  const meta = typeMeta(event.type);
  const row = el("button", "event-row" + (event.id === state.selectedId ? " is-selected" : ""));
  row.type = "button";
  row.dataset.id = event.id;
  row.style.setProperty("--c", meta.color);
  row.setAttribute("aria-pressed", String(event.id === state.selectedId));
  row.setAttribute(
    "aria-label",
    meta.label + ", severity " + event.severity + ": " + event.description,
  );

  const icon = el("span", "event-icon");
  icon.innerHTML = meta.icon;

  const body = el("span", "event-body");
  body.append(el("span", "event-title", event.description));
  const metaLine = el("span", "event-meta");
  const areaName =
    event.affected_areas?.[0]?.name ??
    (event.status === "processed" ? "No area overlap" : "Unenriched");
  metaLine.append(
    el("span", undefined, meta.short),
    el("span", "sep", "·"),
    el("span", undefined, areaName),
    el("span", "sep", "·"),
    el("span", undefined, sourceLabel(event.source)),
  );
  body.append(metaLine);

  const side = el("span", "event-side");
  side.append(
    el("span", "sev-pill s" + event.severity, "S" + event.severity),
    timeNode(event.occurred_at, "event-time"),
  );

  row.append(icon, body, side);
  row.addEventListener("click", () => void selectEvent(event.id));
  return row;
}

function timeNode(iso: string, className: string): HTMLElement {
  const node = el("span", className);
  node.dataset.relative = iso;
  node.textContent = relativeTime(iso);
  node.title = formatDateTime(iso);
  return node;
}

function renderNeighborhoodFilter(): void {
  dom.neighborhoodFilter.hidden = !state.neighborhood;
  if (state.neighborhood) {
    dom.neighborhoodName.textContent = state.neighborhoodName || state.neighborhood;
  }
}

function renderMap(): void {
  if (!map) return;
  const events = visibleEvents();
  map.setEvents(events);
  map.setAreas(state.areas);
  map.setAreasVisible(state.showAreas);
  if (!state.initialized) {
    setMapStatus("Loading events…", false);
    return;
  }
  if (events.length === 0) {
    setMapStatus(
      state.events.length === 0
        ? "No events in the last 24 hours. Run the seed utility or post an event."
        : "No events match the current filters.",
      false,
    );
    return;
  }
  setMapStatus("", false);
}

function renderStatus(): void {
  const dot = dom.statusDot;
  dot.classList.remove("is-ok", "is-warn", "is-bad");
  if (state.apiError) {
    dot.classList.add("is-bad");
    dom.statusLabel.textContent = "API error";
    dom.statusDetail.textContent = "retrying automatically";
    return;
  }
  if (!state.overview || !state.summary) {
    dom.statusLabel.textContent = "Connecting";
    dom.statusDetail.textContent = "API + JetStream";
    return;
  }
  const backlog = state.overview.consumer.pending + state.overview.consumer.ack_pending;
  const dead = state.summary.dead_lettered_total;
  if (dead > 0) {
    dot.classList.add("is-warn");
    dom.statusLabel.textContent = "Attention";
    dom.statusDetail.textContent = dead + " dead letter" + (dead === 1 ? "" : "s");
    return;
  }
  if (backlog > 50) {
    dot.classList.add("is-warn");
    dom.statusLabel.textContent = "Backlog";
    dom.statusDetail.textContent = backlog + " messages pending";
    return;
  }
  dot.classList.add("is-ok");
  dom.statusLabel.textContent = "Live";
  dom.statusDetail.textContent =
    state.overview.workers + " workers · " + state.overview.environment;
}

function setMapStatus(message: string, isError: boolean): void {
  dom.mapStatus.hidden = message === "";
  dom.mapStatus.textContent = message;
  dom.mapStatus.classList.toggle("is-error", isError);
}

function setFilterType(type: EventType | "all"): void {
  state.filterType = type;
  renderChips();
  renderFeed();
  renderMap();
}

function applyNeighborhood(id: string, name: string): void {
  state.neighborhood = id;
  state.neighborhoodName = name;
  renderNeighborhoodFilter();
  renderAreas();
  renderFeed();
  renderMap();
  map?.fitArea(id);
}

function clearNeighborhood(): void {
  state.neighborhood = null;
  state.neighborhoodName = "";
  renderNeighborhoodFilter();
  renderAreas();
  renderFeed();
  renderMap();
}

async function selectEvent(id: string): Promise<void> {
  state.selectedId = id;
  state.selected = null;
  state.detailSeq += 1;
  const seq = state.detailSeq;
  map?.select(id, true);
  renderFeed();
  openDrawer();
  renderDetailLoading(dom.detailContent);
  try {
    const { data } = await api.event(id);
    if (seq !== state.detailSeq || state.selectedId !== id) return;
    state.selected = data;
    renderDetail(dom.detailContent, data, detailActions);
  } catch (error) {
    if (seq !== state.detailSeq) return;
    renderDetailError(dom.detailContent, errorMessage(error), closeDetail);
    showError(errorMessage(error));
    handleAuthError(error);
  }
}

const detailActions = {
  onClose: closeDetail,
  onRecenter: (event: EventDetail) => map?.select(event.id, true),
  onSelectArea: (id: string, name: string) => applyNeighborhood(id, name),
};

function closeDetail(): void {
  state.detailSeq += 1;
  state.selectedId = null;
  state.selected = null;
  map?.select(null);
  renderDetailEmpty(dom.detailContent);
  renderFeed();
  closeDrawer();
}

function openDrawer(): void {
  if (!prefersDrawer()) return;
  dom.detail.classList.add("is-open");
  dom.backdrop.hidden = false;
}

function closeDrawer(): void {
  dom.detail.classList.remove("is-open");
  dom.backdrop.hidden = true;
}

async function loadMore(): Promise<void> {
  if (!state.nextCursor || state.loadingMore) return;
  state.loadingMore = true;
  dom.loadMore.disabled = true;
  dom.loadMore.textContent = "Loading…";
  try {
    const page = await api.listEvents({
      limit: 100,
      since: state.since,
      cursor: state.nextCursor,
    });
    const known = new Set(state.events.map((event) => event.id));
    for (const event of page.data) {
      if (!known.has(event.id)) {
        state.events.push(event);
        known.add(event.id);
      }
    }
    state.nextCursor = (page.meta?.next_cursor as string | null | undefined) ?? null;
    renderChips();
    renderFeed();
    renderMap();
  } catch (error) {
    showError(errorMessage(error));
    handleAuthError(error);
  } finally {
    state.loadingMore = false;
    dom.loadMore.disabled = false;
    dom.loadMore.textContent = "Load more";
  }
}

function tick(): void {
  for (const node of document.querySelectorAll<HTMLElement>("[data-relative]")) {
    const iso = node.dataset.relative;
    if (iso) node.textContent = relativeTime(iso);
  }
  if (state.loading) {
    dom.updatedAt.textContent = "Refreshing…";
  } else if (state.lastUpdated) {
    dom.updatedAt.textContent = "Updated " + relativeTime(state.lastUpdated.toISOString());
  } else {
    dom.updatedAt.textContent = "Not yet loaded";
  }
}

function setRefreshBusy(busy: boolean): void {
  dom.refresh.disabled = busy;
  dom.refresh.classList.toggle("is-spinning", busy);
}

function showError(message: string): void {
  state.apiError = message;
  dom.errorMessage.textContent = message;
  dom.errorBanner.hidden = false;
  renderStatus();
}

function hideError(): void {
  state.apiError = null;
  dom.errorBanner.hidden = true;
}

function renderLegend(): void {
  const items = EVENT_TYPES.map((type) => {
    const meta = TYPE_META[type];
    const item = el("span", "legend-item");
    const dot = el("span", "legend-dot");
    dot.style.setProperty("--dot", meta.color);
    item.append(dot, el("span", undefined, meta.short));
    return item;
  });
  dom.legend.replaceChildren(...items);
}

function bindEvents(): void {
  dom.refresh.addEventListener("click", () => void refresh());
  dom.retry.addEventListener("click", () => void refresh());
  dom.autoRefresh.addEventListener("change", () => {
    state.autoRefresh = dom.autoRefresh.checked;
    if (state.autoRefresh) void refresh();
  });
  dom.areasToggle.addEventListener("change", () => {
    state.showAreas = dom.areasToggle.checked;
    map?.setAreasVisible(state.showAreas);
  });
  dom.resetView.addEventListener("click", () => map?.fitEvents(visibleEvents().length > 0 ? visibleEvents() : state.events));
  dom.loadMore.addEventListener("click", () => void loadMore());
  dom.clearNeighborhood.addEventListener("click", clearNeighborhood);
  dom.backdrop.addEventListener("click", closeDetail);
  dom.apiKeyBtn.addEventListener("click", () => openAuthDialog());
  dom.authCancel.addEventListener("click", closeAuthDialog);
  dom.authBackdrop.addEventListener("click", closeAuthDialog);
  dom.authForget.addEventListener("click", () => {
    clearApiKey();
    dom.authInput.value = "";
    dom.authError.hidden = true;
    updateAuthButton();
    dom.authInput.focus();
  });
  dom.authForm.addEventListener("submit", (event) => {
    event.preventDefault();
    const key = dom.authInput.value.trim();
    if (!key) {
      dom.authError.textContent = "Enter an API key first.";
      dom.authError.hidden = false;
      return;
    }
    setApiKey(key);
    updateAuthButton();
    closeAuthDialog();
    hideError();
    void refresh(true);
  });

  dom.search.addEventListener("input", () => {
    window.clearTimeout(searchTimer);
    searchTimer = window.setTimeout(() => {
      state.search = dom.search.value;
      renderFeed();
      renderMap();
    }, 120);
  });

  document.addEventListener("keydown", (event) => {
    if (event.key !== "Escape") return;
    if (!dom.authDialog.hidden) closeAuthDialog();
    else closeDetail();
  });
  window.addEventListener("resize", () => {
    if (!prefersDrawer()) closeDrawer();
  });
}

function init(): void {
  updateAuthButton();
  renderLegend();
  renderChips();
  renderDetailEmpty(dom.detailContent);
  renderStatus();
  tick();
  setMapStatus("Loading events…", false);
  bindEvents();

  try {
    map = new EventMap($("map"), {
      onSelect: (id) => void selectEvent(id),
      onUnavailable: (message) => setMapStatus(message, true),
    });
    const shell = document.querySelector<HTMLElement>(".map-shell");
    if (shell) {
      new ResizeObserver(() => map?.resize()).observe(shell);
    }
  } catch (error) {
    setMapStatus("Map renderer unavailable: " + errorMessage(error), true);
  }

  void refresh(true);
  window.setInterval(() => {
    if (state.autoRefresh && !document.hidden) void refresh();
  }, REFRESH_MS);
  window.setInterval(tick, 1000);
}

init();

export { ApiError };
