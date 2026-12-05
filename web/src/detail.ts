import type { AreaImpact, AssetImpact, EventDetail } from "./types";
import {
  formatClock,
  formatDateTime,
  formatDistance,
  severityLabel,
  sourceLabel,
  statusLabel,
  typeMeta,
} from "./format";
import { el } from "./ui";

export interface DetailActions {
  onClose: () => void;
  onRecenter: (event: EventDetail) => void;
  onSelectArea: (id: string, name: string) => void;
}

export function renderDetailEmpty(container: HTMLElement): void {
  const wrap = el("div", "detail-empty");
  const mark = el("div", "detail-empty-mark");
  mark.innerHTML =
    '<svg viewBox="0 0 48 48" aria-hidden="true"><circle cx="24" cy="24" r="19" fill="none" stroke="currentColor"/><circle cx="24" cy="24" r="11" fill="none" stroke="currentColor" opacity=".6"/><path d="M24 5a19 19 0 0 1 16.4 9.5" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"/><circle cx="24" cy="24" r="3" fill="currentColor"/></svg>';
  wrap.append(
    mark,
    el("h2", undefined, "No event selected"),
    el(
      "p",
      undefined,
      "Choose a marker on the map or an event in the stream to inspect spatial enrichment and the processing timeline.",
    ),
  );
  container.replaceChildren(wrap);
}

export function renderDetailLoading(container: HTMLElement): void {
  const card = el("div", "detail-card");
  card.append(
    el("p", "panel-hint", "Loading event detail…"),
    el("h2", "detail-title", "Fetching enrichment and processing history"),
    el("p", "empty-copy", "The dashboard keeps the last list snapshot while this request is in flight."),
  );
  container.replaceChildren(card);
}

export function renderDetailError(container: HTMLElement, message: string, onClose: () => void): void {
  const card = el("div", "detail-card");
  const head = el("div", "detail-head");
  const close = closeButton(onClose);
  head.append(el("span", "detail-type", "Event detail"), close);
  card.append(head, el("div", "error-text", message));
  container.replaceChildren(card);
}

export function renderDetail(container: HTMLElement, event: EventDetail, actions: DetailActions): void {
  const meta = typeMeta(event.type);
  const card = el("div", "detail-card");
  card.style.setProperty("--c", meta.color);

  const head = el("div", "detail-head");
  const type = el("span", "detail-type");
  const dot = el("span", "legend-dot");
  dot.style.setProperty("--dot", meta.color);
  type.append(dot, meta.label);
  head.append(type, closeButton(actions.onClose));

  const title = el("h2", "detail-title", event.description);
  const sub = el("div", "detail-sub");
  const status = el("span", "status-pill status-" + safeClass(event.status), statusLabel(event.status));
  const severity = el("span", "muted-pill", "S" + event.severity + " · " + severityLabel(event.severity));
  const source = el("span", "muted-pill", sourceLabel(event.source));
  sub.append(status, severity, source);
  card.append(head, title, sub);

  card.append(
    statGrid([
      ["Attempts", String(event.attempts)],
      ["Impact radius", formatDistance(event.impact_radius_m)],
      ["Areas", String(event.enrichment?.neighborhoods.length ?? event.affected_areas?.length ?? 0)],
      ["Assets", String(event.enrichment?.assets.length ?? event.affected_asset_count ?? 0)],
    ]),
  );

  card.append(
    section(
      "Processing timeline",
      timeline([
        {
          label: "Received",
          time: event.received_at,
          done: true,
        },
        {
          label: "Published to JetStream",
          time: event.published_at ?? null,
          done: Boolean(event.published_at),
        },
        {
          label: "Spatially enriched and persisted",
          time: event.processed_at ?? null,
          done: Boolean(event.processed_at),
        },
      ]),
    ),
  );

  if (event.last_error) {
    const errorSection = section("Last error", el("div", "error-text", event.last_error));
    card.append(errorSection);
  }

  const neighborhoods = event.enrichment?.neighborhoods ?? event.affected_areas ?? [];
  card.append(section("Affected areas", neighborhoodTags(neighborhoods, actions.onSelectArea)));

  const assets = event.enrichment?.assets ?? [];
  card.append(section("Infrastructure assets", assetList(assets)));

  card.append(section("Location", locationBlock(event, actions.onRecenter)));

  const attributes = Object.entries(event.attributes ?? {});
  card.append(
    section(
      "Attributes",
      attributes.length === 0
        ? el("p", "empty-copy", "No attributes were attached to this event.")
        : attributeTable(attributes),
    ),
  );

  card.append(section("Identifiers", identifierBlock(event.id)));

  container.replaceChildren(card);
}

function closeButton(onClose: () => void): HTMLButtonElement {
  const button = el("button", "detail-close", "×");
  button.type = "button";
  button.setAttribute("aria-label", "Close event detail");
  button.addEventListener("click", onClose);
  return button;
}

function safeClass(status: string): string {
  return status.replace(/[^a-z_]/g, "");
}

function section(title: string, body: HTMLElement): HTMLElement {
  const wrap = el("section", "detail-section");
  const heading = el("h3", undefined, title);
  wrap.append(heading, body);
  return wrap;
}

function statGrid(items: [string, string][]): HTMLElement {
  const grid = el("div", "stat-grid");
  for (const [label, value] of items) {
    const stat = el("dl", "stat");
    stat.append(el("dt", undefined, label), el("dd", undefined, value));
    grid.append(stat);
  }
  return grid;
}

interface TimelineStep {
  label: string;
  time: string | null;
  done: boolean;
}

function timeline(steps: TimelineStep[]): HTMLElement {
  const list = el("div", "timeline");
  for (const step of steps) {
    const row = el("div", "timeline-step " + (step.done ? "is-done" : "is-pending"));
    const dot = el("span", "timeline-dot");
    const label = el("span", "timeline-label", step.label);
    const time = el(
      "span",
      "timeline-time",
      step.time ? formatClock(step.time) : "pending",
    );
    if (step.time) time.title = formatDateTime(step.time);
    row.append(dot, label, time);
    list.append(row);
  }
  return list;
}

function neighborhoodTags(
  areas: AreaImpact[],
  onSelect: (id: string, name: string) => void,
): HTMLElement {
  if (areas.length === 0) {
    return el("p", "empty-copy", "No neighborhood polygons intersect this event's impact radius.");
  }
  const list = el("div", "tag-list");
  for (const area of areas) {
    const button = el("button", "tag");
    button.type = "button";
    button.title = "Filter the stream to " + area.name;
    button.append(el("span", undefined, area.name));
    const detail = area.contains ? "contains event" : formatDistance(area.distance_m);
    button.append(el("span", "asset-meta", detail));
    button.addEventListener("click", () => onSelect(area.neighborhood_id, area.name));
    list.append(button);
  }
  return list;
}

function assetList(assets: AssetImpact[]): HTMLElement {
  if (assets.length === 0) {
    return el("p", "empty-copy", "No infrastructure assets fall within the impact radius.");
  }
  const list = el("div", "asset-list");
  for (const asset of assets) {
    const row = el("div", "asset-row");
    row.append(
      el("span", "asset-name", asset.name),
      el(
        "span",
        "asset-meta",
        asset.asset_type.replaceAll("_", " ") + " · " + formatDistance(asset.distance_m),
      ),
    );
    list.append(row);
  }
  return list;
}

function locationBlock(event: EventDetail, onRecenter: (event: EventDetail) => void): HTMLElement {
  const block = el("div");
  const coords = el("div", "coords");
  const code = el(
    "code",
    undefined,
    event.location.latitude.toFixed(5) + ", " + event.location.longitude.toFixed(5),
  );
  const recenter = el("button", "link-btn", "Recenter");
  recenter.type = "button";
  recenter.addEventListener("click", () => onRecenter(event));
  coords.append(code, recenter);
  block.append(coords);
  const occurred = el("p", "empty-copy");
  const occurredTime = el("span");
  occurredTime.dataset.relative = event.occurred_at;
  occurred.textContent = "Occurred ";
  occurred.append(occurredTime);
  block.append(occurred);
  return block;
}

function attributeTable(attributes: [string, unknown][]): HTMLElement {
  const table = el("div", "attr-table");
  for (const [key, value] of attributes) {
    const row = el("div", "attr-row");
    const rendered =
      typeof value === "string" ? value : JSON.stringify(value);
    row.append(el("span", "attr-key", key), el("span", "attr-value", rendered));
    table.append(row);
  }
  return table;
}

function identifierBlock(id: string): HTMLElement {
  const row = el("div", "id-row");
  row.append(el("code", "id-value", id));
  const copy = el("button", "link-btn", "Copy");
  copy.type = "button";
  copy.addEventListener("click", () => {
    void navigator.clipboard
      .writeText(id)
      .then(() => {
        copy.textContent = "Copied";
        window.setTimeout(() => {
          copy.textContent = "Copy";
        }, 1500);
      })
      .catch(() => {
        copy.textContent = "Copy failed";
      });
  });
  row.append(copy);
  return row;
}
