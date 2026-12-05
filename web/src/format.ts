import type { EventStatus, EventType } from "./types";

interface TypeMeta {
  label: string;
  short: string;
  color: string;
  icon: string;
}

const icon = (path: string): string =>
  `<svg viewBox="0 0 20 20" aria-hidden="true">${path}</svg>`;

export const TYPE_META: Record<EventType, TypeMeta> = {
  road_closure: {
    label: "Road closure",
    short: "Road",
    color: "#ff8a4c",
    icon: icon(
      '<path d="M4 16 8 4h4l4 12" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linejoin="round"/><path d="M10 5.5v2M10 10v2M10 14.5v1" stroke="currentColor" stroke-width="1.6" stroke-linecap="round"/>',
    ),
  },
  transit_delay: {
    label: "Transit delay",
    short: "Transit",
    color: "#ffd166",
    icon: icon(
      '<circle cx="10" cy="10" r="6.2" fill="none" stroke="currentColor" stroke-width="1.6"/><path d="M10 6.4V10l2.4 1.6" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"/>',
    ),
  },
  power_outage: {
    label: "Power outage",
    short: "Power",
    color: "#ff6b6b",
    icon: icon(
      '<path d="M11 2.5 5.5 11H9l-1 6.5L14.5 9H11l0-6.5Z" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linejoin="round"/>',
    ),
  },
  severe_weather: {
    label: "Severe weather",
    short: "Weather",
    color: "#4cc9f0",
    icon: icon(
      '<path d="M6 14.5h7.2a3 3 0 0 0 .3-6 4.4 4.4 0 0 0-8.4-1.2A3.6 3.6 0 0 0 6 14.5Z" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linejoin="round"/><path d="m8.5 16.5 1-2M12 16.5l1-2" stroke="currentColor" stroke-width="1.5" stroke-linecap="round"/>',
    ),
  },
  accessibility_obstruction: {
    label: "Accessibility obstruction",
    short: "Accessibility",
    color: "#c084fc",
    icon: icon(
      '<circle cx="10" cy="4.6" r="1.7" fill="currentColor"/><path d="M10 7v4.2h3.4M10 11.2 7.2 17M10 9.2 6.8 11" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"/>',
    ),
  },
  infrastructure_maintenance: {
    label: "Infrastructure maintenance",
    short: "Maintenance",
    color: "#9db0c3",
    icon: icon(
      '<path d="M12.8 3.4a4 4 0 0 0-5.2 5.2L3.8 12.4a1.5 1.5 0 0 0 0 2.1l1.7 1.7a1.5 1.5 0 0 0 2.1 0l3.8-3.8a4 4 0 0 0 5.2-5.2l-2.4 2.4-2.1-.4-.4-2.1 2.4-2.4-.5-1.3Z" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linejoin="round"/>',
    ),
  },
  emergency_disruption: {
    label: "Emergency disruption",
    short: "Emergency",
    color: "#f472b6",
    icon: icon(
      '<path d="M10 2.8 17.5 16H2.5L10 2.8Z" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linejoin="round"/><path d="M10 7.2v4.2" stroke="currentColor" stroke-width="1.7" stroke-linecap="round"/><circle cx="10" cy="14" r=".9" fill="currentColor"/>',
    ),
  },
};

export function typeMeta(type: string): TypeMeta {
  return TYPE_META[type as EventType] ?? {
    label: type.replaceAll("_", " "),
    short: type,
    color: "#9db0c3",
    icon: icon('<circle cx="10" cy="10" r="4" fill="none" stroke="currentColor" stroke-width="1.6"/>'),
  };
}

export function severityLabel(severity: number): string {
  if (severity >= 5) return "Critical";
  if (severity === 4) return "High";
  if (severity === 3) return "Elevated";
  if (severity === 2) return "Moderate";
  return "Low";
}

export function statusLabel(status: EventStatus | string): string {
  return status.replaceAll("_", " ");
}

export function sourceLabel(source: string): string {
  return source === "seed" ? "seed data" : source;
}

export function relativeTime(iso: string | null | undefined, now = Date.now()): string {
  if (!iso) return "—";
  const then = new Date(iso).getTime();
  if (Number.isNaN(then)) return "—";
  const diff = Math.round((then - now) / 1000);
  const abs = Math.abs(diff);
  if (abs < 10) return diff >= 0 ? "now" : "just now";
  const suffix = (v: string) => (diff >= 0 ? `in ${v}` : `${v} ago`);
  if (abs < 60) return suffix(`${abs}s`);
  if (abs < 3600) return suffix(`${Math.round(abs / 60)}m`);
  if (abs < 86400) return suffix(`${Math.round(abs / 3600)}h`);
  return suffix(`${Math.round(abs / 86400)}d`);
}

export function formatClock(iso: string | null | undefined): string {
  if (!iso) return "—";
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return "—";
  return new Intl.DateTimeFormat(undefined, {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12: false,
  }).format(date);
}

export function formatDateTime(iso: string | null | undefined): string {
  if (!iso) return "—";
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return "—";
  return new Intl.DateTimeFormat(undefined, {
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
    hour12: false,
  }).format(date);
}

export function formatLatency(ms: number): string {
  if (!Number.isFinite(ms) || ms <= 0) return "0 ms";
  if (ms < 1) return "<1 ms";
  if (ms < 1000) return `${Math.round(ms)} ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(1)} s`;
  return `${(ms / 60_000).toFixed(1)} min`;
}

export function compactNumber(value: number): string {
  return new Intl.NumberFormat(undefined, { notation: "compact", maximumFractionDigits: 1 }).format(value);
}

export function durationSeconds(seconds: number): string {
  if (!Number.isFinite(seconds) || seconds <= 0) return "0s";
  const days = Math.floor(seconds / 86400);
  const hours = Math.floor((seconds % 86400) / 3600);
  const minutes = Math.floor((seconds % 3600) / 60);
  if (days > 0) return `${days}d ${hours}h`;
  if (hours > 0) return `${hours}h ${minutes}m`;
  if (minutes > 0) return `${minutes}m ${Math.floor(seconds % 60)}s`;
  return `${Math.floor(seconds)}s`;
}

export function formatDistance(meters: number): string {
  if (meters >= 1000) return `${(meters / 1000).toFixed(1)} km`;
  return `${Math.round(meters)} m`;
}
