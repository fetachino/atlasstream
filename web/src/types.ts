export const EVENT_TYPES = [
  "road_closure",
  "transit_delay",
  "power_outage",
  "severe_weather",
  "accessibility_obstruction",
  "infrastructure_maintenance",
  "emergency_disruption",
] as const;

export type EventType = (typeof EVENT_TYPES)[number];
export type EventStatus = "accepted" | "processing" | "processed" | "failed" | "dead_lettered";

export interface Point {
  latitude: number;
  longitude: number;
}

export interface AreaImpact {
  neighborhood_id: string;
  name: string;
  distance_m: number;
  contains: boolean;
}

export interface AssetImpact {
  asset_id: string;
  name: string;
  asset_type: string;
  distance_m: number;
}

export interface EventRecord {
  id: string;
  type: EventType;
  source: string;
  severity: number;
  description: string;
  location: Point;
  occurred_at: string;
  received_at: string;
  status: EventStatus;
  attempts: number;
  impact_radius_m: number;
  attributes?: Record<string, unknown>;
  last_error?: string;
  published_at?: string | null;
  processed_at?: string | null;
  created_at: string;
  updated_at: string;
  affected_areas?: AreaImpact[];
  affected_asset_count?: number;
}

export interface Enrichment {
  neighborhoods: AreaImpact[];
  assets: AssetImpact[];
}

export interface EventDetail extends EventRecord {
  affected_areas?: AreaImpact[];
  affected_asset_count?: number;
  enrichment?: Enrichment;
}

export interface TypeCount {
  type: EventType;
  count: number;
}

export interface LatencyStats {
  average_ms: number;
  p50_ms: number;
  p95_ms: number;
  p99_ms: number;
}

export interface ThroughputPoint {
  minute: string;
  count: number;
}

export interface AreaSummary {
  neighborhood_id: string;
  name: string;
  event_count: number;
  disruption_score: number;
}

export interface Summary {
  generated_at: string;
  window_seconds: number;
  total_events: number;
  status_counts: Record<string, number>;
  by_type: TypeCount[];
  by_severity: Record<string, number>;
  processing_latency_ms: LatencyStats;
  throughput_last_30m: ThroughputPoint[];
  dead_lettered_total: number;
  top_areas: AreaSummary[];
}

export interface Neighborhood {
  id: string;
  name: string;
  population: number;
  boundary: GeoJSON.MultiPolygon | GeoJSON.Polygon;
}

export interface AreaDisruption {
  neighborhood_id: string;
  name: string;
  population: number;
  event_count: number;
  critical_count: number;
  disruption_score: number;
  affected_assets: number;
  top_event_type: string;
  latest_event_at?: string | null;
  boundary: GeoJSON.MultiPolygon | GeoJSON.Polygon;
}

export interface Overview {
  consumer: { ack_pending: number; pending: number };
  environment: string;
  failure_lab_enabled: boolean;
  max_attempts: number;
  queue_capacity: number;
  status_counts: Record<string, number>;
  uptime_seconds: number;
  version: { version: string; commit: string; build_date: string; go_version: string };
  workers: number;
}

export interface ApiMeta {
  count?: number;
  limit?: number;
  next_cursor?: string | null;
  [key: string]: unknown;
}

export interface ApiEnvelope<T> {
  data: T;
  meta?: ApiMeta;
}
