import maplibregl, {
  LngLatBounds,
  type GeoJSONSource,
  type Map as MapLibreMap,
  type StyleSpecification,
} from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
import type { Feature, FeatureCollection, MultiPolygon, Point, Polygon } from "geojson";
import type { AreaDisruption, EventRecord } from "./types";
import { TYPE_META, relativeTime, typeMeta } from "./format";

const TYPE_COLORS = Object.fromEntries(
  Object.entries(TYPE_META).map(([type, meta]) => [type, meta.color]),
) as Record<string, string>;

const colorMatch: unknown[] = ["match", ["get", "type"]];
for (const [type, color] of Object.entries(TYPE_COLORS)) {
  colorMatch.push(type, color);
}
colorMatch.push("#9db0c3");
const COLOR_MATCH = colorMatch as unknown as maplibregl.ExpressionSpecification;

const EMPTY: FeatureCollection<Point> = { type: "FeatureCollection", features: [] };

const STYLE: StyleSpecification = {
  version: 8,
  glyphs: "https://demotiles.maplibre.org/font/{fontstack}/{range}.pbf",
  sources: {
    basemap: {
      type: "raster",
      tiles: [
        "https://services.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Base/MapServer/tile/{z}/{y}/{x}",
      ],
      tileSize: 256,
      attribution:
        'Tiles &copy; <a href="https://www.esri.com/">Esri</a> &mdash; Esri, HERE, Garmin, &copy; OpenStreetMap contributors',
    },
  },
  layers: [
    { id: "background", type: "background", paint: { "background-color": "#0a1119" } },
    {
      id: "basemap",
      type: "raster",
      source: "basemap",
      paint: {
        "raster-opacity": 0.92,
        "raster-saturation": -0.15,
        "raster-contrast": 0.08,
        "raster-brightness-max": 0.9,
      },
    },
  ],
};

export interface MapOptions {
  onSelect: (eventId: string) => void;
  onUnavailable?: (message: string) => void;
}

interface EventProperties {
  id: string;
  type: string;
  severity: number;
  description: string;
  occurred_at: string;
}

interface AreaProperties {
  id: string;
  name: string;
  score: number;
  events: number;
}

export class EventMap {
  private readonly map: MapLibreMap;
  private readonly opts: MapOptions;
  private readonly popup: maplibregl.Popup;
  private events: EventRecord[] = [];
  private areaFeatures: Feature<Polygon | MultiPolygon, AreaProperties>[] = [];
  private selectedId: string | null = null;
  private ready = false;
  private pendingFit = false;
  private pendingSelect: string | null = null;
  private areasVisible = true;
  private readonly styleUrl = import.meta.env.VITE_BASEMAP_STYLE as string | undefined;

  constructor(container: HTMLElement, opts: MapOptions) {
    this.opts = opts;
    this.map = new maplibregl.Map({
      container,
      style: this.styleUrl || STYLE,
      center: [-122.3321, 47.6062],
      zoom: 11.1,
      minZoom: 8,
      maxZoom: 18,
      attributionControl: false,
    });
    this.popup = new maplibregl.Popup({
      closeButton: false,
      closeOnClick: false,
      offset: 12,
      maxWidth: "260px",
    });

    this.map.addControl(new maplibregl.NavigationControl({ showCompass: false }), "bottom-right");
    this.map.addControl(new maplibregl.AttributionControl({ compact: true }), "bottom-right");

    this.map.on("load", () => {
      this.ready = true;
      this.addLayers();
      this.map.resize();
      this.syncEvents();
      this.syncAreas();
      this.syncSelection();
      if (this.pendingFit) {
        this.pendingFit = false;
        this.fitEvents(this.events);
      }
      if (this.pendingSelect) {
        const id = this.pendingSelect;
        this.pendingSelect = null;
        this.select(id, true);
      }
    });

    this.map.on("error", (event) => {
      console.warn("map error", event.error);
    });

    this.bindInteractions();
  }

  private addLayers(): void {
    this.map.addSource("areas", { type: "geojson", data: emptyCollection() });
    this.map.addSource("impact", { type: "geojson", data: emptyCollection() });
    this.map.addSource("events", {
      type: "geojson",
      data: EMPTY,
      cluster: true,
      clusterMaxZoom: 13,
      clusterRadius: 46,
    });
    this.map.addSource("selected", { type: "geojson", data: emptyCollection() });

    this.map.addLayer({
      id: "areas-fill",
      type: "fill",
      source: "areas",
      paint: {
        "fill-color": "#ff8a4c",
        "fill-opacity": ["interpolate", ["linear"], ["get", "score"], 0, 0.02, 12, 0.05, 30, 0.1, 60, 0.15],
      },
    });
    this.map.addLayer({
      id: "areas-line",
      type: "line",
      source: "areas",
      paint: {
        "line-color": "#ffb454",
        "line-width": 1,
        "line-opacity": 0.24,
        "line-dasharray": [3, 3],
      },
    });
    this.map.addLayer({
      id: "impact-fill",
      type: "fill",
      source: "impact",
      paint: { "fill-color": COLOR_MATCH, "fill-opacity": 0.08 },
    });
    this.map.addLayer({
      id: "impact-line",
      type: "line",
      source: "impact",
      paint: {
        "line-color": COLOR_MATCH,
        "line-width": 1.2,
        "line-opacity": 0.55,
        "line-dasharray": [2, 2],
      },
    });
    this.map.addLayer({
      id: "events-clusters",
      type: "circle",
      source: "events",
      filter: ["has", "point_count"],
      paint: {
        "circle-color": "#ffb454",
        "circle-opacity": 0.92,
        "circle-radius": ["step", ["get", "point_count"], 13, 5, 17, 20, 22, 60, 30],
        "circle-stroke-color": "#090e14",
        "circle-stroke-width": 3,
      },
    });
    if (!this.styleUrl) {
      this.map.addLayer({
        id: "events-cluster-count",
        type: "symbol",
        source: "events",
        filter: ["has", "point_count"],
        layout: {
          "text-field": ["get", "point_count_abbreviated"],
          "text-font": ["Open Sans Semibold"],
          "text-size": 11,
          "text-allow-overlap": true,
          "text-ignore-placement": true,
        },
        paint: { "text-color": "#231604" },
      });
    }
    this.map.addLayer({
      id: "events-point",
      type: "circle",
      source: "events",
      filter: ["!", ["has", "point_count"]],
      paint: {
        "circle-color": COLOR_MATCH,
        "circle-radius": ["interpolate", ["linear"], ["get", "severity"], 1, 3.5, 3, 5.5, 5, 9],
        "circle-stroke-color": "#070b10",
        "circle-stroke-width": 1.6,
        "circle-opacity": 0.95,
      },
    });
    this.map.addLayer({
      id: "selected-halo",
      type: "circle",
      source: "selected",
      paint: {
        "circle-radius": 18,
        "circle-color": "#ffb454",
        "circle-opacity": 0.14,
        "circle-stroke-color": "#ffb454",
        "circle-stroke-width": 1,
        "circle-stroke-opacity": 0.6,
      },
    });
    this.map.addLayer({
      id: "events-selected",
      type: "circle",
      source: "selected",
      paint: {
        "circle-radius": 7,
        "circle-color": COLOR_MATCH,
        "circle-stroke-color": "#ffffff",
        "circle-stroke-width": 2,
      },
    });

    this.setAreasVisible(this.areasVisible);
  }

  private bindInteractions(): void {
    this.map.on("click", "events-clusters", (event) => {
      const feature = event.features?.[0];
      const clusterId = feature?.properties?.cluster_id as number | undefined;
      const source = this.map.getSource("events") as GeoJSONSource | undefined;
      if (clusterId === undefined || !source || !feature) return;
      const coordinates = (feature.geometry as Point).coordinates as [number, number];
      void source.getClusterExpansionZoom(clusterId).then((zoom) => {
        this.map.easeTo({ center: coordinates, zoom, duration: 600 });
      });
    });

    this.map.on("click", "events-point", (event) => {
      const feature = event.features?.[0];
      const id = feature?.properties?.id as string | undefined;
      if (id) this.opts.onSelect(id);
    });

    for (const layer of ["events-point", "events-clusters"]) {
      this.map.on("mouseenter", layer, () => {
        this.map.getCanvas().style.cursor = "pointer";
      });
      this.map.on("mouseleave", layer, () => {
        this.map.getCanvas().style.cursor = "";
        this.popup.remove();
      });
    }

    this.map.on("mousemove", "events-point", (event) => {
      const feature = event.features?.[0];
      if (!feature) return;
      const props = feature.properties as EventProperties;
      const meta = typeMeta(props.type);
      const node = document.createElement("div");
      const type = document.createElement("div");
      type.className = "map-popup-type";
      const dot = document.createElement("span");
      dot.className = "legend-dot";
      dot.style.setProperty("--dot", meta.color);
      type.append(dot, meta.label);
      const title = document.createElement("div");
      title.className = "map-popup-title";
      title.textContent = props.description;
      const metaLine = document.createElement("div");
      metaLine.className = "map-popup-meta";
      metaLine.textContent = `Severity ${props.severity} · ${relativeTime(props.occurred_at)}`;
      node.append(type, title, metaLine);
      const point = feature.geometry as Point;
      this.popup.setLngLat(point.coordinates as [number, number]).setDOMContent(node).addTo(this.map);
    });

    this.map.on("mousemove", "events-clusters", (event) => {
      const feature = event.features?.[0];
      if (!feature) return;
      const node = document.createElement("div");
      node.className = "map-popup-title";
      node.textContent = `${feature.properties?.point_count ?? 0} events in this area`;
      const hint = document.createElement("div");
      hint.className = "map-popup-meta";
      hint.textContent = "Click to zoom in";
      node.append(hint);
      const coordinates = (feature.geometry as Point).coordinates as [number, number];
      this.popup.setLngLat(coordinates).setDOMContent(node).addTo(this.map);
    });
  }

  setEvents(events: EventRecord[]): void {
    this.events = events;
    if (this.selectedId && !events.some((event) => event.id === this.selectedId)) {
      this.selectedId = null;
    }
    this.syncEvents();
    this.syncSelection();
  }

  private syncEvents(): void {
    if (!this.ready) return;
    const source = this.map.getSource("events") as GeoJSONSource | undefined;
    if (!source) return;
    const features: Feature<Point, EventProperties>[] = this.events.map((event) => ({
      type: "Feature",
      geometry: { type: "Point", coordinates: [event.location.longitude, event.location.latitude] },
      properties: {
        id: event.id,
        type: event.type,
        severity: event.severity,
        description: event.description,
        occurred_at: event.occurred_at,
      },
    }));
    source.setData({ type: "FeatureCollection", features });
  }

  setAreas(areas: AreaDisruption[]): void {
    this.areaFeatures = areas
      .filter((area) => Boolean(area.boundary))
      .map((area) => ({
        type: "Feature",
        geometry: area.boundary,
        properties: {
          id: area.neighborhood_id,
          name: area.name,
          score: area.disruption_score,
          events: area.event_count,
        },
      }));
    this.syncAreas();
  }

  private syncAreas(): void {
    if (!this.ready) return;
    const source = this.map.getSource("areas") as GeoJSONSource | undefined;
    if (!source) return;
    source.setData({ type: "FeatureCollection", features: this.areaFeatures });
  }

  setAreasVisible(visible: boolean): void {
    this.areasVisible = visible;
    if (!this.ready) return;
    for (const layer of ["areas-fill", "areas-line"]) {
      if (this.map.getLayer(layer)) {
        this.map.setLayoutProperty(layer, "visibility", visible ? "visible" : "none");
      }
    }
  }

  select(id: string | null, fly = false): void {
    this.selectedId = id;
    if (fly && id && !this.ready) {
      this.pendingSelect = id;
      return;
    }
    this.syncSelection();
    if (!fly || !id) return;
    const event = this.events.find((candidate) => candidate.id === id);
    if (!event) return;
    this.map.flyTo({
      center: [event.location.longitude, event.location.latitude],
      zoom: Math.max(this.map.getZoom(), 13.4),
      duration: 650,
      essential: true,
    });
  }

  private syncSelection(): void {
    if (!this.ready) return;
    const selectedSource = this.map.getSource("selected") as GeoJSONSource | undefined;
    const impactSource = this.map.getSource("impact") as GeoJSONSource | undefined;
    const event = this.selectedId ? this.events.find((candidate) => candidate.id === this.selectedId) : undefined;
    if (!event) {
      selectedSource?.setData(emptyCollection());
      impactSource?.setData(emptyCollection());
      return;
    }
    selectedSource?.setData({
      type: "FeatureCollection",
      features: [{
        type: "Feature",
        geometry: { type: "Point", coordinates: [event.location.longitude, event.location.latitude] },
        properties: { type: event.type },
      }],
    });
    if (event.impact_radius_m > 0) {
      impactSource?.setData({
        type: "FeatureCollection",
        features: [{
          type: "Feature",
          geometry: {
            type: "Polygon",
            coordinates: [circleCoordinates(event.location.latitude, event.location.longitude, event.impact_radius_m)],
          },
          properties: { type: event.type },
        }],
      });
    } else {
      impactSource?.setData(emptyCollection());
    }
  }

  fitEvents(events: EventRecord[] = this.events): void {
    if (!this.ready) {
      this.pendingFit = true;
      return;
    }
    if (events.length === 0) return;
    const bounds = new LngLatBounds();
    for (const event of events) {
      bounds.extend([event.location.longitude, event.location.latitude]);
    }
    this.map.fitBounds(bounds, { padding: { top: 92, right: 70, bottom: 96, left: 70 }, maxZoom: 12.6, duration: 700 });
  }

  fitArea(id: string): void {
    if (!this.ready) return;
    const feature = this.areaFeatures.find((candidate) => candidate.properties.id === id);
    if (!feature) return;
    const bounds = new LngLatBounds();
    extendCoordinates(bounds, feature.geometry.coordinates);
    this.map.fitBounds(bounds, { padding: 70, maxZoom: 13.4, duration: 700 });
  }

  resize(): void {
    this.map.resize();
  }
}

function emptyCollection(): FeatureCollection {
  return { type: "FeatureCollection", features: [] };
}

function extendCoordinates(bounds: LngLatBounds, coordinates: unknown): void {
  if (!Array.isArray(coordinates)) return;
  if (typeof coordinates[0] === "number" && typeof coordinates[1] === "number") {
    bounds.extend([coordinates[0], coordinates[1]]);
    return;
  }
  for (const item of coordinates) {
    extendCoordinates(bounds, item);
  }
}

// circleCoordinates builds a closed ring approximating a metric radius.
function circleCoordinates(latitude: number, longitude: number, meters: number, steps = 64): [number, number][] {
  const earthRadius = 6_378_137;
  const angular = meters / earthRadius;
  const lat1 = (latitude * Math.PI) / 180;
  const lon1 = (longitude * Math.PI) / 180;
  const ring: [number, number][] = [];
  for (let i = 0; i <= steps; i += 1) {
    const bearing = (i / steps) * Math.PI * 2;
    const lat2 = Math.asin(
      Math.sin(lat1) * Math.cos(angular) + Math.cos(lat1) * Math.sin(angular) * Math.cos(bearing),
    );
    const lon2 =
      lon1 +
      Math.atan2(
        Math.sin(bearing) * Math.sin(angular) * Math.cos(lat1),
        Math.cos(angular) - Math.sin(lat1) * Math.sin(lat2),
      );
    ring.push([(lon2 * 180) / Math.PI, (lat2 * 180) / Math.PI]);
  }
  return ring;
}

