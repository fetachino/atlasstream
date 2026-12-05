// Package seed generates reproducible Seattle demo data: neighborhood
// polygons, infrastructure assets, and a backlog of realistic events. Seed
// events are marked with source "seed" so they are never confused with
// production data.
package seed

// NeighborhoodSeed is a demo reference polygon.
type NeighborhoodSeed struct {
	ID         string
	Name       string
	Population int
	Ring       [][2]float64 // lon, lat
}

// AssetSeed is a demo infrastructure asset.
type AssetSeed struct {
	ID             string
	Name           string
	AssetType      string
	NeighborhoodID string
	Latitude       float64
	Longitude      float64
}

// Neighborhoods are approximate polygons used only for the demo dataset.
var Neighborhoods = []NeighborhoodSeed{
	{ID: "capitol_hill", Name: "Capitol Hill", Population: 37000, Ring: [][2]float64{{-122.332, 47.623}, {-122.322, 47.638}, {-122.305, 47.634}, {-122.300, 47.622}, {-122.312, 47.612}, {-122.328, 47.614}, {-122.332, 47.623}}},
	{ID: "downtown", Name: "Downtown", Population: 26000, Ring: [][2]float64{{-122.348, 47.606}, {-122.340, 47.617}, {-122.328, 47.615}, {-122.325, 47.600}, {-122.338, 47.596}, {-122.348, 47.606}}},
	{ID: "south_lake_union", Name: "South Lake Union", Population: 18000, Ring: [][2]float64{{-122.345, 47.617}, {-122.340, 47.632}, {-122.322, 47.634}, {-122.318, 47.620}, {-122.330, 47.615}, {-122.345, 47.617}}},
	{ID: "belltown", Name: "Belltown", Population: 12000, Ring: [][2]float64{{-122.356, 47.612}, {-122.352, 47.625}, {-122.340, 47.624}, {-122.340, 47.612}, {-122.356, 47.612}}},
	{ID: "queen_anne", Name: "Queen Anne", Population: 28000, Ring: [][2]float64{{-122.372, 47.625}, {-122.365, 47.646}, {-122.345, 47.645}, {-122.345, 47.626}, {-122.372, 47.625}}},
	{ID: "university_district", Name: "University District", Population: 22000, Ring: [][2]float64{{-122.322, 47.652}, {-122.318, 47.668}, {-122.298, 47.668}, {-122.294, 47.653}, {-122.306, 47.646}, {-122.322, 47.652}}},
	{ID: "ballard", Name: "Ballard", Population: 19000, Ring: [][2]float64{{-122.402, 47.662}, {-122.398, 47.680}, {-122.372, 47.681}, {-122.368, 47.664}, {-122.382, 47.655}, {-122.402, 47.662}}},
	{ID: "fremont", Name: "Fremont", Population: 11000, Ring: [][2]float64{{-122.372, 47.646}, {-122.368, 47.660}, {-122.345, 47.661}, {-122.342, 47.648}, {-122.372, 47.646}}},
	{ID: "west_seattle", Name: "West Seattle", Population: 43000, Ring: [][2]float64{{-122.420, 47.570}, {-122.415, 47.610}, {-122.390, 47.620}, {-122.370, 47.600}, {-122.378, 47.560}, {-122.402, 47.552}, {-122.420, 47.570}}},
	{ID: "beacon_hill", Name: "Beacon Hill", Population: 24000, Ring: [][2]float64{{-122.322, 47.562}, {-122.315, 47.584}, {-122.292, 47.582}, {-122.288, 47.566}, {-122.305, 47.556}, {-122.322, 47.562}}},
	{ID: "rainier_valley", Name: "Rainier Valley", Population: 31000, Ring: [][2]float64{{-122.290, 47.552}, {-122.286, 47.575}, {-122.262, 47.572}, {-122.258, 47.548}, {-122.275, 47.540}, {-122.290, 47.552}}},
	{ID: "northgate", Name: "Northgate", Population: 16000, Ring: [][2]float64{{-122.342, 47.700}, {-122.338, 47.722}, {-122.312, 47.720}, {-122.308, 47.702}, {-122.322, 47.694}, {-122.342, 47.700}}},
}

// Assets are demo infrastructure points used by spatial enrichment.
var Assets = []AssetSeed{
	{ID: "westlake_station", Name: "Westlake Link Station", AssetType: "transit_stop", NeighborhoodID: "downtown", Latitude: 47.6115, Longitude: -122.3375},
	{ID: "symphony_station", Name: "Symphony Link Station", AssetType: "transit_stop", NeighborhoodID: "downtown", Latitude: 47.6075, Longitude: -122.3330},
	{ID: "harborview_medical", Name: "Harborview Medical Center", AssetType: "hospital", NeighborhoodID: "downtown", Latitude: 47.6040, Longitude: -122.3270},
	{ID: "fire_station_2", Name: "Seattle Fire Station 2", AssetType: "fire_station", NeighborhoodID: "downtown", Latitude: 47.6090, Longitude: -122.3400},
	{ID: "broad_street_substation", Name: "Broad Street Substation", AssetType: "substation", NeighborhoodID: "belltown", Latitude: 47.6185, Longitude: -122.3480},
	{ID: "capitol_hill_station", Name: "Capitol Hill Link Station", AssetType: "transit_stop", NeighborhoodID: "capitol_hill", Latitude: 47.6195, Longitude: -122.3205},
	{ID: "garfield_high_school", Name: "Garfield High School", AssetType: "school", NeighborhoodID: "capitol_hill", Latitude: 47.6085, Longitude: -122.3010},
	{ID: "group_health_capitol_hill", Name: "Group Health Capitol Hill", AssetType: "hospital", NeighborhoodID: "capitol_hill", Latitude: 47.6235, Longitude: -122.3220},
	{ID: "seattle_center_monorail", Name: "Seattle Center Monorail", AssetType: "transit_stop", NeighborhoodID: "south_lake_union", Latitude: 47.6215, Longitude: -122.3500},
	{ID: "south_lake_union_substation", Name: "South Lake Union Substation", AssetType: "substation", NeighborhoodID: "south_lake_union", Latitude: 47.6230, Longitude: -122.3350},
	{ID: "seattle_pacific_university", Name: "Seattle Pacific University", AssetType: "school", NeighborhoodID: "queen_anne", Latitude: 47.6490, Longitude: -122.3620},
	{ID: "queen_anne_substation", Name: "Queen Anne Substation", AssetType: "substation", NeighborhoodID: "queen_anne", Latitude: 47.6330, Longitude: -122.3570},
	{ID: "uw_station", Name: "University of Washington Station", AssetType: "transit_stop", NeighborhoodID: "university_district", Latitude: 47.6495, Longitude: -122.3035},
	{ID: "uw_medical_center", Name: "UW Medical Center", AssetType: "hospital", NeighborhoodID: "university_district", Latitude: 47.6490, Longitude: -122.3070},
	{ID: "roosevelt_high_school", Name: "Roosevelt High School", AssetType: "school", NeighborhoodID: "university_district", Latitude: 47.6610, Longitude: -122.3170},
	{ID: "ballard_transit_center", Name: "Ballard Transit Center", AssetType: "transit_stop", NeighborhoodID: "ballard", Latitude: 47.6685, Longitude: -122.3860},
	{ID: "swedish_ballard", Name: "Swedish Ballard", AssetType: "hospital", NeighborhoodID: "ballard", Latitude: 47.6680, Longitude: -122.3830},
	{ID: "ballard_high_school", Name: "Ballard High School", AssetType: "school", NeighborhoodID: "ballard", Latitude: 47.6720, Longitude: -122.3880},
	{ID: "fremont_substation", Name: "Fremont Substation", AssetType: "substation", NeighborhoodID: "fremont", Latitude: 47.6510, Longitude: -122.3560},
	{ID: "alki_water_taxi", Name: "Alki Water Taxi", AssetType: "transit_stop", NeighborhoodID: "west_seattle", Latitude: 47.5905, Longitude: -122.3800},
	{ID: "delridge_substation", Name: "Delridge Substation", AssetType: "substation", NeighborhoodID: "west_seattle", Latitude: 47.5580, Longitude: -122.3620},
	{ID: "west_seattle_emergency_center", Name: "West Seattle Emergency Center", AssetType: "fire_station", NeighborhoodID: "west_seattle", Latitude: 47.5680, Longitude: -122.3860},
	{ID: "beacon_hill_reservoir", Name: "Beacon Hill Reservoir", AssetType: "public_facility", NeighborhoodID: "beacon_hill", Latitude: 47.5680, Longitude: -122.3070},
	{ID: "beacon_hill_station", Name: "Beacon Hill Link Station", AssetType: "transit_stop", NeighborhoodID: "beacon_hill", Latitude: 47.5790, Longitude: -122.3110},
	{ID: "rainier_beach_station", Name: "Rainier Beach Link Station", AssetType: "transit_stop", NeighborhoodID: "rainier_valley", Latitude: 47.5525, Longitude: -122.2770},
	{ID: "rainier_valley_emergency_center", Name: "Rainier Valley Emergency Center", AssetType: "fire_station", NeighborhoodID: "rainier_valley", Latitude: 47.5590, Longitude: -122.2800},
	{ID: "northgate_station", Name: "Northgate Link Station", AssetType: "transit_stop", NeighborhoodID: "northgate", Latitude: 47.7060, Longitude: -122.3210},
	{ID: "northgate_substation", Name: "Northgate Substation", AssetType: "substation", NeighborhoodID: "northgate", Latitude: 47.7120, Longitude: -122.3300},
}

// Event templates keep demo descriptions plausible and type-specific.
type eventTemplate struct {
	Type         string
	Descriptions []string
}

var eventTemplates = []eventTemplate{
	{Type: "road_closure", Descriptions: []string{
		"Lane closure due to water main repair",
		"Full closure for crane placement",
		"Intersection closed after collision",
		"Bridge maintenance reduces traffic to one lane",
	}},
	{Type: "transit_delay", Descriptions: []string{
		"Link light rail experiencing 12 minute delays",
		"Bus route 44 delayed by construction traffic",
		"Streetcar stopped for mechanical inspection",
		"Signal problem causing northbound delays",
	}},
	{Type: "power_outage", Descriptions: []string{
		"Feeder outage affecting several blocks",
		"Planned equipment replacement causes temporary outage",
		"Transformer failure reported by field crew",
		"Overhead line damaged by fallen branch",
	}},
	{Type: "severe_weather", Descriptions: []string{
		"High wind advisory with debris on roadway",
		"Heavy rain causing localized flooding",
		"Ice accumulation on elevated structures",
		"Lightning strike reported near substation",
	}},
	{Type: "accessibility_obstruction", Descriptions: []string{
		"Elevator out of service at station entrance",
		"Sidewalk blocked by construction fencing",
		"Tactile paving damaged at crossing",
		"Wheelchair ramp obstructed by parked vehicle",
	}},
	{Type: "infrastructure_maintenance", Descriptions: []string{
		"Scheduled pavement resurfacing",
		"Traffic signal controller upgrade",
		"Water utility valve replacement",
		"Overhead wire inspection at intersection",
	}},
	{Type: "emergency_disruption", Descriptions: []string{
		"Gas leak response closes two blocks",
		"Building evacuation near transit corridor",
		"Police activity restricts access to station",
		"Fire response requires traffic diversion",
	}},
}
