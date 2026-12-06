package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/fetachino/atlasstream/internal/config"
	"github.com/fetachino/atlasstream/internal/domain"
	"github.com/fetachino/atlasstream/internal/geography"
	"github.com/fetachino/atlasstream/internal/observability"
	"github.com/fetachino/atlasstream/internal/store"
)

// geoImport loads a WGS84 GeoJSON reference catalog into PostgreSQL. The
// import is transactional and upserts by feature ID, so it is safe to run
// against an existing deployment without deleting historical enrichment.
func geoImport(args []string) int {
	fs := flag.NewFlagSet("geo-import", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	neighborhoodsPath := fs.String("neighborhoods", "", "FeatureCollection of neighborhood polygons (required)")
	assetsPath := fs.String("assets", "", "optional FeatureCollection of point assets")
	dryRun := fs.Bool("dry-run", false, "validate the files without writing to PostgreSQL")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 || *neighborhoodsPath == "" {
		fmt.Fprintln(os.Stderr, "usage: atlasstream geo-import --neighborhoods <file.geojson> [--assets <file.geojson>] [--dry-run]")
		return 2
	}
	catalog, err := geography.Load(*neighborhoodsPath, *assetsPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "geography: %v\n", err)
		return 1
	}
	fmt.Printf("validated neighborhoods=%d assets=%d\n", len(catalog.Neighborhoods), len(catalog.Assets))
	if *dryRun {
		return 0
	}

	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "configuration: %v\n", err)
		return 1
	}
	log := observability.NewLogger(*cfg, os.Stdout)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	db, err := store.Open(ctx, cfg.Database, nil, log)
	if err != nil {
		fmt.Fprintf(os.Stderr, "database: %v\n", err)
		return 1
	}
	defer db.Close()
	if applied, err := db.Migrate(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "migrations: %v\n", err)
		return 1
	} else if applied > 0 {
		fmt.Printf("applied %d migration(s)\n", applied)
	}

	neighborhoods := make([]store.NeighborhoodGeometry, 0, len(catalog.Neighborhoods))
	for _, n := range catalog.Neighborhoods {
		neighborhoods = append(neighborhoods, store.NeighborhoodGeometry{
			Neighborhood: store.Neighborhood{ID: n.ID, Name: n.Name, Population: n.Population},
			GeoJSON:      n.Geometry,
		})
	}
	assets := make([]store.Asset, 0, len(catalog.Assets))
	for _, a := range catalog.Assets {
		assets = append(assets, store.Asset{
			ID: a.ID, Name: a.Name, AssetType: a.AssetType, NeighborhoodID: a.NeighborhoodID,
			Location: domain.Point{Latitude: a.Latitude, Longitude: a.Longitude},
		})
	}
	n, a, err := db.ImportGeography(ctx, neighborhoods, assets)
	if err != nil {
		fmt.Fprintf(os.Stderr, "import: %v\n", err)
		return 1
	}
	fmt.Printf("imported neighborhoods=%d assets=%d\n", n, a)
	return 0
}
