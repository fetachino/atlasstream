package domain

import "errors"

// Shared repository errors. They are declared here so the API and processing
// engine can branch on them without importing the storage package.
var (
	// ErrNotFound is returned when an event or reference row does not exist.
	ErrNotFound = errors.New("not found")
	// ErrAlreadyProcessed is returned when a delivery refers to a terminal event.
	ErrAlreadyProcessed = errors.New("event already processed")
	// ErrIDConflict is returned when a client reuses an event ID with different content.
	ErrIDConflict = errors.New("event id already exists with different content")
)
