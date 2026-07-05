package main

import (
	"database/sql"
	"encoding/json"
	"testing"
)

func TestParseStatus(t *testing.T) {
	tests := []struct {
		name string
		raw  []byte
		want string
	}{
		{name: "on lowercase", raw: []byte("on"), want: "ON"},
		{name: "off with spaces", raw: []byte(" OFF\n"), want: "OFF"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseStatus(tt.raw)
			if err != nil {
				t.Fatalf("parseStatus returned error: %v", err)
			}
			if got != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestParseStatusRejectsInvalidStatus(t *testing.T) {
	if _, err := parseStatus([]byte("UNKNOWN")); err == nil {
		t.Fatal("expected invalid status error")
	}
}

func TestCurrentStatusDefaultsToOff(t *testing.T) {
	db := openTestDB(t)

	got, err := currentStatus(db)
	if err != nil {
		t.Fatalf("currentStatus returned error: %v", err)
	}
	if got != "OFF" {
		t.Fatalf("got %q, want OFF", got)
	}
}

func TestCurrentStatusReturnsLatest(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`INSERT INTO status_history (status, topic) VALUES ('OFF', 'server/status'), ('ON', 'server/status')`); err != nil {
		t.Fatalf("insert statuses: %v", err)
	}

	got, err := currentStatus(db)
	if err != nil {
		t.Fatalf("currentStatus returned error: %v", err)
	}
	if got != "ON" {
		t.Fatalf("got %q, want ON", got)
	}
}

func TestMakeTelemetryPayload(t *testing.T) {
	payload, err := makeTelemetryPayload("on")
	if err != nil {
		t.Fatalf("makeTelemetryPayload returned error: %v", err)
	}

	var msg telemetryMessage
	if err := json.Unmarshal(payload, &msg); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if msg.Status != "ON" {
		t.Fatalf("got status %q, want ON", msg.Status)
	}
	if msg.Value < 0 || msg.Value >= 100 {
		t.Fatalf("value out of range: %v", msg.Value)
	}
}

func openTestDB(t *testing.T) *sql.DB {
	t.Helper()

	db, err := openDB(":memory:")
	if err != nil {
		t.Fatalf("openDB: %v", err)
	}
	t.Cleanup(func() {
		db.Close()
	})
	return db
}
