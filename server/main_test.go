package main

import "testing"

func TestParseInboundJSON(t *testing.T) {
	got, err := parseInbound([]byte(`{"value":12.5,"status":"on"}`))
	if err != nil {
		t.Fatalf("parseInbound returned error: %v", err)
	}
	if got.Value != 12.5 || got.Status != "ON" {
		t.Fatalf("unexpected payload: %#v", got)
	}
}

func TestParseInboundCSV(t *testing.T) {
	got, err := parseInbound([]byte(`9.25,OFF`))
	if err != nil {
		t.Fatalf("parseInbound returned error: %v", err)
	}
	if got.Value != 9.25 || got.Status != "OFF" {
		t.Fatalf("unexpected payload: %#v", got)
	}
}

func TestParseInboundRejectsInvalidStatus(t *testing.T) {
	if _, err := parseInbound([]byte(`{"value":1,"status":"UNKNOWN"}`)); err == nil {
		t.Fatal("expected invalid status error")
	}
}
