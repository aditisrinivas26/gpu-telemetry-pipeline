package store

import (
	"testing"

	"gputelemetry/internal/telemetry"
)

func validRow() telemetry.Row {
	return telemetry.Row{
		Timestamp:  "2026-12-16T20:42:34Z",
		MetricName: "DCGM_FI_DEV_GPU_UTIL",
		GPUID:      "0",
		Device:     "nvidia0",
		UUID:       "GPU-aaa",
		ModelName:  "NVIDIA H100 80GB HBM3",
		Hostname:   "host-a",
		Value:      "42.5",
		LabelsRaw:  `k="v"`,
	}
}

func TestParseEntryValid(t *testing.T) {
	e, err := ParseEntry(validRow())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if e.Value != 42.5 || e.UUID != "GPU-aaa" || e.MetricName != "DCGM_FI_DEV_GPU_UTIL" {
		t.Fatalf("unexpected entry: %+v", e)
	}
}

func TestParseEntryMalformed(t *testing.T) {
	cases := []struct {
		name string
		mod  func(r telemetry.Row) telemetry.Row
	}{
		{"missing uuid", func(r telemetry.Row) telemetry.Row { r.UUID = ""; return r }},
		{"missing metric name", func(r telemetry.Row) telemetry.Row { r.MetricName = "  "; return r }},
		{"bad timestamp", func(r telemetry.Row) telemetry.Row { r.Timestamp = "not-a-time"; return r }},
		{"bad value", func(r telemetry.Row) telemetry.Row { r.Value = "not-a-number"; return r }},
		{"NaN value", func(r telemetry.Row) telemetry.Row { r.Value = "NaN"; return r }},
		{"+Inf value", func(r telemetry.Row) telemetry.Row { r.Value = "+Inf"; return r }},
		{"-Inf value", func(r telemetry.Row) telemetry.Row { r.Value = "-Inf"; return r }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, err := ParseEntry(c.mod(validRow())); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

// TestParseEntryRejectsNaNInfSoJSONMarshalCannotFail is the regression test
// for the invariant the hardening pass added: encoding/json.Marshal errors
// on NaN/Inf float64 values, so every Entry that reaches the store (and
// therefore every JSON response/ingest body) must have already passed
// through ParseEntry's rejection of them.
func TestParseEntryRejectsNaNInfSoJSONMarshalCannotFail(t *testing.T) {
	for _, v := range []string{"NaN", "Inf", "-Inf", "+Inf", "inf"} {
		row := validRow()
		row.Value = v
		if _, err := ParseEntry(row); err == nil {
			t.Fatalf("value %q: want rejection, got none", v)
		}
	}
}
