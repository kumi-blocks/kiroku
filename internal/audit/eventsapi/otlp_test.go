package eventsapi

import (
	"testing"
	"time"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

const sampleExport = `{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"kura"}}]},
"scopeLogs":[{"scope":{"name":"kura"},"logRecords":[
{"timeUnixNano":"1764547200000000000","observedTimeUnixNano":"1764547200000000001","severityNumber":9,"body":{"stringValue":"access"},
 "traceId":"4BF92F3577B34DA6A3CE929D0E0E4736","spanId":"00f067aa0ba902b7",
 "attributes":[{"key":"kumi.audit","value":{"stringValue":"access"}},{"key":"http.status","value":{"intValue":"404"}},
 {"key":"kumi.access.sensitive","value":{"boolValue":true}},{"key":"ratio","value":{"doubleValue":0.5}},
 {"key":"tid","value":{"stringValue":"01990000-0000-7000-8000-00000000000a"}}]},
{"timeUnixNano":"0","observedTimeUnixNano":1764547201000000000,
 "attributes":[{"key":"kumi.audit","value":{"stringValue":"access"}},{"key":"http.status","value":{"intValue":200}}]},
{"timeUnixNano":"1764547200000000000","attributes":[{"key":"msg","value":{"stringValue":"request served"}}]}
]}]}]}`

func TestDecodeAccessRecords(t *testing.T) {
	records, err := DecodeAccessRecords([]byte(sampleExport))
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 2 {
		t.Fatalf("records = %d, want only the two marked kumi.audit=access", len(records))
	}
	first := records[0]
	if first.Attributes[domain.AttrStatus] != int64(404) || first.Attributes[domain.AttrSensitive] != true || first.Attributes["ratio"] != 0.5 {
		t.Fatalf("attributes = %v", first.Attributes)
	}
	if first.TraceID != "4bf92f3577b34da6a3ce929d0e0e4736" || !first.Time.Equal(time.Unix(1764547200, 0)) {
		t.Fatalf("trace %s time %v", first.TraceID, first.Time)
	}
	second := records[1]
	if second.Attributes[domain.AttrStatus] != int64(200) || !second.Time.Equal(time.Unix(1764547201, 0)) {
		t.Fatalf("second = %+v", second)
	}
}

func TestDecodeRefusesInvalidJSON(t *testing.T) {
	if _, err := DecodeAccessRecords([]byte(`{"resourceLogs":`)); err == nil {
		t.Fatal("no error")
	}
	if _, err := DecodeAccessRecords([]byte(`{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"attributes":[{"key":"n","value":{"intValue":"x"}}]}]}]}]}`)); err == nil {
		t.Fatal("no error for a bad intValue")
	}
}
