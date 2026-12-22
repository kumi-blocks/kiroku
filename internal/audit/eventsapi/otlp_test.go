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
	items, err := DecodeAccessRecords([]byte(sampleExport))
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 2 || items[0].Err != nil || items[1].Err != nil {
		t.Fatalf("items = %+v, want only the two marked kumi.audit=access", items)
	}
	first := items[0].Record
	if first.Attributes[domain.AttrStatus] != int64(404) || first.Attributes[domain.AttrSensitive] != true || first.Attributes["ratio"] != 0.5 {
		t.Fatalf("attributes = %v", first.Attributes)
	}
	if first.TraceID != "4bf92f3577b34da6a3ce929d0e0e4736" || !first.Time.Equal(time.Unix(1764547200, 0)) {
		t.Fatalf("trace %s time %v", first.TraceID, first.Time)
	}
	second := items[1].Record
	if second.Attributes[domain.AttrStatus] != int64(200) || !second.Time.Equal(time.Unix(1764547201, 0)) {
		t.Fatalf("second = %+v", second)
	}
}

func TestDecodeRefusesInvalidJSON(t *testing.T) {
	if _, err := DecodeAccessRecords([]byte(`{"resourceLogs":`)); err == nil {
		t.Fatal("no error")
	}
}

func TestDecodeKeepsTheGoodRecordsOfABatch(t *testing.T) {
	const good = `{"attributes":[{"key":"kumi.audit","value":{"stringValue":"access"}}]}`
	for name, bad := range map[string]string{
		"attribute": `{"attributes":[{"key":"n","value":{"intValue":"x"}},{"key":"kumi.audit","value":{"stringValue":"access"}}]}`,
		"time":      `{"timeUnixNano":"yesterday","attributes":[]}`,
		"shape":     `{"attributes":"none"}`,
	} {
		t.Run(name, func(t *testing.T) {
			batch := `{"resourceLogs":[{"scopeLogs":[{"logRecords":[` + good + `,` + bad + `,` + good + `]}]}]}`
			items, err := DecodeAccessRecords([]byte(batch))
			if err != nil || len(items) != 3 || items[0].Err != nil || items[1].Err == nil || items[2].Err != nil {
				t.Fatalf("items = %+v, err = %v", items, err)
			}
			again, err := DecodeAccessRecords(EncodeAccessRecord(items[1].Raw))
			if err != nil || len(again) != 1 || string(again[0].Raw) != bad {
				t.Fatalf("encoded alone: %+v, %v", again, err)
			}
		})
	}
}
