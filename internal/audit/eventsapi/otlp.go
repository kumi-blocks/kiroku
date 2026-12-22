package eventsapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

// otlpExport is the part of an OTLP/JSON ExportLogsServiceRequest Kiroku reads: what the Collector's kafka exporter
// writes with encoding otlp_json (ADR 23 section 4).
type otlpExport struct {
	ResourceLogs []struct {
		ScopeLogs []struct {
			LogRecords []json.RawMessage `json:"logRecords"`
		} `json:"scopeLogs"`
	} `json:"resourceLogs"`
}

type otlpLogRecord struct {
	TimeUnixNano         json.RawMessage `json:"timeUnixNano"`
	ObservedTimeUnixNano json.RawMessage `json:"observedTimeUnixNano"`
	TraceID              string          `json:"traceId"`
	Attributes           []otlpKeyValue  `json:"attributes"`
}

type otlpKeyValue struct {
	Key   string       `json:"key"`
	Value otlpAnyValue `json:"value"`
}

type otlpAnyValue struct {
	StringValue *string         `json:"stringValue"`
	BoolValue   *bool           `json:"boolValue"`
	IntValue    json.RawMessage `json:"intValue"`
	DoubleValue *float64        `json:"doubleValue"`
}

// AccessItem is one log record of a message. With Err the record could not be read, and Record has what could.
type AccessItem struct {
	Raw    json.RawMessage
	Record domain.AccessRecord
	Err    error
}

// DecodeAccessRecords reads the log records of one OTLP/JSON message and keeps the ones marked kumi.audit=access and the
// ones it cannot read, each on its own: a bad record does not take the others of its batch with it.
func DecodeAccessRecords(data []byte) ([]AccessItem, error) {
	var export otlpExport
	if err := json.Unmarshal(data, &export); err != nil {
		return nil, fmt.Errorf("otlp: decode logs: %w", err)
	}
	var out []AccessItem
	for _, resource := range export.ResourceLogs {
		for _, scope := range resource.ScopeLogs {
			for _, raw := range scope.LogRecords {
				record, err := decodeRecord(raw)
				if err != nil || record.IsAccess() {
					out = append(out, AccessItem{Raw: raw, Record: record, Err: err})
				}
			}
		}
	}
	return out, nil
}

// EncodeAccessRecord is a message with that one log record.
func EncodeAccessRecord(raw json.RawMessage) []byte {
	return slices.Concat([]byte(`{"resourceLogs":[{"scopeLogs":[{"logRecords":[`), raw, []byte(`]}]}]}`))
}

func decodeRecord(raw json.RawMessage) (domain.AccessRecord, error) {
	var lr otlpLogRecord
	if err := json.Unmarshal(raw, &lr); err != nil {
		return domain.AccessRecord{}, fmt.Errorf("otlp: decode log record: %w", err)
	}
	r := domain.AccessRecord{Attributes: make(map[string]any, len(lr.Attributes)), TraceID: strings.ToLower(lr.TraceID)}
	var problems []error
	for _, kv := range lr.Attributes {
		value, ok, err := decodeValue(kv.Value)
		if err != nil {
			problems = append(problems, fmt.Errorf("otlp: attribute %s: %w", kv.Key, err))
		}
		if ok {
			r.Attributes[kv.Key] = value
		}
	}
	at, err := decodeUnixNano(lr.TimeUnixNano)
	if err == nil && at.IsZero() {
		at, err = decodeUnixNano(lr.ObservedTimeUnixNano)
	}
	r.Time = at
	return r, errors.Join(append(problems, err)...)
}

func decodeValue(v otlpAnyValue) (any, bool, error) {
	switch {
	case v.StringValue != nil:
		return *v.StringValue, true, nil
	case v.BoolValue != nil:
		return *v.BoolValue, true, nil
	case len(v.IntValue) > 0:
		n, err := strconv.ParseInt(string(bytes.Trim(v.IntValue, `"`)), 10, 64)
		return n, err == nil, err
	case v.DoubleValue != nil:
		return *v.DoubleValue, true, nil
	}
	return nil, false, nil
}

// decodeUnixNano reads a fixed64 that OTLP/JSON writes as a decimal string, or as a number by some encoders.
func decodeUnixNano(raw json.RawMessage) (time.Time, error) {
	text := string(bytes.Trim(raw, `"`))
	if text == "" || text == "0" || text == "null" {
		return time.Time{}, nil
	}
	n, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return time.Time{}, fmt.Errorf("otlp: time %q: %w", text, err)
	}
	return time.Unix(0, n).UTC(), nil
}
