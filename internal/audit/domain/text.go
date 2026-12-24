package domain

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"
)

// The limits, in bytes, of the text of an entry: the CHECKs of the table, and what fits together in an index row.
const (
	maxSourceBytes   = 64
	maxNameBytes     = 255
	maxTargetIDBytes = 1024
	maxIDBytes       = 255
	maxShortBytes    = 64
	maxLabelBytes    = 1280

	cutHashChars = 16
)

var escapedNUL = []byte(`\u0000`)

// CleanTargetID is the target id as an entry keeps it.
func CleanTargetID(id string) string {
	return cleanText(id, maxTargetIDBytes)
}

// CleanActorID is the actor id as an entry keeps it, so the name of the directory joins the entries.
func CleanActorID(id string) string {
	return cleanText(id, maxIDBytes)
}

func cleanLabel(label string) string {
	return cleanText(label, maxLabelBytes)
}

// cleanText makes text something Postgres stores: a NUL and an invalid UTF-8 sequence become U+FFFD, and a text over
// limit bytes ends with the start of the hash of the whole one, so two long texts never become the same.
func cleanText(text string, limit int) string {
	cleaned := replaceUnstorable(text)
	if len(cleaned) <= limit {
		return cleaned
	}
	mark := "~" + ComputeDataHash([]byte(text))[:cutHashChars]
	cut := limit - len(mark)
	for cut > 0 && !utf8.RuneStart(cleaned[cut]) {
		cut--
	}
	return cleaned[:cut] + mark
}

func replaceUnstorable(text string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(text, "\uFFFD"), "\x00", "\uFFFD")
}

// cleanJSON replaces the NUL characters inside the strings and the keys of a document, which jsonb refuses.
func cleanJSON(raw []byte) ([]byte, error) {
	if !bytes.Contains(raw, escapedNUL) {
		return raw, nil
	}
	value, err := decodeJSON(raw)
	if err != nil {
		return nil, err
	}
	return json.Marshal(cleanValue(value))
}

func decodeJSON(raw []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var value any
	if err := dec.Decode(&value); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrNotCanonical, err)
	}
	if dec.More() {
		return nil, fmt.Errorf("%w: trailing data", ErrNotCanonical)
	}
	return value, nil
}

func cleanValue(value any) any {
	switch v := value.(type) {
	case string:
		return replaceUnstorable(v)
	case []any:
		for i := range v {
			v[i] = cleanValue(v[i])
		}
		return v
	case map[string]any:
		cleaned := make(map[string]any, len(v))
		for key, item := range v {
			cleaned[replaceUnstorable(key)] = cleanValue(item)
		}
		return cleaned
	default:
		return value
	}
}

func cleanDetails(details map[string]any) (map[string]any, error) {
	if details == nil {
		return map[string]any{}, nil
	}
	raw, err := json.Marshal(details)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrNotCanonical, err)
	}
	if !bytes.Contains(raw, escapedNUL) {
		return details, nil
	}
	value, err := decodeJSON(raw)
	if err != nil {
		return nil, err
	}
	cleaned, _ := cleanValue(value).(map[string]any)
	return cleaned, nil
}

// cleanDraft bounds and cleans what came from a producer before it is hashed, so the entry the hash covers is the one
// the table stores. DataHash stays the hash of the payload as it arrived.
func cleanDraft(d Draft) (Draft, error) {
	details, err := cleanDetails(d.Details)
	if err != nil {
		return Draft{}, err
	}
	d.Details = details
	d.Source = cleanText(d.Source, maxSourceBytes)
	d.Action = cleanText(d.Action, maxNameBytes)
	d.TargetType = cleanText(d.TargetType, maxNameBytes)
	d.TargetID = CleanTargetID(d.TargetID)
	d.Actor = Actor{
		ID: CleanActorID(d.Actor.ID), Type: cleanText(d.Actor.Type, maxShortBytes), Label: cleanLabel(d.Actor.Label),
	}
	d.ErrorCode = cleanText(d.ErrorCode, maxShortBytes)
	d.ClientIP = cleanText(d.ClientIP, maxShortBytes)
	d.TraceID = cleanText(d.TraceID, maxShortBytes)
	return d, nil
}
