package httpapi

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"unicode/utf8"
)

const (
	maxBodyBytes         = 1 << 20 // 1 MiB
	maxIdempotencyKeyLen = 255
	maxDescriptionLen    = 500
	maxMetadataKeys      = 50
	maxMetadataValueLen  = 4 << 10
	maxMetadataTotal     = 16 << 10
)

// canonicalJSONHash parses JSON with UseNumber, re-marshals it with sorted
// object keys and no insignificant whitespace, and returns SHA-256 hex.
func canonicalJSONHash(body []byte) (string, error) {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return "", fmt.Errorf("invalid JSON: %w", err)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return "", errors.New("unexpected trailing data after JSON body")
	}
	canonical, err := json.Marshal(v)
	if err != nil {
		return "", fmt.Errorf("canonicalize JSON: %w", err)
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), nil
}

func readLimitedBody(r *http.Request, limit int64) ([]byte, error) {
	if r.Body == nil {
		return nil, nil
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		return nil, fmt.Errorf("read request body: %w", err)
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("request body exceeds %d bytes", limit)
	}
	return data, nil
}

func decodeStrictJSON(body []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("unexpected trailing data after JSON body")
	}
	return nil
}

func validateDescription(desc string) error {
	if utf8.RuneCountInString(desc) > maxDescriptionLen {
		return fmt.Errorf("description exceeds %d characters", maxDescriptionLen)
	}
	return nil
}

// normalizeMetadata validates metadata limits and returns a compact JSON object.
func normalizeMetadata(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "{}", nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return "", errors.New("metadata must be a JSON object")
	}
	if len(obj) > maxMetadataKeys {
		return "", fmt.Errorf("metadata exceeds %d keys", maxMetadataKeys)
	}
	total := 0
	for k, v := range obj {
		if len(k) > 255 {
			return "", errors.New("metadata key exceeds 255 bytes")
		}
		norm, err := json.Marshal(json.RawMessage(v))
		if err != nil {
			return "", errors.New("metadata value is not valid JSON")
		}
		if len(norm) > maxMetadataValueLen {
			return "", fmt.Errorf("metadata value for %q exceeds %d bytes", k, maxMetadataValueLen)
		}
		total += len(k) + len(norm)
	}
	if total > maxMetadataTotal {
		return "", fmt.Errorf("metadata exceeds %d bytes in total", maxMetadataTotal)
	}
	compact, err := json.Marshal(obj)
	if err != nil {
		return "", err
	}
	return string(compact), nil
}
