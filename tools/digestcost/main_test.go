package main

import (
	"testing"
)

func TestAccountTraffic(t *testing.T) {
	tests := []struct {
		name, path, body, response string
		digest                     int64
		entries                    map[string]int64
	}{
		{"digest", "/state/v1/pull", `{"start_key":"","digest":{"a":{"deleted":false}}}`, `{}`, 23, nil},
		{"mixed push", "/state/v1/push", `{"entries":[{"key":"link-metrics/n1"},{"key":"node-lease/n2"},{"key":"election/term/n1"}]}`, `{}`, 0, map[string]int64{"link": 25, "lease": 23, "election": 26}},
		{"empty push", "/state/v1/push", `{"entries":[]}`, `{}`, 0, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := account(tt.path, []byte(tt.body), []byte(tt.response))
			if err != nil {
				t.Fatal(err)
			}
			if got.RequestBytes != int64(len(tt.body)) || got.ResponseBytes != int64(len(tt.response)) || got.DigestJSONBytes != tt.digest {
				t.Fatalf("wrong byte accounting: %+v", got)
			}
			sum := got.EnvelopeBytes + got.DigestExchangeBytes
			for k, v := range got.EntryBytes {
				sum += v
				if v != tt.entries[k] {
					t.Fatalf("%s=%d want %d", k, v, tt.entries[k])
				}
			}
			if sum != got.RequestBytes+got.ResponseBytes {
				t.Fatalf("bytes counted twice or lost: %d %+v", sum, got)
			}
		})
	}
}

func TestAccountRejectsUnmeasuredTraffic(t *testing.T) {
	for _, body := range []string{`{`, `{"entries":[{"key":"unknown"}]}`} {
		if _, err := account("/state/v1/push", []byte(body), []byte(`{}`)); err == nil {
			t.Fatalf("accepted unclassifiable body %s", body)
		}
	}
}

func TestAccountIntervalHashProbe(t *testing.T) {
	body := []byte(`{"start_key":"","range_hash":"abcd"}`)
	response := []byte(`{"range_equal":true,"entries":null}`)
	got, err := account("/state/v1/pull", body, response)
	if err != nil {
		t.Fatal(err)
	}
	if got.DigestHashJSONBytes != 6 || got.DigestJSONBytes != 0 || got.DigestExchangeBytes != int64(len(body)+len(response)) || got.DigestPages != 1 {
		t.Fatalf("incorrect hash accounting: %+v", got)
	}
}
