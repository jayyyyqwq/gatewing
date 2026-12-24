package config

import "testing"

func FuzzConfigRoundTrip(f *testing.F) {
	f.Add([]byte("{\"backends\":[\"http://127.0.0.1:8081\"]}"))
	f.Add([]byte("{\"backends\":[\"https://a:8081\"],\"retry\":{\"hedge_after\":\"30ms\"}}"))
	f.Add([]byte("{\"backends\":[],\"retry\":{\"max_attempts\":99}}"))
	f.Fuzz(func(t *testing.T, data []byte) {
		cfg, err := Parse(data)
		if err != nil {
			return
		}
		out, err := cfg.JSON()
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := Parse(out)
		if err != nil {
			t.Fatalf("valid configuration did not round-trip: %v", err)
		}
		roundTrip, err := decoded.JSON()
		if err != nil {
			t.Fatal(err)
		}
		if string(roundTrip) != string(out) {
			t.Fatalf("configuration changed across a JSON round trip")
		}
	})
}
