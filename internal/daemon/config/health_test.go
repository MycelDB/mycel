package config

import "testing"

func TestHealthAddressMustBeNumericLoopback(t *testing.T) {
	for _, addr := range []string{"", "127.0.0.1:9092", "[::1]:9092", "127.0.0.1:0"} {
		if err := ValidateHealthAddr(addr); err != nil {
			t.Errorf("unexpected error for %q: %v", addr, err)
		}
	}
	for _, addr := range []string{":9092", "localhost:9092", "0.0.0.0:9092", "[::]:9092", "192.0.2.1:9092", "127.0.0.1", "127.0.0.1:65536", "127.0.0.1:-1"} {
		if err := ValidateHealthAddr(addr); err == nil {
			t.Errorf("accepted non-loopback or invalid listener %q", addr)
		}
	}
}
