package config

import "testing"

func TestListenAddrDefault(t *testing.T) {
	t.Setenv("FLOWCORE_LISTEN_ADDR", "")
	got, err := ListenAddr()
	if err != nil || got != "127.0.0.1:8080" {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestListenAddrValidation(t *testing.T) {
	for _, tc := range []struct {
		addr  string
		valid bool
	}{
		{"127.0.0.1:8080", true}, {"[::1]:8080", true},
		{"0.0.0.0:8080", false}, {"[::]:8080", false}, {":8080", false},
		{"localhost:8080", false}, {"192.168.1.5:8080", false},
		{"127.0.0.1:0", false}, {"127.0.0.1:65536", false}, {"bad", false},
	} {
		t.Run(tc.addr, func(t *testing.T) {
			_, err := validateListenAddr(tc.addr)
			if (err == nil) != tc.valid {
				t.Fatalf("unexpected validation: %v", err)
			}
		})
	}
}
