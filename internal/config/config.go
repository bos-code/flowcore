package config

import (
	"fmt"
	"net"
	"os"
	"strconv"
)

// ListenAddr restricts the unauthenticated prototype to explicit loopback IPs.
func ListenAddr() (string, error) {
	addr := os.Getenv("FLOWCORE_LISTEN_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8080"
	}
	return validateListenAddr(addr)
}

func validateListenAddr(addr string) (string, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "", fmt.Errorf("invalid listen address")
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return "", fmt.Errorf("unauthenticated prototype requires a loopback IP")
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return "", fmt.Errorf("invalid listen port")
	}
	return net.JoinHostPort(host, strconv.Itoa(n)), nil
}
