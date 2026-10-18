package push

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

type (
	// Resolver looks up a push host before the connection is opened.
	Resolver interface {
		LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error)
	}
)

// ValidateEndpoint checks a client-supplied push URL before it is stored.
func ValidateEndpoint(raw string, allowInsecure bool) error {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" {
		return fmt.Errorf("push endpoint is not a URL")
	}
	if parsed.User != nil {
		return fmt.Errorf("push endpoint contains credentials")
	}
	if parsed.Scheme != "https" && (!allowInsecure || parsed.Scheme != "http") {
		return fmt.Errorf("push endpoint scheme")
	}
	host := parsed.Hostname()
	if host == "" {
		return fmt.Errorf("push endpoint host")
	}
	// An IP literal is rejected in production, including a public address.
	if net.ParseIP(host) != nil && !allowInsecure {
		return fmt.Errorf("push endpoint address is not allowed")
	}
	if port := parsed.Port(); port != "" && port != "443" && (!allowInsecure || port != "80") {
		return fmt.Errorf("push endpoint port")
	}
	if allowInsecure {
		return nil
	}
	if !allowedHost(host) {
		return fmt.Errorf("push endpoint host is not a known push service")
	}
	return nil
}

// CheckResolved rejects a host that resolves to a private or reserved address.
func CheckResolved(ips []net.IP) error {
	if len(ips) == 0 {
		return fmt.Errorf("push endpoint has no address")
	}
	if slices.ContainsFunc(ips, isBlocked) {
		return fmt.Errorf("push endpoint resolves to a reserved address")
	}
	return nil
}

// RemainingTTL is the push service TTL in seconds. Zero means do not send.
func RemainingTTL(now, notAfter time.Time) int {
	if !now.Before(notAfter) {
		return 0
	}
	seconds := int(notAfter.Sub(now).Seconds())
	if seconds < 1 {
		return 1
	}
	return seconds
}

// NewHTTPClient disables redirects and checks the resolved address at dial time.
func NewHTTPClient(allowInsecure bool) *http.Client {
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	transport := &http.Transport{
		Proxy: nil,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			if !allowInsecure {
				ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
				if err != nil {
					return nil, err
				}
				raw := make([]net.IP, 0, len(ips))
				for _, ip := range ips {
					raw = append(raw, ip.IP)
				}
				if err := CheckResolved(raw); err != nil {
					return nil, err
				}
				return dialer.DialContext(ctx, network, net.JoinHostPort(ips[0].IP.String(), port))
			}
			return dialer.DialContext(ctx, network, addr)
		},
		ForceAttemptHTTP2:   true,
		MaxIdleConns:        32,
		IdleConnTimeout:     30 * time.Second,
		TLSHandshakeTimeout: 5 * time.Second,
	}
	return &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return fmt.Errorf("push redirect blocked")
		},
		Timeout: 15 * time.Second,
	}
}

func allowedHost(host string) bool {
	host = strings.ToLower(host)
	switch host {
	case "fcm.googleapis.com", "android.googleapis.com", "updates.push.services.mozilla.com", "web.push.apple.com":
		return true
	}
	return strings.HasSuffix(host, ".notify.windows.com")
}

func isBlocked(ip net.IP) bool {
	return !publicIP(ip)
}

func publicIP(ip net.IP) bool {
	if ip == nil {
		return false
	}
	if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() ||
		ip.IsMulticast() || ip.IsUnspecified() || ip.IsInterfaceLocalMulticast() {
		return false
	}
	if ip4 := ip.To4(); ip4 != nil {
		// Carrier-grade NAT and benchmarking ranges are not push destinations.
		if ip4[0] == 100 && ip4[1] >= 64 && ip4[1] <= 127 {
			return false
		}
		if ip4[0] == 198 && (ip4[1] == 18 || ip4[1] == 19) {
			return false
		}
	}
	return true
}
