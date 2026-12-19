package config

// Validate already checks that ports are in range and that required strings are
// non-empty, but it does not parse addresses. A typo in a node URL therefore
// survives startup and only shows up as a node that never becomes healthy,
// which on a household LAN is indistinguishable from the box being asleep. That
// ambiguity is the expensive one: the operator goes and checks the hardware.
//
// The operator is assumed to be technically competent, so this is not
// hand-holding. It refuses to start on input that cannot possibly work and
// warns loudly on input that works but exposes the proxy more widely than
// intended. A config that is merely unwise still starts.

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
)

// ValidateAddresses parses every address the config contains and returns the
// first thing that cannot work. Called from Config.Validate.
func (c *Config) ValidateAddresses() error {
	if err := validateBindHost(c.Server.Host); err != nil {
		return err
	}

	seen := make(map[string]string, len(c.Discovery.Static.Endpoints))
	for i := range c.Discovery.Static.Endpoints {
		ep := &c.Discovery.Static.Endpoints[i]
		label := ep.Name
		if label == "" {
			label = fmt.Sprintf("discovery.static.endpoints[%d]", i)
		}

		if err := validateEndpointURL(label, "url", ep.URL); err != nil {
			return err
		}
		// health_check_url and model_url are paths relative to url, though an
		// absolute address is also accepted for a node that serves its probe
		// somewhere else entirely.
		if err := validateEndpointPath(label, "health_check_url", ep.HealthCheckURL); err != nil {
			return err
		}
		if err := validateEndpointPath(label, "model_url", ep.ModelURL); err != nil {
			return err
		}

		// Two endpoints on one address is always a mistake: the balancer will
		// treat one box as two and halve its apparent load.
		normalised := strings.TrimRight(ep.URL, "/")
		if prev, clash := seen[normalised]; clash {
			return fmt.Errorf("endpoint %q has the same url as %q (%s); each node needs its own address",
				label, prev, normalised)
		}
		seen[normalised] = label
	}

	return nil
}

// validateBindHost rejects a server.host that is not an address at all. An
// empty host means "all interfaces" to net/http and is handled as a warning by
// BindWarnings, not an error.
func validateBindHost(host string) error {
	if host == "" {
		return nil
	}
	if net.ParseIP(host) != nil {
		return nil
	}
	// A hostname is allowed; it is resolved at listen time and the operator may
	// legitimately be relying on /etc/hosts. Only reject strings that could
	// never resolve, such as one that still has a port or scheme attached.
	if strings.ContainsAny(host, ":/ ") {
		return fmt.Errorf("server.host must be a bare IP or hostname, got %q; set server.port separately", host)
	}
	if !isPlausibleHostname(host) {
		return fmt.Errorf("server.host %q is not a valid IP address or hostname", host)
	}
	return nil
}

func isPlausibleHostname(host string) bool {
	if len(host) > 253 {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if label == "" || len(label) > 63 {
			return false
		}
		for i := range len(label) {
			ch := label[i]
			isAlnum := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9')
			if !isAlnum && ch != '-' {
				return false
			}
		}
		if label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
	}
	return true
}

// validateEndpointPath checks a probe location, which is normally a path
// relative to the endpoint's url but may be an absolute address.
func validateEndpointPath(endpoint, field, raw string) error {
	if raw == "" {
		return nil
	}
	if strings.HasPrefix(raw, "/") {
		if strings.ContainsAny(raw, " \t") {
			return fmt.Errorf("endpoint %q: %s %q contains whitespace", endpoint, field, raw)
		}
		return nil
	}
	if strings.Contains(raw, "://") {
		return validateEndpointURL(endpoint, field, raw)
	}
	return fmt.Errorf("endpoint %q: %s %q must start with / or be an absolute http(s) URL", endpoint, field, raw)
}

// validateEndpointURL checks one configured node address.
func validateEndpointURL(endpoint, field, raw string) error {
	if raw == "" {
		return fmt.Errorf("endpoint %q: %s must not be empty", endpoint, field)
	}

	parsed, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("endpoint %q: %s %q is not a valid URL: %w", endpoint, field, raw, err)
	}

	switch parsed.Scheme {
	case "http", "https":
	case "":
		// The overwhelmingly common typo is omitting the scheme, which makes
		// url.Parse succeed with the whole thing in Path. Name the fix.
		return fmt.Errorf("endpoint %q: %s %q has no scheme; write it as http://%s", endpoint, field, raw, raw)
	default:
		return fmt.Errorf("endpoint %q: %s %q has unsupported scheme %q, want http or https", endpoint, field, raw, parsed.Scheme)
	}

	if parsed.Hostname() == "" {
		return fmt.Errorf("endpoint %q: %s %q has no host", endpoint, field, raw)
	}

	if port := parsed.Port(); port != "" {
		n, convErr := strconv.Atoi(port)
		if convErr != nil || n < 1 || n > 65535 {
			return fmt.Errorf("endpoint %q: %s %q has invalid port %q, want 1-65535", endpoint, field, raw, port)
		}
	}

	return nil
}

// BindWarnings reports configurations that will start and work but that widen
// the trust boundary.
//
// These are warnings, not errors. Binding wide is a legitimate choice on a
// network the operator controls, and refusing to start would be the router
// second-guessing a decision that is not its to make. Being silent about it
// would be worse, because the whole exposure is invisible from inside the box.
func (c *Config) BindWarnings() []string {
	var out []string

	host := c.Server.Host
	switch {
	case host == "":
		out = append(out, "server.host is unset, so the proxy binds every interface. "+
			"Set it to the LAN address you intend to serve on, or accept that anything "+
			"routable to this box can reach the models.")
	case host == "0.0.0.0" || host == "::" || host == "[::]":
		out = append(out, fmt.Sprintf("server.host is %q, so the proxy binds every interface "+
			"including any WAN-facing one. There is no client authentication in this build, "+
			"so anything that can route to this box can use the models.", host))
	}

	if ip := net.ParseIP(host); ip != nil && !ip.IsLoopback() && !ip.IsPrivate() && !ip.IsUnspecified() {
		out = append(out, fmt.Sprintf("server.host %q is a public address. "+
			"This build has no client authentication; do not expose it to the internet.", host))
	}

	return out
}
