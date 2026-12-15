package backend

import "testing"

func TestPeerDialTarget(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		addr string
		want string
	}{
		{name: "kubernetes hostname", addr: "myceld-0.myceld.namespace.svc.cluster.local:9091", want: "dns:///myceld-0.myceld.namespace.svc.cluster.local:9091"},
		{name: "trimmed hostname", addr: "  peer.internal:7000  ", want: "dns:///peer.internal:7000"},
		{name: "ipv4 literal", addr: "10.42.0.12:9091", want: "10.42.0.12:9091"},
		{name: "ipv6 literal", addr: "[2001:db8::12]:9091", want: "[2001:db8::12]:9091"},
		{name: "explicit dns resolver", addr: "dns:///peer.internal:9091", want: "dns:///peer.internal:9091"},
		{name: "explicit passthrough resolver", addr: "passthrough:///peer.internal:9091", want: "passthrough:///peer.internal:9091"},
		{name: "missing port", addr: "peer.internal", want: "peer.internal"},
		{name: "empty", addr: "", want: ""},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if got := peerDialTarget(test.addr); got != test.want {
				t.Fatalf("peerDialTarget(%q) = %q, want %q", test.addr, got, test.want)
			}
		})
	}
}
