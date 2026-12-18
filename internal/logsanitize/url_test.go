package logsanitize

import (
	"net/url"
	"testing"
)

func TestURL(t *testing.T) {
	// Inputs are parsed as a server parses a request target, so a "#" stays query data.
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{"no query", "/path", "/path"},
		{"unchanged ordering", "/path?z=two%20words&a=1", "/path?z=two%20words&a=1"},
		{"force query", "/path?", "/path?"},
		{"case sensitive", "/path?Secret=canary", "/path?Secret=canary"},
		{"single decode", "/path?%2573ecret=canary", "/path?%2573ecret=canary"},
		{"single", "/path?secret=canary", "/path?secret=%5Bredacted%5D"},
		{"duplicate", "/path?secret=first&secret=second", "/path?secret=%5Bredacted%5D&secret=%5Bredacted%5D"},
		{"empty value", "/path?secret=", "/path?secret=%5Bredacted%5D"},
		{"bare key", "/path?secret", "/path?secret=%5Bredacted%5D"},
		{"encoded key", "/path?%73ecret=canary", "/path?secret=%5Bredacted%5D"},
		{"encoded value", "/path?secret=%63anary%3B%26%00", "/path?secret=%5Bredacted%5D"},
		{"encoded duplicate keys", "/path?secret=first&%73ecret=second", "/path?secret=%5Bredacted%5D&secret=%5Bredacted%5D"},
		{"unrelated values", "/path?secret=canary&keep=a%20b&keep=c&Secret=visible", "/path?Secret=visible&keep=a+b&keep=c&secret=%5Bredacted%5D"},
		{"absolute", "https://example.test/a%2Fb?secret=canary&keep=1", "https://example.test/a%2Fb?keep=1&secret=%5Bredacted%5D"},
		{"hash before the secret", "/path?keep=#&secret=canary", "/path?keep=%23&secret=%5Bredacted%5D"},
		{"hash in the secret", "/path?secret=canary#section", "/path?secret=%5Bredacted%5D"},
		{"malformed value", "/path?secret=%zz&keep=1", "/path"},
		{"malformed key", "/path?%zz=canary&keep=1", "/path"},
		{"malformed unrelated", "/path?secret=canary&ignored=%zz&keep=1", "/path"},
		{"semicolon", "/path?secret=canary;extra=value&keep=1", "/path"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			u, err := url.ParseRequestURI(tc.raw)
			if err != nil {
				t.Fatalf("ParseRequestURI(%q): %v", tc.raw, err)
			}

			before := *u
			got := URL(u)
			if got != tc.want {
				t.Errorf("URL(%q) = %q, want %q", tc.raw, got, tc.want)
			}

			if *u != before {
				t.Errorf("URL(%q) changed its input", tc.raw)
			}
		})
	}
}

func TestRequestURI(t *testing.T) {
	u, err := url.Parse("https://example.test/a%2Fb?keep=#&secret=canary")
	if err != nil {
		t.Fatal(err)
	}

	// url.Parse splits a fragment; the request target never holds it.
	u.RawQuery = "keep=#&secret=canary"
	u.Fragment = ""
	got := RequestURI(u)
	if got != "/a%2Fb?keep=%23&secret=%5Bredacted%5D" {
		t.Errorf("RequestURI = %q", got)
	}

	if URL(nil) != "" || RequestURI(nil) != "/" {
		t.Errorf("nil URL: %q %q", URL(nil), RequestURI(nil))
	}
}
