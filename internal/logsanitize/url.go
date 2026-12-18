// Package logsanitize removes sensitive query values from diagnostic URLs.
package logsanitize

import "net/url"

// URL returns u with every value of the decoded, case-sensitive query key "secret" redacted. It works on a copy of the
// parsed URL and never parses a serialized URL again, so query data such as a "#" keeps its meaning. A query that
// does not parse is dropped completely.
func URL(u *url.URL) string {
	return redact(u).String()
}

// RequestURI returns the request target of u, redacted like URL.
func RequestURI(u *url.URL) string {
	return redact(u).RequestURI()
}

func redact(u *url.URL) *url.URL {
	if u == nil {
		return &url.URL{}
	}

	clean := *u
	if clean.RawQuery == "" {
		return &clean
	}

	query, err := url.ParseQuery(clean.RawQuery)
	if err != nil {
		clean.RawQuery = ""
		clean.ForceQuery = false
		return &clean
	}

	values, present := query["secret"]
	if !present {
		return &clean
	}

	for i := range values {
		values[i] = "[redacted]"
	}

	clean.RawQuery = query.Encode()
	return &clean
}
