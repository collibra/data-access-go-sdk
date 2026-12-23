package sdk

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
)

type NewClientTestSuite struct {
	suite.Suite
}

func TestNewClientTestSuite(t *testing.T) {
	suite.Run(t, new(NewClientTestSuite))
}

func (s *NewClientTestSuite) TestRequestTimeoutDefaultsTo60s() {
	s.Equal(60*time.Second, defaultClientOptions().RequestTimeout)
}

func (s *NewClientTestSuite) TestWithRequestTimeoutOverridesDefault() {
	for _, d := range []time.Duration{0, 5 * time.Second} {
		ops := defaultClientOptions()
		WithRequestTimeout(d)(&ops)
		s.Equal(d, ops.RequestTimeout)
	}
}

func (s *NewClientTestSuite) TestEmptyURL() {
	_, err := NewClient("")
	s.Require().Error(err)
	s.Contains(err.Error(), "url must not be empty")
}

func (s *NewClientTestSuite) TestRelativeURL() {
	_, err := NewClient("/dataAccess/query")
	s.Require().Error(err)
}

func (s *NewClientTestSuite) TestMissingHost() {
	_, err := NewClient("http://")
	s.Require().Error(err)
}

func (s *NewClientTestSuite) TestQueryOrFragment() {
	for _, u := range []string{"http://host?x=1", "http://host/?", "http://host#f", "/prefix?x=1", "/#f"} {
		_, err := NewClient(u)
		s.Require().Error(err, u)

		_, err = NewClient(u, WithHTTPClient(&http.Client{}), WithRelativeURL())
		s.Require().Error(err, u)
		s.Contains(err.Error(), "query or fragment", u)
	}
}

// TestRelativeURLNeedsOptIn checks that WithHTTPClient alone keeps requiring an
// absolute URL, and that WithRelativeURL alone is an error.
func (s *NewClientTestSuite) TestRelativeURLNeedsOptIn() {
	_, err := NewClient("", WithHTTPClient(&http.Client{}))
	s.Require().ErrorContains(err, "url must not be empty")

	_, err = NewClient("/", WithHTTPClient(&http.Client{}))
	s.Require().ErrorContains(err, "absolute HTTP(S) URL")

	_, err = NewClient("/", WithRelativeURL())
	s.Require().ErrorContains(err, "requires WithHTTPClient")
}

func (s *NewClientTestSuite) TestInvalidRelativeURL() {
	for _, u := range []string{"http://", "//", "///path", "//collibra/dataAccess", "collibra", "*", "./x", "http:/path"} {
		_, err := NewClient(u, WithHTTPClient(&http.Client{}), WithRelativeURL())
		s.Require().Error(err, u)
	}

	for _, u := range []string{"//", "/%zz"} {
		_, err := NewClient(u, WithHTTPClient(&http.Client{}), WithRelativeURL())
		s.Require().ErrorContains(err, "or a path starting with a single /", u)
	}
}

// TestRelativeURLWithOptIn checks that a path-only URL works with a custom client and
// that its transport gets a request with no host.
func (s *NewClientTestSuite) TestRelativeURLWithOptIn() {
	tests := []struct {
		name, baseURL, expectedPath string
	}{
		{"empty", "", "/dataAccess/query"},
		{"root", "/", "/dataAccess/query"},
		{"data_access", "/dataAccess", "/dataAccess/query"},
		{"data_access_slash", "/dataAccess/", "/dataAccess/query"},
		{"prefix", "/prefix", "/prefix/dataAccess/query"},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			var capturedPath, capturedHost, transportHost string

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				capturedPath = r.URL.Path
				capturedHost = r.Host

				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"errors":[{"message":"test server"}]}`))
			}))
			defer server.Close()

			target, err := url.Parse(server.URL)
			s.Require().NoError(err)

			httpClient := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				transportHost = r.Host
				r = r.Clone(r.Context())
				r.URL.Scheme = target.Scheme
				r.URL.Host = target.Host

				return http.DefaultTransport.RoundTrip(r)
			})}

			client, err := NewClient(tt.baseURL, WithHTTPClient(httpClient), WithRelativeURL())
			s.Require().NoError(err)

			_, err = client.User().GetCurrentUser(context.Background())
			s.Require().Error(err)
			s.Contains(err.Error(), "test server")

			s.Empty(transportHost)
			s.Equal(target.Host, capturedHost)
			s.Equal(tt.expectedPath, capturedPath)
		})
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

// TestDataAccessPathAppended verifies that the /dataAccess/ segment is appended
// when the provided URL does not already include it.
func (s *NewClientTestSuite) TestDataAccessPathAppended() {
	capturedPath := s.captureRequestPath(func(serverURL string) {
		client, err := NewClient(serverURL, WithRetryMax(0))
		s.Require().NoError(err)

		_, _ = client.User().GetCurrentUser(context.Background())
	})
	s.Equal("/dataAccess/query", capturedPath)
}

// TestAbsoluteURLWithRelativeURLOption checks that WithRelativeURL still accepts an absolute URL.
func (s *NewClientTestSuite) TestAbsoluteURLWithRelativeURLOption() {
	capturedPath := s.captureRequestPath(func(serverURL string) {
		client, err := NewClient(serverURL, WithHTTPClient(&http.Client{}), WithRelativeURL())
		s.Require().NoError(err)

		_, _ = client.User().GetCurrentUser(context.Background())
	})
	s.Equal("/dataAccess/query", capturedPath)
}

// TestDataAccessPathNotDoubledWithTrailingSlash verifies that providing a URL
// that already ends with /dataAccess/ does not result in the path being appended again.
func (s *NewClientTestSuite) TestDataAccessPathNotDoubledWithTrailingSlash() {
	capturedPath := s.captureRequestPath(func(serverURL string) {
		client, err := NewClient(serverURL+"/dataAccess/", WithRetryMax(0))
		s.Require().NoError(err)

		_, _ = client.User().GetCurrentUser(context.Background())
	})
	s.Equal("/dataAccess/query", capturedPath)
}

// TestDataAccessPathNotDoubledWithoutTrailingSlash verifies that providing a URL
// that already ends with /dataAccess (no trailing slash) does not result in doubling.
func (s *NewClientTestSuite) TestDataAccessPathNotDoubledWithoutTrailingSlash() {
	capturedPath := s.captureRequestPath(func(serverURL string) {
		client, err := NewClient(serverURL+"/dataAccess", WithRetryMax(0))
		s.Require().NoError(err)

		_, _ = client.User().GetCurrentUser(context.Background())
	})
	s.Equal("/dataAccess/query", capturedPath)
}

func (s *NewClientTestSuite) captureRequestPath(fn func(serverURL string)) string {
	var capturedPath string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedPath = r.URL.Path

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"errors":[{"message":"test server"}]}`))
	}))
	defer server.Close()

	fn(server.URL)

	return capturedPath
}
