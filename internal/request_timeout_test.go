package internal

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/go-retryablehttp"
	"github.com/stretchr/testify/require"
)

func newTimeoutTestClient(timeout time.Duration, retryMax int) *http.Client {
	return CreateHttpClient(&ClientOptions{
		RetryWaitMin:   time.Millisecond,
		RetryWaitMax:   5 * time.Millisecond,
		RetryMax:       retryMax,
		Backoff:        retryablehttp.DefaultBackoff,
		RequestTimeout: timeout,
	})
}

func TestCreateHttpClient_RequestTimeoutIsPerAttemptAndRetried(t *testing.T) {
	var attempts atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if attempts.Add(1) == 1 {
			<-r.Context().Done() // stall until the client gives up on this attempt

			return
		}

		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	resp, err := newTimeoutTestClient(100*time.Millisecond, 2).Post(srv.URL, "application/json", nil)
	require.NoError(t, err)

	defer resp.Body.Close()

	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.EqualValues(t, 2, attempts.Load())
}

func TestCreateHttpClient_RequestTimeoutBoundsExhaustedRetries(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer srv.Close()

	start := time.Now()
	_, err := newTimeoutTestClient(50*time.Millisecond, 2).Post(srv.URL, "application/json", nil) //nolint:bodyclose
	elapsed := time.Since(start)

	require.Error(t, err)
	require.Less(t, elapsed, 2*time.Second, "3 attempts x 50ms plus backoff must stay far below 2s")
}
