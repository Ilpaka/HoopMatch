package observability_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ilyapanov/hoopmatch/backend/pkg/observability"
)

func TestNewRegistry_HasDefaults(t *testing.T) {
	t.Parallel()
	reg := observability.NewRegistry()
	require.NotNil(t, reg)

	// register a sample metric and ensure gather works
	c := prometheus.NewCounter(prometheus.CounterOpts{Name: "sample"})
	reg.MustRegister(c)
	c.Inc()
	mf, err := reg.Gather()
	require.NoError(t, err)
	assert.NotEmpty(t, mf)
}

func TestMetricsServer_HealthzAndMetrics(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	srv := observability.NewMetricsServer(addr, observability.NewRegistry())
	go func() { _ = srv.Run() }()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	deadline := time.Now().Add(2 * time.Second)
	var resp *http.Response
	for time.Now().Before(deadline) {
		resp, err = http.Get("http://" + addr + "/healthz")
		if err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, 200, resp.StatusCode)
	b, _ := io.ReadAll(resp.Body)
	assert.Equal(t, "ok", string(b))

	resp2, err := http.Get("http://" + addr + "/metrics")
	require.NoError(t, err)
	defer resp2.Body.Close()
	assert.Equal(t, 200, resp2.StatusCode)
}
