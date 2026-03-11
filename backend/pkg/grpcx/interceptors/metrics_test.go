package interceptors_test

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/interceptors"
)

func TestMetrics_RecordsUnary(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	m := interceptors.NewMetrics(reg)

	_, _ = m.Unary()(
		context.Background(),
		"req",
		&grpc.UnaryServerInfo{FullMethod: "/svc/M"},
		func(ctx context.Context, req any) (any, error) {
			return nil, status.Error(codes.NotFound, "x")
		},
	)

	mf, err := reg.Gather()
	require.NoError(t, err)

	var found bool
	for _, fam := range mf {
		if fam.GetName() == "hoopmatch_grpc_requests_total" {
			for _, m := range fam.GetMetric() {
				if labelValue(m, "method") == "/svc/M" && labelValue(m, "code") == "NotFound" {
					assert.Equal(t, float64(1), m.GetCounter().GetValue())
					found = true
				}
			}
		}
	}
	assert.True(t, found, "expected counter to be incremented")
}

func labelValue(m *dto.Metric, key string) string {
	for _, l := range m.Label {
		if l.GetName() == key {
			return l.GetValue()
		}
	}
	return ""
}
