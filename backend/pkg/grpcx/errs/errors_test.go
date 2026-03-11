package errs_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/errs"
)

func TestMap_Sentinels(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		in   error
		want codes.Code
	}{
		{"invalid", fmt.Errorf("bad: %w", errs.ErrInvalidArg), codes.InvalidArgument},
		{"notfound", fmt.Errorf("nope: %w", errs.ErrNotFound), codes.NotFound},
		{"already", fmt.Errorf("dup: %w", errs.ErrAlreadyExists), codes.AlreadyExists},
		{"auth", fmt.Errorf("no token: %w", errs.ErrUnauthenticated), codes.Unauthenticated},
		{"perm", fmt.Errorf("no: %w", errs.ErrPermissionDenied), codes.PermissionDenied},
		{"precond", fmt.Errorf("state: %w", errs.ErrFailedPrecondition), codes.FailedPrecondition},
		{"conflict", fmt.Errorf("c: %w", errs.ErrConflict), codes.FailedPrecondition},
		{"unavail", fmt.Errorf("u: %w", errs.ErrUnavailable), codes.Unavailable},
		{"unknown", errors.New("opaque"), codes.Internal},
		{"nil", nil, codes.OK},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := errs.Map(tc.in)
			assert.Equal(t, tc.want, status.Code(got))
		})
	}
}

func TestMap_PassesThroughStatus(t *testing.T) {
	t.Parallel()

	orig := status.Error(codes.ResourceExhausted, "x")
	got := errs.Map(orig)
	assert.Equal(t, codes.ResourceExhausted, status.Code(got))
}

func TestInternal_HidesDetails(t *testing.T) {
	t.Parallel()

	err := errs.Internal(errors.New("password=very secret"))
	st, _ := status.FromError(err)
	assert.NotContains(t, st.Message(), "secret")
}
