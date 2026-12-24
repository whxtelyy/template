package main

import (
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

func TestServeError(t *testing.T) {
	for _, transport := range []string{"HTTP", "gRPC"} {
		t.Run(transport, func(t *testing.T) {
			cause := errors.New("listener failed")
			err := serveError(transport, cause)
			require.ErrorIs(t, err, cause)
			require.EqualError(t, err, "serve "+transport+": listener failed")
			for _, normal := range []error{nil, http.ErrServerClosed, grpc.ErrServerStopped} {
				require.NoError(t, serveError(transport, normal))
			}
		})
	}
}
