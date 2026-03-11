// Package mdkeys holds gRPC metadata and context key constants.
package mdkeys

// Authorization is the metadata key carrying the access token ("Bearer <jwt>").
const Authorization = "authorization"

// RequestID is the metadata key for request tracing.
const RequestID = "x-request-id"

// userIDKey is the unexported context key type used to attach authenticated user ids.
type userIDKey struct{}

// UserIDKey is the singleton key the auth interceptor uses to store the user id in context.
var UserIDKey = userIDKey{}
