// Package tenant carries the authenticated tenant identity through request context.
package tenant

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type key struct{}

// WithID returns a context carrying the authenticated tenant ID.
func WithID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, key{}, id)
}

// FromContext extracts the authenticated tenant ID, if present.
func FromContext(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(key{}).(string)
	return id, ok && id != ""
}

// Require rejects a request whose tenant ID does not match the authenticated context.
func Require(ctx context.Context, requestedTenant string) error {
	id, ok := FromContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "missing authenticated tenant context")
	}
	if requestedTenant != id {
		return status.Error(codes.PermissionDenied, "cross-tenant access denied")
	}
	return nil
}
