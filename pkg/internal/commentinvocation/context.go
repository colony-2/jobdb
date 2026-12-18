package commentinvocation

import "context"

type contextKey struct{}
type source func() string

func Bind(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, contextKey{}, id)
}

func BindSource(ctx context.Context, current func() string) context.Context {
	return context.WithValue(ctx, contextKey{}, source(current))
}

func Copy(ctx, bound context.Context) context.Context {
	if value := bound.Value(contextKey{}); value != nil {
		return context.WithValue(ctx, contextKey{}, value)
	}
	return Bind(ctx, "")
}

func ID(ctx context.Context) string {
	switch value := ctx.Value(contextKey{}).(type) {
	case source:
		return value()
	case string:
		return value
	default:
		return ""
	}
}

func FollowsReplacements(ctx context.Context) bool {
	_, ok := ctx.Value(contextKey{}).(source)
	return ok
}
