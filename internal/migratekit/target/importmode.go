package target

import "context"

type finalImportKey struct{}

// WithFinalImport marks the pass of a final import, whose source is powered off.
func WithFinalImport(ctx context.Context) context.Context {
	return context.WithValue(ctx, finalImportKey{}, true)
}

// FinalImport reports whether the pass is a final import.
func FinalImport(ctx context.Context) bool {
	final, _ := ctx.Value(finalImportKey{}).(bool)
	return final
}
