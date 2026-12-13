// Package sqlaction runs the single-statement write routes of a SQL plugin
// (DDL, grants, kills) and reports their outcome to the action UI.
package sqlaction

import "context"

// Result is what an action route returns to the UI.
type Result struct {
	OK      bool   `json:"ok"`
	Message string `json:"message,omitempty"`
}

// Exec runs one statement, mapping driver errors to plugin errors.
type Exec func(ctx context.Context, statement string) error

// Run builds a statement and executes it, reporting message on success.
func Run(ctx context.Context, exec Exec, message string, build func() (string, error)) (any, error) {
	statement, err := build()
	if err != nil {
		return nil, err
	}
	if err := exec(ctx, statement); err != nil {
		return nil, err
	}
	return Result{OK: true, Message: message}, nil
}

// Statement is a build step for a statement that needs no validation.
func Statement(statement string) func() (string, error) {
	return func() (string, error) { return statement, nil }
}
