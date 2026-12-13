// Package restroute builds route handlers that forward a request to one REST
// endpoint unchanged.
package restroute

import (
	"net/http"
	"net/url"

	"github.com/charlesng35/shellcn-contrib/shared/reqparam"
	"github.com/charlesng35/shellcn-contrib/shared/searchrest"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Session is what the handlers need from a plugin session.
type Session interface {
	REST() *searchrest.Client
	// Writable fails when the connection is read-only.
	Writable() error
}

// Resolver returns the request's session.
type Resolver[S Session] func(*plugin.RequestContext) (S, error)

// Handler is a route handler.
type Handler = func(*plugin.RequestContext) (any, error)

// Path derives the upstream path from a request.
type Path func(*plugin.RequestContext) string

// Ack reports a write whose upstream response carries nothing to show.
type Ack struct {
	OK bool `json:"ok"`
}

// Under is prefix followed by the escaped request parameter param.
func Under(prefix, param string) Path {
	return func(rc *plugin.RequestContext) string {
		return prefix + url.PathEscape(reqparam.Value(rc, param))
	}
}

// Fixed is a path that does not depend on the request.
func Fixed(path string) Path {
	return func(*plugin.RequestContext) string { return path }
}

// Then is p followed by the fixed suffix.
func (p Path) Then(suffix string) Path {
	return func(rc *plugin.RequestContext) string { return p(rc) + suffix }
}

// Get forwards a GET and returns the decoded object.
func Get[S Session](session Resolver[S], path Path) Handler {
	return func(rc *plugin.RequestContext) (any, error) {
		s, err := session(rc)
		if err != nil {
			return nil, err
		}
		var out plugin.TableRow
		err = s.REST().Do(rc.Ctx, http.MethodGet, path(rc), nil, nil, &out)
		return out, err
	}
}

// Write forwards a bodiless write on a writable connection and returns the
// decoded object.
func Write[S Session](session Resolver[S], method string, path Path) Handler {
	return func(rc *plugin.RequestContext) (any, error) {
		s, err := Writable(rc, session)
		if err != nil {
			return nil, err
		}
		var out plugin.TableRow
		err = s.REST().Do(rc.Ctx, method, path(rc), nil, nil, &out)
		return out, err
	}
}

// Discard forwards a bodiless write on a writable connection and reports
// only whether it succeeded.
func Discard[S Session](session Resolver[S], method string, path Path) Handler {
	return func(rc *plugin.RequestContext) (any, error) {
		s, err := Writable(rc, session)
		if err != nil {
			return nil, err
		}
		err = s.REST().Do(rc.Ctx, method, path(rc), nil, nil, nil)
		return Ack{OK: err == nil}, err
	}
}

// Writable returns the request's session, failing when it is read-only.
func Writable[S Session](rc *plugin.RequestContext, session Resolver[S]) (S, error) {
	s, err := session(rc)
	if err != nil {
		return s, err
	}
	return s, s.Writable()
}

// Paged returns the request's session and page parameters.
func Paged[S any](rc *plugin.RequestContext, session func(*plugin.RequestContext) (S, error)) (S, plugin.PageRequest, error) {
	s, err := session(rc)
	if err != nil {
		return s, plugin.PageRequest{}, err
	}
	req, err := rc.Page()
	return s, req, err
}
