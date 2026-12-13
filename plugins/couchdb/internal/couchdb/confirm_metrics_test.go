package couchdb

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/charlesng35/shellcn/sdk/plugin"
	"github.com/charlesng35/shellcn/sdk/plugintest"
)

func TestCriticalRoutesCoverWideBlastRadiusDeletes(t *testing.T) {
	critical := map[string]bool{rid("database.delete"): true, rid("index.delete"): true, rid("designdoc.delete"): true}
	for _, r := range routes() {
		if r.Critical != critical[r.ID] {
			t.Errorf("route %s critical = %v, want %v", r.ID, r.Critical, critical[r.ID])
		}
	}
}

func TestRowActionsResolveFromTheRowAndNameIt(t *testing.T) {
	byID := map[string]plugin.Action{}
	for _, a := range actions() {
		byID[a.ID] = a
	}
	cases := map[string]struct {
		params        map[string]string
		target, typed string
	}{
		rid("index.delete"): {
			params: map[string]string{"db": "${record.database}", "ddoc": "${record.ddoc}", "name": "${record.name}"},
			target: "index ${record.name} in ${record.database}", typed: "${record.name}",
		},
		rid("designdoc.delete"): {
			params: map[string]string{"db": "${resource.namespace}", "ddoc": "${record.name}"},
			target: "_design/${record.name} in ${resource.namespace}", typed: "${record.name}",
		},
		rid("attachment.delete"): {
			params: map[string]string{"db": "${record.database}", "docid": "${record.document}", "name": "${record.name}"},
			target: "attachment ${record.name} on ${record.document}",
		},
		rid("document.delete"): {
			params: map[string]string{"db": "${resource.namespace}", "docid": "${record.id}"},
			target: "document ${record.id}",
		},
	}
	for id, want := range cases {
		a := byID[id]
		for k, v := range want.params {
			if a.Params[k] != v {
				t.Errorf("%s param %s = %q, want %q", id, k, a.Params[k], v)
			}
		}
		if a.Target != want.target || a.ConfirmPhrase != want.typed {
			t.Errorf("%s target/phrase = %q/%q, want %q/%q", id, a.Target, a.ConfirmPhrase, want.target, want.typed)
		}
	}
}

func TestMetricsSamplerDerivesRateFromPartialStats(t *testing.T) {
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/_up":
			writeJSON(w, http.StatusOK, row{"status": "ok"})
			return
		case "/_node/_local/_stats":
		default:
			writeJSON(w, http.StatusForbidden, row{"error": "forbidden"})
			return
		}
		writeJSON(w, http.StatusOK, row{"couchdb": row{"httpd": row{"requests": row{"value": float64(requests.Add(10))}}}})
	}))
	defer srv.Close()
	sess := connectFake(t, New(), srv.URL, plugintest.DirectTransport()).(*Session)
	defer func() { _ = sess.Close() }()

	sample := sess.metricsSampler()
	at := time.Now()
	first, err := sample(t.Context(), at)
	if err != nil {
		t.Fatalf("first sample: %v", err)
	}
	if first["requestsPerSec"] != 0.0 || first["memPct"] != nil {
		t.Fatalf("first frame = %#v, want zero rate and no memory", first)
	}
	second, err := sample(t.Context(), at.Add(2*time.Second))
	if err != nil {
		t.Fatalf("second sample: %v", err)
	}
	if second["requestsPerSec"] != 5.0 {
		t.Fatalf("rate = %v, want 5", second["requestsPerSec"])
	}
}

func TestMetricsSamplerFailsWhenEveryEndpointFails(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/_up" {
			writeJSON(w, http.StatusOK, row{"status": "ok"})
			return
		}
		writeJSON(w, http.StatusUnauthorized, row{"error": "unauthorized"})
	}))
	defer srv.Close()
	sess := connectFake(t, New(), srv.URL, plugintest.DirectTransport()).(*Session)
	defer func() { _ = sess.Close() }()

	if _, err := sess.metricsSampler()(t.Context(), time.Now()); err == nil {
		t.Fatal("a node that answers nothing must mark the sample unavailable")
	}
}
