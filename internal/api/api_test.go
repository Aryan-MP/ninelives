package api_test

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Aryan-MP/ninelives/internal/api"
	"github.com/Aryan-MP/ninelives/internal/store"
	"github.com/Aryan-MP/ninelives/internal/testdb"
)

func TestAPI(t *testing.T) {
	dsn, drop, err := testdb.New(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	s, err := store.Open(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		s.Close()
		if err := drop(); err != nil {
			t.Error(err)
		}
	})
	h := api.Handler(s, slog.New(slog.DiscardHandler))
	for _, tc := range []struct {
		name, method, path, host, kind, body string
		code                                 int
		want                                 string
	}{
		{"submit", "POST", "/jobs", "127.0.0.1:1", "application/json", `{"task":"x"}`, 201, `"id":1`},
		{"no task", "POST", "/jobs", "localhost", "application/json", `{}`, 400, ""},
		{"show", "GET", "/jobs/1", "localhost:1", "", "", 200, `"queued"`},
		{"no steps yet", "GET", "/jobs/1/steps", "localhost", "", "", 200, `[]`},
		{"no files yet", "GET", "/jobs/1/files", "localhost", "", "", 200, `{}`},
		{"no such job", "GET", "/jobs/99/files", "localhost", "", "", 404, ""},
		{"not a number", "GET", "/jobs/x", "localhost", "", "", 400, ""},
		{"settle needs an answer", "POST", "/jobs/1/settle", "localhost", "application/json", `{}`, 400, ""},
		{"settle a job that isn't unknown", "POST", "/jobs/1/settle", "localhost", "application/json", `{"happened":true}`, 409, ""},
		{"another site's name for this machine", "GET", "/jobs/1", "evil.example", "", "", 403, ""},
		{"a form from a web page", "POST", "/jobs", "localhost", "text/plain", `{"task":"x"}`, 415, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			r.Host = tc.host
			if tc.kind != "" {
				r.Header.Set("Content-Type", tc.kind)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != tc.code || !strings.Contains(w.Body.String(), tc.want) {
				t.Errorf("%d %s, want %d with %q", w.Code, http.StatusText(w.Code)+" "+w.Body.String(), tc.code, tc.want)
			}
		})
	}
}
