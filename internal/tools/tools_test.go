package tools

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Aryan-MP/ninelives/internal/store"
)

func TestVerdicts(t *testing.T) {
	for _, tc := range []struct {
		name string
		code int
		body string
		want Verdict
	}{
		{"created", 201, "{}", Happened},
		{"bad request", 400, "", Refused},
		{"already exists", 409, `{"error":"already exists"}`, Refused},
		{"key in progress", 409, `{"error":"in_progress"}`, Uncertain},
		{"rate limit", 429, "", NotSent},
		{"request timeout", 408, "", Uncertain},
		{"server error", 500, "", Uncertain},
		{"gateway timeout", 504, "", Uncertain},
		{"redirect, which must not be followed", 302, "", Uncertain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost {
					t.Errorf("got a %s", r.Method)
				}
				w.Header().Set("Location", "/elsewhere")
				w.WriteHeader(tc.code)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			if v, text := NewClient(srv.URL, time.Second).Send(t.Context(), "create_pr", nil, "k"); v != tc.want {
				t.Errorf("%d gave %v (%s), want %v", tc.code, v, text, tc.want)
			}
		})
	}
	t.Run("nobody listens", func(t *testing.T) {
		srv := httptest.NewServer(nil)
		srv.Close()
		if v, _ := NewClient(srv.URL, time.Second).Send(t.Context(), "create_pr", nil, "k"); v != NotSent {
			t.Errorf("got %v", v)
		}
	})
	t.Run("no answer in time", func(t *testing.T) {
		stop := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-stop }))
		defer srv.Close()
		defer close(stop)
		if v, _ := NewClient(srv.URL, 50*time.Millisecond).Send(t.Context(), "create_pr", nil, "k"); v != Uncertain {
			t.Errorf("got %v", v)
		}
	})
}

func TestACallThatCannotRunIsHarmless(t *testing.T) {
	for _, c := range []store.Call{{Tool: "rm_rf"}, {Tool: "send_email", Args: store.Args{"to": "x"}}} {
		if k, err := Check(c); k != store.Read || err == nil {
			t.Errorf("%s: kind %s, error %v", c.Tool, k, err)
		}
	}
}
