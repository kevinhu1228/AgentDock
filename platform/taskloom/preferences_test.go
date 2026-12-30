package taskloom

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/lengzhao/agentkit"
	"github.com/lengzhao/agentkit/cap/acp"
	"github.com/lengzhao/agentkit/runtime/rctx"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type prefSource string

func (s prefSource) SessionMCPServers(context.Context) ([]acp.SessionMCPServer, error) {
	return []acp.SessionMCPServer{{HTTP: &acp.HTTPMCPServer{Name: "taskloom", URL: string(s) + "/mcp", Headers: map[string]string{"Authorization": "Bearer agent"}}}}, nil
}
func TestPreferencesAgentOnly(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer agent" {
			t.Error("wrong identity")
		}
		switch r.URL.Path {
		case "/me":
			fmt.Fprint(w, `{"Kind":"agent","Tenant":"t","Subject":"swift","Runtime":"codex","RuntimeVersion":3,"Model":"small","Effort":"low"}`)
		case "/account/runtime-report":
			if r.Header.Get("Idempotency-Key") == "" || r.Method != "POST" {
				t.Error("missing write identity")
			}
		default:
			t.Error("unexpected path")
		}
	}))
	defer srv.Close()
	s := &SessionMCP{platform: prefSource(srv.URL)}
	if got, e := s.Preferences(t.Context(), "codex"); e != nil || got.Revision != 0 {
		t.Fatal("ordinary chat affected")
	}
	ctx := rctx.ApplyEnvelopeToContext(t.Context(), agentkit.TurnEnvelope{Route: agentkit.RouteRef{Platform: "taskloom"}})
	if _, e := s.Preferences(ctx, "claude"); e == nil {
		t.Fatal("wrong adapter accepted")
	}
	got, e := s.Preferences(ctx, "codex")
	if e != nil || got.Revision != 3 || got.Model != "small" || got.Effort != "low" {
		t.Fatal(got, e)
	}
	if e = s.ObservePreferences(ctx, got, acp.RuntimeObservation{Confirmed: true, Model: "small", Effort: "low"}); e != nil {
		t.Fatal(e)
	}
}

type inspector struct{ calls int }

func (*inspector) ID() agentkit.AgentID { return "codex" }
func (i *inspector) InspectPreferences(_ context.Context, c acp.RuntimeChoice) (acp.RuntimeObservation, error) {
	i.calls++
	return acp.RuntimeObservation{Model: c.Model, Confirmed: true}, nil
}
func TestIdleProbeOnlyInspectsPendingBinding(t *testing.T) {
	var reported bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test" {
			t.Error("identity")
		}
		switch r.URL.Path {
		case "/me":
			v := ""
			if reported {
				v = "saved"
			}
			fmt.Fprintf(w, `{"Kind":"agent","Subject":"swift","Tenant":"t","Runtime":"codex","RuntimeVersion":2,"RuntimeReport":%q,"Model":"tiny"}`, v)
		case "/account/runtime-report":
			var data struct {
				Report         string
				RuntimeVersion int64
			}
			if json.NewDecoder(r.Body).Decode(&data) != nil || data.RuntimeVersion != 2 || !strings.Contains(data.Report, `"Probe":true`) || !strings.Contains(data.Report, `"Model":"tiny"`) {
				t.Error("invalid report")
			}
			reported = true
		default:
			t.Error("unexpected request")
		}
	}))
	defer srv.Close()
	probe := PreferenceProbe{Base: srv.URL, Adapter: "codex", Tenant: "t", Subject: "swift", Authorization: func() (string, error) { return "Bearer test", nil }}
	i := new(inspector)
	for range 2 {
		if e := probe.Check(t.Context(), i); e != nil {
			t.Fatal(e)
		}
	}
	if !reported || i.calls != 1 {
		t.Fatal("duplicate/missing probe")
	}
	probe.Subject = "other"
	if probe.Check(t.Context(), i) == nil {
		t.Fatal("identity mismatch")
	}
}
