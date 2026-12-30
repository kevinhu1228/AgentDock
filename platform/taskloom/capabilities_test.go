package taskloom

import (
	"context"
	"encoding/json"
	"github.com/lengzhao/agentkit/cap/acp"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"
)

type catalogAdapter struct {
	inspector
	models []string
}

func (i *catalogAdapter) InspectPreferences(ctx context.Context, c acp.RuntimeChoice) (acp.RuntimeObservation, error) {
	i.models = append(i.models, c.Model)
	if c.Model == "" {
		c.Model = "a"
	}
	return acp.RuntimeObservation{Confirmed: true, Model: c.Model, Models: []string{"a", "b", "b", "bad id"}, Efforts: []string{"low", "high"}}, nil
}
func TestCatalogWithoutAnyAgent(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	adapter := new(catalogAdapter)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/agents/runtimes" || r.Header.Get("Authorization") != "Bearer human" {
			t.Error("account")
		}
		var c capability
		if json.NewDecoder(r.Body).Decode(&c) != nil || c.Host == "" || len(c.Agents) > 0 {
			t.Error("unexpected report")
		}
		if c.State == "ready" && !slices.Equal(c.Models, []string{"a", "b"}) {
			t.Error("models")
		}
		if len(c.Efforts["b"]) == 2 {
			cancel()
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"Model": "b"})
	}))
	defer server.Close()
	NewAccount(server.URL, "human").ServeCapabilities(ctx, []PreferenceInspector{adapter}, nil)
	if ctx.Err() != context.Canceled || !slices.Equal(adapter.models, []string{"", "b"}) {
		t.Fatal(ctx.Err(), adapter.models)
	}
}
