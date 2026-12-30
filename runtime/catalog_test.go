package runtime

import (
	"context"
	"github.com/lengzhao/AgentDock/config"
	"github.com/lengzhao/AgentDock/credentials"
	"github.com/lengzhao/pluginkit/build"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// Stand in for the messaging loop only. Exercise Build and the actual
// account lifecycle with no registered Taskloom Agent and no external traffic.
type catalogLoop struct{}

func (catalogLoop) Run(ctx context.Context, _ *build.Result) error { <-ctx.Done(); return nil }
func (catalogLoop) Stop(context.Context) error                     { return nil }

func TestCatalogStartsWithoutBindings(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 8*time.Second)
	defer stop()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/agents/runtimes" || r.Method != "POST" || r.Header.Get("Authorization") != "Bearer personal" {
			t.Error("unexpected request")
			return
		}
		stop()
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()
	cfg := config.Default()
	cfg.PrimaryKind = "lark"
	cfg.Platforms = []config.Platform{{Kind: "lark", AppIDRef: "env:APP_ID", AppSecretRef: "env:APP_SECRET", AllowFrom: "owner"}}
	cfg.Agents = []config.Agent{{ID: "codex", Command: []string{"unused-test-adapter"}, Cwd: "work"}}
	cfg.Runtime.DefaultAgent = "codex"
	cfg.Taskloom = &config.TaskloomAccount{BaseURL: srv.URL + "/v1", Credential: "env:PERSONAL"}
	resolver := credentials.NewResolver(credentials.NewMemoryStore(), func(k string) (string, bool) {
		if k == "PERSONAL" {
			return "personal", true
		}
		return k, true
	})
	root, r, err := Build(ctx, cfg, Layout{Home: t.TempDir(), InstanceDir: t.TempDir(), StateDir: t.TempDir()}, resolver)
	if err != nil {
		t.Fatal(err)
	}
	runner, ok := root.(*leaseRunner)
	if !ok || len(runner.bindings) > 0 {
		t.Fatal("account discovery not installed")
	}
	runner.Runner = catalogLoop{}
	if err := runner.Run(ctx, r); err != nil || ctx.Err() != context.Canceled {
		t.Fatal(err, ctx.Err())
	}
}

func TestManagedHostGrant(t *testing.T) {
	cfg := config.Default()
	cfg.InstallID = "first"
	cfg.Taskloom = &config.TaskloomAccount{Auto: &config.AutoAccess{Owner: "user", Tenant: "tenant", Executors: []string{"codex"}}}
	makeHost := func() *managedHost { return newManaged(cfg, Layout{}, nil, nil) }
	m := makeHost()
	if m.allowed("codex") || m.id != makeHost().id {
		t.Fatal("unverified grant or unstable identity")
	}
	m.authorized.Store(true)
	if !m.allowed("codex") || m.allowed("other") {
		t.Fatal("executor scope")
	}
	cfg.InstallID = "second"
	if m.id == makeHost().id {
		t.Fatal("device collision")
	}
}
