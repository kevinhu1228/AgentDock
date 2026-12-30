package runtime

import (
	"context"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lengzhao/AgentDock/config"
	"github.com/lengzhao/AgentDock/platform/taskloom"
	"github.com/lengzhao/agentkit"
	"github.com/lengzhao/pluginkit/build"
)

// Each automatic binding owns a runner. The parent owns chat, schedules,
// host presence and discovery. Never reload the parent graph on a list change.
type managedHost struct {
	cfg        config.Config
	layout     Layout
	env        map[string]map[string]string
	id         string
	manual     map[string]bool
	authorized atomic.Bool
	online     sync.Map
}
type managedAgent struct {
	runtime string
	cancel  context.CancelFunc
	done    chan struct{}
	feed    *taskloom.DynamicFeed
}

func newManaged(cfg config.Config, layout Layout, env map[string]map[string]string, probes []taskloom.PreferenceProbe) *managedHost {
	m := &managedHost{cfg: cfg, layout: layout, env: env, id: fmt.Sprintf("dock-%x", sha256.Sum256([]byte(cfg.InstallID))), manual: map[string]bool{}}
	for _, p := range probes {
		m.manual[p.Subject] = true
	}
	return m
}
func (m *managedHost) device() taskloom.Device {
	return taskloom.Device{ID: m.id, Name: m.cfg.Taskloom.Name, Allowed: m.allowed, Bindings: func(id string) []string {
		var ids []string
		m.online.Range(func(k, v any) bool {
			a := v.(*managedAgent)
			if a.runtime == id {
				if _, err := a.feed.Authorization(); err == nil {
					ids = append(ids, k.(string))
				}
			}
			return true
		})
		return ids
	}}
}
func (m *managedHost) allowed(id string) bool {
	g := m.cfg.Taskloom.Auto
	return g != nil && m.authorized.Load() && slices.Contains(g.Executors, id)
}
func (m *managedHost) reconcile(ctx context.Context, account *taskloom.Account) {
	grant := m.cfg.Taskloom.Auto
	if grant == nil {
		return
	}
	running := map[string]*managedAgent{}
	stop := func(id string) { a := running[id]; m.online.Delete(id); a.cancel(); <-a.done; delete(running, id) }
	defer func() {
		for _, a := range running {
			a.cancel()
		}
		for id := range running {
			stop(id)
		}
	}()
	timer := time.NewTimer(0)
	defer timer.Stop()
	var last time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		viewer, agents, err := account.Discover(ctx)
		timer.Reset(6 * time.Second)
		if err != nil && time.Since(last) < 30*time.Second {
			continue
		}
		valid := err == nil && viewer.Subject == grant.Owner && viewer.Tenant == grant.Tenant
		m.authorized.Store(valid)
		desired := map[string]string{}
		if valid {
			last = time.Now()
			for _, a := range agents {
				if a.Active && a.Host == m.id && !m.manual[a.Subject] && m.allowed(a.Runtime) {
					desired[a.Subject] = a.Runtime
				}
			}
		}
		for id, a := range running {
			if desired[id] != a.runtime {
				stop(id)
				continue
			}
			select {
			case <-a.done:
				stop(id)
			default:
			}
		}
		for id, adapter := range desired {
			if running[id] != nil || ctx.Err() != nil {
				continue
			}
			a, e := m.start(ctx, account, id, adapter)
			if e != nil {
				slog.Warn("Taskloom managed runner unavailable", "subject", id, "error", e)
				continue
			}
			running[id] = a
			m.online.Store(id, a)
		}
	}
}

func (m *managedHost) start(ctx context.Context, account *taskloom.Account, subject, adapter string) (*managedAgent, error) {
	c := m.cfg
	agent, ok := c.Agent(adapter)
	if !ok || !m.allowed(adapter) {
		return nil, fmt.Errorf("unauthorized executor")
	}
	tenant := c.Taskloom.Auto.Tenant
	name := fmt.Sprintf("%x", sha256.Sum256([]byte(c.Taskloom.BaseURL+"\x00"+tenant+"\x00"+subject)))
	l := m.layout
	l.StateDir = filepath.Join(l.StateDir, "managed", name)
	l.InstanceDir = filepath.Join(l.InstanceDir, "managed", name)
	p := config.Platform{Kind: config.TaskloomKind, Settings: map[string]string{"tenant": tenant, "subject": subject, "agentId": adapter, "baseUrl": c.Taskloom.BaseURL, "policy": "server"}}
	c.Platforms = []config.Platform{c.Primary(), p}
	c.Scheduling.Disabled = true
	c.MCP = nil
	c.Agents = []config.Agent{agent}
	c.Runtime.DefaultAgent = adapter
	accountCfg := *c.Taskloom
	accountCfg.Auto = nil
	c.Taskloom = &accountCfg
	graph, root, err := graphForHost(c, l, Secrets{AgentEnv: m.env, Platforms: map[string]Secrets{"taskloom": {AppID: subject}}}, nil, m.id)
	if err != nil {
		return nil, err
	}
	child, cancel := context.WithCancel(ctx)
	runner, result, err := build.Build[agentkit.Runner](child, graph, root)
	if err != nil {
		cancel()
		return nil, err
	}
	feed, ok := build.GetByID[*taskloom.DynamicFeed](result, "platform.taskloom.feed")
	if !ok {
		cancel()
		return nil, fmt.Errorf("missing managed feed")
	}
	probe := taskloom.PreferenceProbe{Base: c.Taskloom.BaseURL, Subject: subject, Tenant: tenant, Adapter: adapter, Authorization: feed.Authorization, Host: m.id}
	worker := leaseRunner{Runner: runner, account: account, bindings: []binding{{feed, probe}}, probes: []taskloom.PreferenceProbe{probe}}
	a := &managedAgent{runtime: adapter, feed: feed, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(a.done)
		if e := worker.Run(child, result); e != nil && child.Err() == nil {
			slog.Warn("managed runner exited", "subject", subject)
		}
		cancel()
		shutdown, finish := context.WithTimeout(context.Background(), 20*time.Second)
		defer finish()
		if err := worker.Stop(shutdown); err != nil {
			slog.Warn("managed runner stop failed", "subject", subject)
		}
	}()
	return a, nil
}
