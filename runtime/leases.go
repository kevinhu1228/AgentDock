package runtime

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/lengzhao/AgentDock/platform/taskloom"
	"github.com/lengzhao/agentkit"
	"github.com/lengzhao/pluginkit/build"
)

type binding struct {
	feed            *taskloom.DynamicFeed
	subject, tenant string
}

// Start exchanges and renewals only after a successful build. Run joins them on every exit.
type leaseRunner struct {
	agentkit.Runner
	account  *taskloom.Account
	bindings []binding
	probes   []taskloom.PreferenceProbe
}

func (r *leaseRunner) Run(ctx context.Context, result *build.Result) error {
	child, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	for _, l := range r.bindings {
		wg.Go(func() { l.feed.Serve(child, r.account, l.subject, l.tenant) })
	}
	wg.Go(func() {
		adapters := map[string]taskloom.PreferenceInspector{}
		for _, item := range build.CollectInstances[taskloom.PreferenceInspector](result) {
			adapters[string(item.Value.ID())] = item.Value
		}
		// Serial discovery bounds subprocess count even for large teams.
		timer := time.NewTimer(time.Second)
		defer timer.Stop()
		for {
			select {
			case <-child.Done():
				return
			case <-timer.C:
				for _, p := range r.probes {
					if child.Err() != nil {
						return
					}
					if err := p.Check(child, adapters[p.Adapter]); err != nil && child.Err() == nil {
						slog.Warn("Taskloom runtime inspection unavailable", "adapter", p.Adapter)
					}
				}
				timer.Reset(30 * time.Second)
			}
		}
	})
	return r.Runner.Run(child, result)
}
