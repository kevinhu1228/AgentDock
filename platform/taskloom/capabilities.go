package taskloom

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/lengzhao/agentkit/cap/acp"
	"regexp"
	"slices"
	"sort"
	"time"
)

type Device struct {
	ID, Name string
	Allowed  func(string) bool
	Bindings func(string) []string
}
type capability struct {
	Name                          string
	Auto                          bool
	Host, Runtime, State, Default string
	Models, Agents                []string
	Efforts                       map[string][]string
}

var optionID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:/+@-]{0,159}$`)

func options(ids []string, max int) []string {
	out := []string{}
	for _, id := range ids {
		if optionID.MatchString(id) && !slices.Contains(out, id) {
			out = append(out, id)
		}
		if len(out) == max {
			break
		}
	}
	return out
}
func (c *capability) apply(model string, o acp.RuntimeObservation, err error) {
	if model == "" {
		c.Efforts = map[string][]string{}
		c.Models = options(o.Models, 256)
		c.Default = ""
		c.State = "error"
		if err != nil || !o.Confirmed {
			return
		}
		c.State = "ready"
		if slices.Contains(c.Models, o.Model) {
			c.Default = o.Model
			c.Efforts[o.Model] = options(o.Efforts, 32)
		}
	} else if err == nil && o.Confirmed && o.Model == model && slices.Contains(c.Models, model) {
		c.Efforts[model] = options(o.Efforts, 32)
	}
}

// ServeCapabilities renews presence independently of slow ACP startup. One
// worker per host, no prompts, no externally supplied executables or arguments.
func (a *Account) ServeCapabilities(ctx context.Context, inspectors []PreferenceInspector, bindings []PreferenceProbe) {
	a.ServeDevice(ctx, inspectors, bindings, Device{ID: requestID()})
}
func (a *Account) ServeDevice(ctx context.Context, inspectors []PreferenceInspector, bindings []PreferenceProbe, device Device) {
	host := device.ID
	type entry struct {
		capability
		last           []byte
		adapter        PreferenceInspector
		refresh, retry time.Time
	}
	var entries []*entry
	for _, i := range inspectors {
		id := string(i.ID())
		if optionID.MatchString(id) {
			entries = append(entries, &entry{capability: capability{Host: host, Name: device.Name, Runtime: id, State: "pending"}, adapter: i})
		}
	}
	if len(entries) == 0 {
		return
	}
	type outcome struct {
		e     *entry
		model string
		obs   acp.RuntimeObservation
		err   error
	}
	done := make(chan outcome, 1)
	busy := false
	child, cancel := context.WithCancel(ctx)
	defer func() {
		cancel()
		if busy {
			<-done
		}
	}()
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case result := <-done:
			busy = false
			e := result.e
			e.apply(result.model, result.obs, result.err)
			if result.model == "" {
				e.refresh = time.Now().Add(10 * time.Minute)
				if e.State == "error" {
					e.refresh = time.Now().Add(time.Minute)
				}
			}
			if result.err != nil || !result.obs.Confirmed || (result.model != "" && result.obs.Model != result.model) {
				e.retry = time.Now().Add(time.Minute)
			}
			timer.Reset(0)
		case <-timer.C:
			for _, e := range entries {
				if ctx.Err() != nil {
					return
				}
				e.Agents = nil
				for _, b := range bindings {
					if b.Adapter == e.Runtime && b.Base == a.base {
						if _, err := b.Authorization(); err == nil {
							e.Agents = append(e.Agents, b.Subject)
						}
					}
				}
				if device.Allowed != nil {
					e.Auto = device.Allowed(e.Runtime)
				}
				if device.Bindings != nil {
					e.Agents = append(e.Agents, device.Bindings(e.Runtime)...)
				}
				sort.Strings(e.Agents)
				full, _ := json.Marshal(e.capability)
				body := full
				if bytes.Equal(e.last, full) {
					body, _ = json.Marshal(struct {
						Host, Runtime string
						Heartbeat     bool
					}{host, e.Runtime, true})
				}
				var request struct {
					Model   string
					Refresh bool
				}
				if preferenceRequest(ctx, a.base, "Bearer "+a.token, "/agents/runtimes", body, &request) != nil {
					continue
				}
				if request.Refresh {
					e.last = nil
					continue
				}
				e.last = full
				if busy || time.Now().Before(e.retry) {
					continue
				}
				model := request.Model
				if time.Now().Before(e.refresh) {
					if e.State != "ready" || !slices.Contains(e.Models, model) {
						continue
					}
					if _, ok := e.Efforts[model]; ok {
						continue
					}
				} else {
					model = ""
				}
				busy = true
				go func() {
					probe, stop := context.WithTimeout(child, 40*time.Second)
					defer stop()
					obs, err := e.adapter.InspectPreferences(probe, acp.RuntimeChoice{Revision: 1, Model: model})
					done <- outcome{e, model, obs, err}
				}()
			}
			timer.Reset(6 * time.Second)
		}
	}
}
