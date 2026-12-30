package taskloom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/lengzhao/agentkit"
	"github.com/lengzhao/agentkit/cap/acp"
	"github.com/lengzhao/agentkit/runtime/rctx"
)

var _ acp.RuntimePreferences = (*SessionMCP)(nil)

// runtimeRequest uses only the authenticated platform feed. Never send a
// personal MCP default or a scheduled job's credential to an Agent endpoint.
func (s *SessionMCP) runtimeRequest(ctx context.Context, path string, body []byte, out any) error {
	if s.platform == nil {
		return errors.New("Taskloom runtime requires an Agent feed")
	}
	endpoints, err := s.platform.SessionMCPServers(ctx)
	if err != nil {
		return err
	}
	for _, endpoint := range endpoints {
		h := endpoint.HTTP
		if h == nil || h.Name != "taskloom" || !strings.HasSuffix(h.URL, "/mcp") || h.Headers["Authorization"] == "" {
			continue
		}
		return preferenceRequest(ctx, strings.TrimSuffix(h.URL, "/mcp"), h.Headers["Authorization"], path, body, out)
	}
	return errors.New("Taskloom Agent endpoint unavailable")
}

func (s *SessionMCP) Preferences(ctx context.Context, adapter string) (acp.RuntimeChoice, error) {
	var pref acp.RuntimeChoice
	if rctx.RouteRefFromContext(ctx).Platform != "taskloom" {
		return pref, nil
	}
	var me struct {
		Host, Kind, Subject, Tenant, Runtime, Model, Effort string
		RuntimeVersion                                      int64
	}
	if err := s.runtimeRequest(ctx, "/me", nil, &me); err != nil {
		return pref, err
	}
	if me.Kind != "agent" || me.Subject == "" || me.Tenant == "" {
		return pref, errors.New("missing Taskloom Agent identity")
	}
	if me.Host != s.host {
		return pref, errors.New("Taskloom host binding changed")
	}
	if me.Runtime == "" {
		return pref, nil
	}
	if me.RuntimeVersion < 1 || adapter != me.Runtime {
		return pref, errors.New("Taskloom runtime does not match the locally assigned adapter")
	}
	return acp.RuntimeChoice{Revision: me.RuntimeVersion, Model: me.Model, Effort: me.Effort}, nil
}
func (s *SessionMCP) ObservePreferences(ctx context.Context, pref acp.RuntimeChoice, obs acp.RuntimeObservation) error {
	if pref.Revision < 1 || rctx.RouteRefFromContext(ctx).Platform != "taskloom" {
		return nil
	}
	report, err := json.Marshal(obs)
	if err != nil {
		return err
	}
	body, err := json.Marshal(struct {
		RuntimeVersion int64
		Report         string
	}{pref.Revision, string(report)})
	if err != nil {
		return err
	}
	return s.runtimeRequest(ctx, "/account/runtime-report", body, nil)
}

func preferenceRequest(ctx context.Context, base, auth, path string, body []byte, out any) error {
	method := "GET"
	if body != nil {
		method = "POST"
	}
	req, err := http.NewRequestWithContext(ctx, method, base+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", auth)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", requestID())
	}
	client := http.Client{Timeout: 8 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("Taskloom Agent settings HTTP %d", resp.StatusCode)
	}
	if out != nil {
		return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(out)
	}
	return nil
}

// PreferenceInspector is supplied by the configured ACP adapter. Discovery
// never uses a command line, credentials or working directory from Taskloom.
type PreferenceInspector interface {
	ID() agentkit.AgentID
	InspectPreferences(context.Context, acp.RuntimeChoice) (acp.RuntimeObservation, error)
}
type PreferenceProbe struct {
	Host                           string
	Base, Subject, Tenant, Adapter string
	Authorization                  func() (string, error)
}

func (p PreferenceProbe) Check(ctx context.Context, adapter PreferenceInspector) error {
	auth, err := p.Authorization()
	if err != nil {
		return nil
	} // dynamic feed has not signed in yet
	var me struct {
		Host, Kind, Tenant, Subject, Runtime, Model, Effort, RuntimeReport string
		RuntimeVersion                                                     int64
	}
	if err = preferenceRequest(ctx, p.Base, auth, "/me", nil, &me); err != nil {
		return err
	}
	if me.Kind != "agent" || me.Subject != p.Subject || me.Tenant == "" || p.Tenant != "" && me.Tenant != p.Tenant {
		return errors.New("Taskloom identity changed")
	}
	if me.Host != p.Host {
		return nil
	}
	if me.RuntimeVersion < 1 || me.Runtime == "" || me.RuntimeReport != "" {
		return nil
	}
	var obs acp.RuntimeObservation
	reason := "binding"
	if adapter != nil && string(adapter.ID()) == me.Runtime && me.Runtime == p.Adapter {
		child, cancel := context.WithTimeout(ctx, 45*time.Second)
		defer cancel()
		obs, err = adapter.InspectPreferences(child, acp.RuntimeChoice{Revision: me.RuntimeVersion, Model: me.Model, Effort: me.Effort})
		reason = ""
		if err != nil {
			reason = "unsupported"
			obs.Confirmed = false
		}
	}
	report, err := json.Marshal(struct {
		acp.RuntimeObservation
		Probe  bool
		Reason string
	}{obs, true, reason})
	if err != nil {
		return err
	}
	body, err := json.Marshal(struct {
		RuntimeVersion int64
		Report         string
	}{me.RuntimeVersion, string(report)})
	if err != nil {
		return err
	}
	return preferenceRequest(ctx, p.Base, auth, "/account/runtime-report", body, nil)
}
