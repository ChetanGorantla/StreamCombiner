package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
)

// Docker talks to the Docker Engine API over its unix socket (HANDOFF.md 8:
// kill, pause and unpause workers; discovery by label).
type Docker struct {
	c      *http.Client // requests, with a timeout
	stream *http.Client // the event stream, without one
}

func NewDocker(socket string) *Docker {
	t := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", socket)
	}}
	return &Docker{c: &http.Client{Timeout: 5 * time.Second, Transport: t},
		stream: &http.Client{Transport: t}}
}

// Deaths calls f for every labelled container that exits, with its exit
// code, until ctx ends (reconnecting if the stream breaks).
func (d *Docker) Deaths(ctx context.Context, label string, f func(name, exitCode string)) {
	filters, _ := json.Marshal(map[string][]string{"type": {"container"}, "event": {"die"}, "label": {label}})
	for ctx.Err() == nil {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet,
			"http://docker/v1.43/events?filters="+url.QueryEscape(string(filters)), nil)
		resp, err := d.stream.Do(req)
		if err == nil {
			dec := json.NewDecoder(resp.Body)
			for {
				var e struct {
					Actor struct{ Attributes map[string]string }
				}
				if dec.Decode(&e) != nil {
					break
				}
				f(e.Actor.Attributes["name"], e.Actor.Attributes["exitCode"])
			}
			resp.Body.Close()
		}
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
		}
	}
}

// Container is a worker container as discovery sees it.
type Container struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	State string `json:"state"` // running, paused, exited, restarting, ...
	Addr  string `json:"addr"`  // admin gRPC address; empty when not running
}

// Workers lists containers labelled role=worker (running or not), with the
// admin address from the admin-port label on the container's network IP.
func (d *Docker) Workers(ctx context.Context, label string) ([]Container, error) {
	f, _ := json.Marshal(map[string][]string{"label": {label}})
	var raw []struct {
		ID              string
		Names           []string
		State           string
		Labels          map[string]string
		NetworkSettings struct {
			Networks map[string]struct{ IPAddress string }
		}
	}
	if err := d.do(ctx, http.MethodGet, "/containers/json?all=1&filters="+url.QueryEscape(string(f)), &raw); err != nil {
		return nil, err
	}
	out := make([]Container, 0, len(raw))
	for _, r := range raw {
		c := Container{ID: r.ID, State: r.State}
		if len(r.Names) > 0 {
			c.Name = strings.TrimPrefix(r.Names[0], "/")
		}
		port := r.Labels["streamcombiner.admin-port"]
		if port == "" {
			port = "9100"
		}
		if r.State == "running" || r.State == "paused" {
			for _, n := range r.NetworkSettings.Networks {
				if n.IPAddress != "" {
					c.Addr = net.JoinHostPort(n.IPAddress, port)
					break
				}
			}
		}
		out = append(out, c)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].Name < out[b].Name })
	return out, nil
}

// Act runs kill, pause, unpause or start on a container.
func (d *Docker) Act(ctx context.Context, id, action string) error {
	switch action {
	case "kill", "pause", "unpause", "start":
	default:
		return fmt.Errorf("unknown action %q", action)
	}
	return d.do(ctx, http.MethodPost, "/containers/"+url.PathEscape(id)+"/"+action, nil)
}

func (d *Docker) do(ctx context.Context, method, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, "http://docker/v1.43"+path, nil)
	if err != nil {
		return err
	}
	resp, err := d.c.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("docker %s %s: %s: %s", method, path, resp.Status, strings.TrimSpace(string(body)))
	}
	if out != nil {
		return json.Unmarshal(body, out)
	}
	return nil
}
