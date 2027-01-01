// Package tools says which tools exist, what each may touch, and how to call the
// outside ones.
package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/Aryan-MP/ninelives/internal/store"
	"github.com/Aryan-MP/ninelives/internal/workspace"
)

type tool struct {
	kind store.Kind
	path string // for outside tools: where to send the request
	args []string
}

var all = map[string]tool{
	"read_file":    {kind: store.Read, args: []string{"path"}},
	"write_file":   {kind: store.Workspace, args: []string{"path", "text"}},
	"append_file":  {kind: store.Workspace, args: []string{"path", "text"}},
	"create_pr":    {kind: store.Keyed, path: "/pulls", args: []string{"title", "body"}},
	"post_comment": {kind: store.Lookup, path: "/comments", args: []string{"body"}},
	"send_email":   {kind: store.Blind, path: "/emails", args: []string{"to", "body"}},
}

// Check gives the kind of a call. A call that can't run (wrong name, missing
// argument) counts as a read: it changes nothing, and running it gives the error.
func Check(c store.Call) (store.Kind, error) {
	t, ok := all[c.Tool]
	if !ok {
		return store.Read, fmt.Errorf("no tool named %q", c.Tool)
	}
	for _, a := range t.args {
		if _, ok := c.Args[a]; !ok {
			return store.Read, fmt.Errorf("%s needs %q", c.Tool, a)
		}
	}
	return t.kind, nil
}

// Local runs a tool that only touches the workspace.
func Local(ws *workspace.Workspace, c store.Call) (string, error) {
	if _, err := Check(c); err != nil {
		return "", err
	}
	switch c.Tool {
	case "read_file":
		return ws.Read(c.Args["path"])
	case "write_file":
		return "written", ws.Write(c.Args["path"], c.Args["text"])
	case "append_file":
		return "appended", ws.Append(c.Args["path"], c.Args["text"])
	}
	return "", fmt.Errorf("%s is not a local tool", c.Tool)
}

// Verdict is what one attempt tells us. Only the first two are knowledge about the
// action itself.
type Verdict int

const (
	Happened  Verdict = iota // the service confirmed it
	Refused                  // the service looked at this attempt and said no
	NotSent                  // this attempt certainly did nothing: no connection, or 429
	Uncertain                // it may have happened: timeout, lost reply, 5xx, still in progress
)

func (v Verdict) String() string {
	return [...]string{"happened", "refused", "not sent", "uncertain"}[v]
}

// Client calls the outside service.
type Client struct {
	Base string
	HTTP *http.Client
}

func NewClient(base string, timeout time.Duration) *Client {
	return &Client{Base: strings.TrimRight(base, "/"), HTTP: &http.Client{
		Timeout: timeout,
		// A reused connection can break in ways that hide whether a request arrived,
		// and Go then repeats some requests by itself. One connection per request
		// keeps every send visible in the journal.
		Transport: &http.Transport{DisableKeepAlives: true},
		// Following a redirect would turn a POST into a GET and report its 200.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

// Marker is the text that lets us find our own comment again. One per intent: the
// words of a comment are not enough, because posting the same words twice can be
// exactly what the task asks for.
func Marker(key string) string { return "<!-- " + key + " -->" }

// Send makes one attempt.
func (c *Client) Send(ctx context.Context, name string, args store.Args, key string) (Verdict, string) {
	t := all[name]
	body := map[string]string{}
	for k, v := range args {
		body[k] = v
	}
	if t.kind == store.Lookup {
		body["body"] += "\n" + Marker(key)
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return NotSent, err.Error()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.Base+t.path, bytes.NewReader(raw))
	if err != nil {
		return NotSent, err.Error()
	}
	req.Header.Set("Content-Type", "application/json")
	if t.kind == store.Keyed {
		req.Header.Set("Idempotency-Key", key)
	}
	res, err := c.HTTP.Do(req)
	if err != nil {
		var op *net.OpError
		if errors.As(err, &op) && op.Op == "dial" {
			return NotSent, "could not connect"
		}
		return Uncertain, "no reply"
	}
	defer res.Body.Close()
	text, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	switch code := res.StatusCode; {
	case code >= 200 && code < 300:
		// A cut-off body still follows a success status.
		return Happened, string(text)
	case code == http.StatusTooManyRequests:
		return NotSent, "429 too many requests"
	case code == http.StatusRequestTimeout, code == http.StatusTooEarly, code >= 500, code < 400, err != nil:
		return Uncertain, res.Status
	case code == http.StatusConflict && strings.Contains(string(text), "in_progress"):
		return Uncertain, "the first request is still in progress"
	default:
		return Refused, res.Status + ": " + string(text)
	}
}

// Find looks for an earlier send of the same intent.
func (c *Client) Find(ctx context.Context, name, key string) (found bool, result string, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.Base+all[name].path+"?q="+url.QueryEscape(Marker(key)), nil)
	if err != nil {
		return false, "", err
	}
	res, err := c.HTTP.Do(req)
	if err != nil {
		return false, "", err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return false, "", errors.New(res.Status)
	}
	var hits []json.RawMessage
	if err := json.NewDecoder(res.Body).Decode(&hits); err != nil {
		return false, "", err
	}
	if len(hits) == 0 {
		return false, "", nil
	}
	return true, string(hits[0]), nil
}
