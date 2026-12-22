// Package webhook checks that events come from the service they claim to
// come from, reads what they are, and decides which ones matter.
package webhook

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ChinmayNoob/conductor/pkg/workflow"
)

// Providers: how the sender signs its events.
const (
	GitHub = "github"
	Stripe = "stripe"
	// Standard is https://www.standardwebhooks.com, which many services
	// follow, and which is easy to follow in your own.
	Standard = "standard"
)

// tolerance is how old a signed timestamp may be: an event someone recorded
// can't be sent again later. (GitHub signs no timestamp.)
const tolerance = 5 * time.Minute

const (
	minSecret   = 16
	maxHeader   = 200
	whsecPrefix = "whsec_"
)

// ValidProvider reports whether p is a known provider.
func ValidProvider(p string) bool { return p == GitHub || p == Stripe || p == Standard }

// GenerateSecret returns a new random secret to give to the sender. Stripe
// makes its own.
func GenerateSecret(provider string) (string, error) {
	b := make([]byte, 32)
	_, _ = rand.Read(b) // never fails; see crypto/rand docs
	switch provider {
	case GitHub:
		return hex.EncodeToString(b), nil
	case Standard:
		return whsecPrefix + base64.StdEncoding.EncodeToString(b), nil
	}
	return "", errors.New("a secret is required: Stripe shows it when you add the endpoint there (whsec_...)")
}

// CheckSecret reports what is wrong with a secret, if anything.
func CheckSecret(provider, secret string) error {
	if len(secret) < minSecret {
		return fmt.Errorf("the secret is too short to protect anything: use at least %d characters", minSecret)
	}
	if provider == Standard {
		if _, err := key(provider, secret); err != nil {
			return err
		}
	}
	return nil
}

func key(provider, secret string) ([]byte, error) {
	if provider != Standard {
		return []byte(secret), nil
	}
	b, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, whsecPrefix))
	if err != nil {
		return nil, errors.New("the secret must be base64, with or without whsec_ before it")
	}
	return b, nil
}

func sign(key []byte, parts ...string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(strings.Join(parts, ".")))
	return mac.Sum(nil)
}

// Verify checks that whoever sent the request knows the secret and signed
// this body, recently. The error is for the sender to read.
func Verify(provider, secret string, h http.Header, body []byte, now time.Time) error {
	k, err := key(provider, secret)
	if err != nil {
		return err
	}
	switch provider {
	case GitHub:
		sig, ok := strings.CutPrefix(h.Get("X-Hub-Signature-256"), "sha256=")
		if !ok {
			return errors.New("the X-Hub-Signature-256 header is missing: set the webhook's secret on GitHub")
		}
		return anyMatch([]string{sig}, hex.DecodeString, sign(k, string(body)))

	case Stripe:
		var at string
		var sigs []string
		for _, part := range strings.Split(h.Get("Stripe-Signature"), ",") {
			switch name, v, _ := strings.Cut(strings.TrimSpace(part), "="); name {
			case "t":
				at = v
			case "v1":
				sigs = append(sigs, v)
			}
		}
		if at == "" || len(sigs) == 0 {
			return errors.New("the Stripe-Signature header is missing or incomplete")
		}
		if err := recent(at, now); err != nil {
			return err
		}
		return anyMatch(sigs, hex.DecodeString, sign(k, at, string(body)))

	case Standard:
		id, at := standardHeader(h, "id"), standardHeader(h, "timestamp")
		var sigs []string
		for _, part := range strings.Fields(standardHeader(h, "signature")) {
			if s, ok := strings.CutPrefix(part, "v1,"); ok {
				sigs = append(sigs, s)
			}
		}
		if id == "" || at == "" || len(sigs) == 0 {
			return errors.New("the webhook-id, webhook-timestamp and webhook-signature headers are required")
		}
		if err := recent(at, now); err != nil {
			return err
		}
		return anyMatch(sigs, base64.StdEncoding.DecodeString, sign(k, id, at, string(body)))
	}
	return fmt.Errorf("unknown provider %q", provider)
}

// standardHeader reads a header of the Standard Webhooks specification, or
// the one it had when Svix introduced it, which some services still send.
func standardHeader(h http.Header, name string) string {
	if v := h.Get("webhook-" + name); v != "" {
		return v
	}
	return h.Get("svix-" + name)
}

// anyMatch reports whether one of the signatures is the right one. A sender
// signs with two secrets while it replaces one.
func anyMatch(sigs []string, decode func(string) ([]byte, error), want []byte) error {
	for _, s := range sigs {
		if got, err := decode(s); err == nil && hmac.Equal(got, want) {
			return nil
		}
	}
	return errors.New("the signature doesn't match: check that both sides have the same secret")
}

func recent(timestamp string, now time.Time) error {
	sec, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil {
		return errors.New("the signature's timestamp is not a number")
	}
	if d := now.Sub(time.Unix(sec, 0)); d > tolerance || d < -tolerance {
		return errors.New("the signature is too old, or from the future: check the clocks")
	}
	return nil
}

// Read makes an event of a verified request.
func Read(provider string, h http.Header, body []byte) (*workflow.Event, error) {
	if strings.HasPrefix(h.Get("Content-Type"), "application/x-www-form-urlencoded") {
		return nil, errors.New("the payload must be JSON: set the content type to application/json at the sender")
	}
	e, err := workflow.NewEvent("", "", body)
	if err != nil {
		return nil, err
	}
	switch provider {
	case GitHub:
		e.ID, e.Type = h.Get("X-GitHub-Delivery"), h.Get("X-GitHub-Event")
		// GitHub says "pull_request" in a header and "opened" in the payload.
		if action, ok := e.Field("action"); ok && action != "" {
			e.Type += "." + action
		}
	case Stripe:
		e.ID, _ = e.Field("id")
		e.Type, _ = e.Field("type")
	case Standard:
		e.ID = standardHeader(h, "id")
		e.Type, _ = e.Field("type")
	}
	if e.ID == "" {
		return nil, errors.New("the event has no ID, so a repeated delivery couldn't be told apart")
	}
	if !storable(e.ID) || !storable(e.Type) {
		return nil, errors.New("the event's ID or type is not plain text")
	}
	if len(e.ID) > maxHeader || len(e.Type) > maxHeader {
		return nil, errors.New("the event's ID or type is too long")
	}
	return e, nil
}

// storable reports whether Postgres takes s as text.
func storable(s string) bool { return utf8.ValidString(s) && !strings.ContainsRune(s, 0) }

// Filter chooses events.
type Filter struct {
	Events []string          // types; none means all
	Match  map[string]string // payload field to the value it must have
}

// Ignore says why an event doesn't start a run, or "" if it does. A type
// includes those below it: pull_request takes in pull_request.opened, and so
// does pull_request.*.
func (f Filter) Ignore(provider string, e *workflow.Event) string {
	if provider == GitHub && e.Type == "ping" {
		return "GitHub's test event"
	}
	wanted := len(f.Events) == 0
	for _, p := range f.Events {
		p = strings.TrimSuffix(strings.TrimSuffix(p, "*"), ".")
		if p == "" || e.Type == p || strings.HasPrefix(e.Type, p+".") {
			wanted = true
			break
		}
	}
	if !wanted {
		return "not one of the events it waits for"
	}
	for path, want := range f.Match {
		got, ok := e.Field(path)
		if !ok {
			return "the payload has no " + path
		}
		if got != want {
			return fmt.Sprintf("%s is not %q", path, want)
		}
	}
	return ""
}

// Sign returns the headers a provider would send with body, to test a
// webhook. For Stripe the ID and type are part of the body.
func Sign(provider, secret, id, event string, body []byte, now time.Time) (http.Header, error) {
	k, err := key(provider, secret)
	if err != nil {
		return nil, err
	}
	at := strconv.FormatInt(now.Unix(), 10)
	h := http.Header{"Content-Type": {"application/json"}}
	switch provider {
	case GitHub:
		event, _, _ = strings.Cut(event, ".") // the action is in the payload
		h.Set("X-GitHub-Event", event)
		h.Set("X-GitHub-Delivery", id)
		h.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(sign(k, string(body))))
	case Stripe:
		h.Set("Stripe-Signature", "t="+at+",v1="+hex.EncodeToString(sign(k, at, string(body))))
	case Standard:
		h.Set("webhook-id", id)
		h.Set("webhook-timestamp", at)
		h.Set("webhook-signature", "v1,"+base64.StdEncoding.EncodeToString(sign(k, id, at, string(body))))
	default:
		return nil, fmt.Errorf("unknown provider %q", provider)
	}
	return h, nil
}

// SetField sets a top-level field of a JSON object, for test events.
func SetField(body []byte, name, value string) ([]byte, error) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, err
	}
	if m == nil {
		m = make(map[string]json.RawMessage)
	}
	v, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	m[name] = v
	return json.Marshal(m)
}
