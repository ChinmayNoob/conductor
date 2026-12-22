package webhook

import (
	"net/http"
	"strings"
	"testing"
	"time"
)

func headers(kv ...string) http.Header {
	h := http.Header{}
	for i := 0; i < len(kv); i += 2 {
		h.Set(kv[i], kv[i+1])
	}
	return h
}

// The examples in GitHub's documentation and in the Standard Webhooks
// specification: signatures this package didn't make.
func TestVerifyPublishedExamples(t *testing.T) {
	gh := headers("X-Hub-Signature-256", "sha256=757107ea0eb2509fc211221cce984b8a37570b6d7586c22c46f4379c8b043e17")
	if err := Verify(GitHub, "It's a Secret to Everybody", gh, []byte("Hello, World!"), time.Now()); err != nil {
		t.Errorf("github: %v", err)
	}
	const secret, body = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw", `{"test": 2432232314}`
	at := time.Unix(1614265330, 0)
	for _, prefix := range []string{"webhook-", "svix-"} {
		h := headers(prefix+"id", "msg_p5jXN8AQM9LWM0D4loKWxJek", prefix+"timestamp", "1614265330",
			prefix+"signature", "v1,AAAA v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=")
		if err := Verify(Standard, secret, h, []byte(body), at); err != nil {
			t.Errorf("standard, %s headers: %v", prefix, err)
		}
	}
}

func TestVerifyRefuses(t *testing.T) {
	const body = `{"id":"evt_1","type":"invoice.paid"}`
	const secret, other = "c2VjcmV0c2VjcmV0c2VjcmV0", "b3RoZXJvdGhlcm90aGVyb3RoZXI="
	now := time.Now()
	for _, p := range []string{GitHub, Stripe, Standard} {
		h, err := Sign(p, secret, "id-1", "push", []byte(body), now)
		if err != nil {
			t.Fatal(err)
		}
		if err := Verify(p, secret, h, []byte(body), now); err != nil {
			t.Errorf("%s: a good signature: %v", p, err)
		}
		if err := Verify(p, other, h, []byte(body), now); err == nil {
			t.Errorf("%s: accepted another secret's signature", p)
		}
		if err := Verify(p, secret, h, []byte(strings.Replace(body, "paid", "void", 1)), now); err == nil {
			t.Errorf("%s: accepted a changed body", p)
		}
		if err := Verify(p, secret, http.Header{}, []byte(body), now); err == nil {
			t.Errorf("%s: accepted an unsigned request", p)
		}
		if p == GitHub {
			continue // signs no time
		}
		for _, skew := range []time.Duration{6 * time.Minute, -6 * time.Minute} {
			if err := Verify(p, secret, h, []byte(body), now.Add(skew)); err == nil {
				t.Errorf("%s: accepted a signature %v old", p, skew)
			}
		}
	}
	// The ID is signed too.
	h, _ := Sign(Standard, secret, "id-1", "", []byte(body), now)
	h.Set("webhook-id", "id-2")
	if err := Verify(Standard, secret, h, []byte(body), now); err == nil {
		t.Error("standard: accepted a changed ID")
	}
	if err := Verify("other", "x", h, nil, now); err == nil {
		t.Error("accepted an unknown provider")
	}
}

func TestRead(t *testing.T) {
	for name, c := range map[string]struct {
		provider string
		header   http.Header
		body     string
		id, typ  string
		err      string
	}{
		"github action": {GitHub, headers("X-GitHub-Delivery", "d1", "X-GitHub-Event", "pull_request"), `{"action":"opened"}`, "d1", "pull_request.opened", ""},
		"github push":   {GitHub, headers("X-GitHub-Delivery", "d1", "X-GitHub-Event", "push"), `{"ref":"refs/heads/main"}`, "d1", "push", ""},
		"github form":   {GitHub, headers("X-GitHub-Delivery", "d1", "Content-Type", "application/x-www-form-urlencoded"), `payload=x`, "", "", "content type"},
		"stripe":        {Stripe, headers(), `{"id":"evt_1","type":"invoice.paid"}`, "evt_1", "invoice.paid", ""},
		"standard":      {Standard, headers("webhook-id", "m1"), `{"type":"user.created"}`, "m1", "user.created", ""},
		"no type":       {Standard, headers("webhook-id", "m1"), `{}`, "m1", "", ""},
		"no ID":         {GitHub, headers("X-GitHub-Event", "push"), `{}`, "", "", "no ID"},
		"long ID":       {GitHub, headers("X-GitHub-Delivery", strings.Repeat("x", 300)), `{}`, "", "", "too long"},
		"NUL in ID":     {Stripe, headers(), `{"id":"a\u0000b","type":"x"}`, "", "", "plain text"},
		"a list":        {GitHub, headers("X-GitHub-Delivery", "d1"), `[1]`, "", "", "JSON object"},
		"null":          {GitHub, headers("X-GitHub-Delivery", "d1"), `null`, "", "", "JSON object"},
		"two objects":   {GitHub, headers("X-GitHub-Delivery", "d1"), `{} {}`, "", "", "one JSON object"},
	} {
		e, err := Read(c.provider, c.header, []byte(c.body))
		switch {
		case c.err != "":
			if err == nil || !strings.Contains(err.Error(), c.err) {
				t.Errorf("%s: error %v, want %q", name, err, c.err)
			}
		case err != nil:
			t.Errorf("%s: %v", name, err)
		case e.ID != c.id || e.Type != c.typ:
			t.Errorf("%s: %s %s, want %s %s", name, e.ID, e.Type, c.id, c.typ)
		}
	}
}

func TestFilter(t *testing.T) {
	e, err := Read(GitHub, headers("X-GitHub-Delivery", "d", "X-GitHub-Event", "pull_request"),
		[]byte(`{"action":"opened","number":7,"pull_request":{"draft":false,"base":{"ref":"main"}}}`))
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		f    Filter
		runs bool
	}{
		"everything":     {Filter{}, true},
		"exact":          {Filter{Events: []string{"push", "pull_request.opened"}}, true},
		"above":          {Filter{Events: []string{"pull_request"}}, true},
		"star":           {Filter{Events: []string{"pull_request.*"}}, true},
		"only a star":    {Filter{Events: []string{"*"}}, true},
		"another":        {Filter{Events: []string{"push"}}, false},
		"same beginning": {Filter{Events: []string{"pull"}}, false},
		"fields":         {Filter{Match: map[string]string{"pull_request.base.ref": "main", "pull_request.draft": "false", "number": "7"}}, true},
		"other value":    {Filter{Match: map[string]string{"pull_request.base.ref": "dev"}}, false},
		"no such field":  {Filter{Match: map[string]string{"pull_request.title": ""}}, false},
	} {
		if why := c.f.Ignore(GitHub, e); (why == "") != c.runs {
			t.Errorf("%s: %q", name, why)
		}
	}
	e.Type = "ping"
	if (Filter{}).Ignore(GitHub, e) == "" {
		t.Error("GitHub's ping starts a run")
	}
}

func TestSecrets(t *testing.T) {
	for _, p := range []string{GitHub, Standard} {
		s, err := GenerateSecret(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := CheckSecret(p, s); err != nil {
			t.Errorf("%s: %v", p, err)
		}
		if again, _ := GenerateSecret(p); again == s {
			t.Errorf("%s: the same secret twice", p)
		}
	}
	if _, err := GenerateSecret(Stripe); err == nil {
		t.Error("made a secret for Stripe")
	}
	if CheckSecret(GitHub, "short") == nil || CheckSecret(Standard, "whsec_not base64 at all!!") == nil {
		t.Error("accepted a bad secret")
	}
}
