package client

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
)

// A long history comes in pages. An entry that was committed late, behind the
// page it belongs to, isn't missed: the total gives it away.
func TestWorkflowHistoryReadsAllOfIt(t *testing.T) {
	const late = 7
	reads := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/workflows/w1/history" {
			t.Errorf("asked for %s", r.URL)
		}
		after, _ := strconv.Atoi(r.URL.Query().Get("after"))
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		if after == 0 {
			reads++
		}
		page := History{Recording: "full", Total: 2500}
		for seq := after + 1; seq <= 2500 && len(page.Entries) < limit; seq++ {
			if seq != late || reads > 1 {
				page.Entries = append(page.Entries, HistoryEntry{Seq: int64(seq)})
			}
		}
		_ = json.NewEncoder(w).Encode(page)
	}))
	defer srv.Close()

	h, err := New(srv.URL, "k").WorkflowHistory(context.Background(), "w1")
	if err != nil {
		t.Fatal(err)
	}
	if len(h.Entries) != 2500 || h.Entries[late-1].Seq != late || h.Recording != "full" || reads != 2 {
		t.Errorf("%s, %d entries after %d reads", h.Recording, len(h.Entries), reads)
	}
}
