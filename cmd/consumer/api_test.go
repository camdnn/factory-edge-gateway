package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestResetBaselineEndpoint(t *testing.T) {
	s := openTestStore(t)
	c := Cycle{Machine: "OKUMA", Program: "HOB", Start: t0, End: t0.Add(205 * time.Second)}
	if err := s.SaveCycles(nil, []Cycle{c}, nil, nil); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		query string
		code  int
		body  string
	}{
		{"machine=OKUMA&program=HOB", http.StatusOK, `"reset":true`},
		{"machine=OKUMA&program=1E", http.StatusNotFound, "no Cycles or Baseline of 1E on OKUMA"},
		{"machine=Mazak&program=HOB", http.StatusNotFound, "no Cycles or Baseline of HOB on Mazak"},
		{"machine=OKUMA", http.StatusBadRequest, "machine and program"},
	} {
		w := httptest.NewRecorder()
		resetBaseline(s)(w, httptest.NewRequest("POST", "/api/baselines/reset?"+tc.query, nil))
		if w.Code != tc.code || !strings.Contains(w.Body.String(), tc.body) {
			t.Errorf("%s: %d %q, want %d containing %q", tc.query, w.Code, w.Body.String(), tc.code, tc.body)
		}
	}
}
