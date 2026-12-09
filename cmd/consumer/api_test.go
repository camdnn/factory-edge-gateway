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
	b := Baseline{Machine: "OKUMA", Program: "HOB", Time: 205 * time.Second, LearnedAt: c.End, LearnedFrom: 10}
	if err := s.SaveCycles(nil, []Cycle{c}, nil, []Baseline{b}); err != nil {
		t.Fatal(err)
	}
	// a browser marks every cross-site or rebound POST with Origin; the script, using curl, sends none
	w := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/api/baselines/reset?machine=OKUMA&program=HOB", nil)
	req.Header.Set("Origin", "http://evil.example")
	resetBaseline(s)(w, req)
	if w.Code != http.StatusForbidden {
		t.Errorf("from a web page: %d, want %d", w.Code, http.StatusForbidden)
	}
	if l, err := s.Learning(); err != nil || len(l["OKUMA"].Baselines) != 1 {
		t.Errorf("Baselines after a refused reset = %+v, %v; want HOB's kept", l["OKUMA"].Baselines, err)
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
