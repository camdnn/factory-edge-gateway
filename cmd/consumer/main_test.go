package main

import (
	"slices"
	"testing"
)

func TestList(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want []string
	}{
		{"mtconnect.observations,sim.observations", []string{"mtconnect.observations", "sim.observations"}},
		{" OKUMA , ,Mazak", []string{"OKUMA", "Mazak"}},
		{"", nil},
	} {
		if got := list(tc.in); !slices.Equal(got, tc.want) {
			t.Errorf("list(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}
