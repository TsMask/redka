package server

import (
	"testing"

	"github.com/tsmask/redka/server/internal/redis"
)

func TestInfoCommandStats(t *testing.T) {
	snap := redis.RuntimeSnapshot{CommandStats: []redis.CommandStats{
		{Name: "config|get", Calls: 2, Usec: 69},
		{Name: "get", Calls: 0, Usec: 0, RejectedCalls: 1, FailedCalls: 2},
	}}

	got := Info{}.infoCommandStats(snap)
	want := "# Commandstats\r\n" +
		"cmdstat_config|get:calls=2,usec=69,usec_per_call=34.50,rejected_calls=0,failed_calls=0\r\n" +
		"cmdstat_get:calls=0,usec=0,usec_per_call=0.00,rejected_calls=1,failed_calls=2"
	if got != want {
		t.Fatalf("infoCommandStats() =\n%s\nwant:\n%s", got, want)
	}
}

func TestInfoSectionsIncludeCommandStats(t *testing.T) {
	for _, section := range infoAllSections() {
		if section == "commandstats" {
			return
		}
	}
	t.Fatal("infoAllSections() does not include commandstats")
}

func TestInfoDefaultSectionsExcludeCommandStats(t *testing.T) {
	for _, section := range infoDefaultSections() {
		if section == "commandstats" {
			t.Fatal("infoDefaultSections() includes commandstats")
		}
	}
}

func TestNormalizeInfoSectionsCommandStats(t *testing.T) {
	got := normalizeInfoSections([]string{" CommandStats "})
	if len(got) != 1 || got[0] != "commandstats" {
		t.Fatalf("normalizeInfoSections() = %#v, want [commandstats]", got)
	}
}
