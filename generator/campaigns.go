package main

import (
	"bytes"
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

// Campaign is one entry of campaigns.yaml (HANDOFF.md 7.2).
type Campaign struct {
	ID                int64 `yaml:"id"`
	CPCMicros         int64 `yaml:"cpc_micros"`
	DailyBudgetMicros int64 `yaml:"daily_budget_micros"`
	Weight            int   `yaml:"weight"`
}

func loadCampaigns(path string) ([]Campaign, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var doc struct {
		Campaigns []Campaign `yaml:"campaigns"`
	}
	dec := yaml.NewDecoder(bytes.NewReader(b))
	dec.KnownFields(true)
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if len(doc.Campaigns) == 0 {
		return nil, fmt.Errorf("%s: no campaigns", path)
	}
	seen := map[int64]bool{}
	for _, c := range doc.Campaigns {
		if c.ID <= 0 || c.CPCMicros <= 0 || c.DailyBudgetMicros < 0 || c.Weight <= 0 || seen[c.ID] {
			return nil, fmt.Errorf("%s: invalid campaign %+v", path, c)
		}
		seen[c.ID] = true
	}
	return doc.Campaigns, nil
}
