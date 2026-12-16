package main

import "testing"

func TestValidateShardCount(t *testing.T) {
	cases := []struct {
		shardCount int
		wantErr    bool
	}{
		{0, true},
		{-1, true},
		{11, true},
		{1, false},
		{10, false},
		{5, false},
	}
	for _, c := range cases {
		err := validateShardCount(c.shardCount)
		if c.wantErr && err == nil {
			t.Errorf("shard-count=%d: want error, got none", c.shardCount)
		}
		if !c.wantErr && err != nil {
			t.Errorf("shard-count=%d: unexpected error: %v", c.shardCount, err)
		}
	}
}
