package main

import "testing"

func TestSelectShardTokensUsesOriginalPoolIndex(t *testing.T) {
	pool := make([]tokenRecord, 10)
	for i := range pool {
		pool[i] = tokenRecord{userID: int64(i + 1), token: "token", index: i}
	}

	got := selectShardTokens(pool, len(pool), 2, 4)
	if len(got) != 2 {
		t.Fatalf("selected %d tokens, want 2", len(got))
	}
	if got[0].index != 2 || got[1].index != 6 {
		t.Fatalf("original indexes = %d,%d, want 2,6", got[0].index, got[1].index)
	}

	limited := selectShardTokens(pool, 6, 2, 4)
	if len(limited) != 1 || limited[0].index != 2 {
		t.Fatalf("limited selection = %+v, want only original index 2", limited)
	}
}
