package gateway

import (
	"testing"
	"time"
)

func TestClaimDeliveryReceiptDeduplicatesByTopicAndSeq(t *testing.T) {
	h := &Handler{receiptDedup: make(map[string]time.Time)}

	if !h.claimDeliveryReceipt("grp_1", 10) {
		t.Fatal("first claim should win")
	}
	if h.claimDeliveryReceipt("grp_1", 10) {
		t.Fatal("duplicate claim should be suppressed")
	}
	if !h.claimDeliveryReceipt("grp_1", 11) {
		t.Fatal("a new seq should be claimable")
	}
	if !h.claimDeliveryReceipt("grp_2", 10) {
		t.Fatal("a different topic should be claimable")
	}

	// Expired entries must not suppress a later delivery receipt.
	h.receiptDedupMu.Lock()
	h.receiptDedup["grp_1\x0012"] = time.Now().Add(-time.Second)
	h.receiptDedupMu.Unlock()
	if !h.claimDeliveryReceipt("grp_1", 12) {
		t.Fatal("expired entry should be reclaimable")
	}
}

func TestClaimDeliveryReceiptBoundedMap(t *testing.T) {
	h := &Handler{receiptDedup: make(map[string]time.Time)}
	for i := uint64(1); i <= 12001; i++ {
		h.claimDeliveryReceipt("grp_hot", i)
	}
	h.receiptDedupMu.Lock()
	size := len(h.receiptDedup)
	h.receiptDedupMu.Unlock()
	if size > 20000 {
		t.Fatalf("dedup map grew to %d entries", size)
	}
}
