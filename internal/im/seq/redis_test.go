package seq

import (
	"context"
	"testing"
)

type fakeRangeAllocator struct {
	next uint64
}

func (f *fakeRangeAllocator) AllocateRange(_ context.Context, _ string, size int, _ uint64) (uint64, uint64, error) {
	first := f.next
	f.next += uint64(size)
	return first, f.next - 1, nil
}

func TestNextSeqBatchWithDurableAllocatorIsMonotonicAcrossGenerators(t *testing.T) {
	alloc := &fakeRangeAllocator{next: 1}
	first := New(nil, nil)
	first.SetAllocator(alloc)
	second := New(nil, nil)
	second.SetAllocator(alloc)

	a, err := first.NextSeq(context.Background(), "grp_1")
	if err != nil {
		t.Fatal(err)
	}
	b, err := second.NextSeq(context.Background(), "grp_1")
	if err != nil {
		t.Fatal(err)
	}
	block, err := first.NextSeqBatch(context.Background(), "grp_1", 3)
	if err != nil {
		t.Fatal(err)
	}
	if a != 1 || b != 2 {
		t.Fatalf("seqs=%d,%d want 1,2", a, b)
	}
	if len(block) != 3 || block[0] != 3 || block[2] != 5 {
		t.Fatalf("block=%v want [3 4 5]", block)
	}
	if alloc.next != 6 {
		t.Fatalf("allocator next=%d want 6", alloc.next)
	}
}
