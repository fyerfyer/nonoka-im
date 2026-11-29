package mongostore

import (
	"reflect"
	"testing"

	"github.com/go-kratos/kratos/v2/log"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestSearchIndexPlan(t *testing.T) {
	if got := searchIndexPlan(false); got != nil {
		t.Fatalf("searchIndexPlan(false) = %+v, want nil", got)
	}

	want := map[string]searchIndexSpec{
		"messages_topic_time": {
			collection: CollectionMessages,
			name:       "messages_topic_time",
			keys:       bson.D{{Key: "topic", Value: 1}, {Key: "timestamp", Value: -1}},
		},
		"inbox_topic_time": {
			collection: CollectionInboxes,
			name:       "inbox_topic_time",
			keys:       bson.D{{Key: "topic", Value: 1}, {Key: "timestamp", Value: -1}},
		},
	}

	plan := searchIndexPlan(true)
	if len(plan) != len(want) {
		t.Fatalf("searchIndexPlan(true) returned %d indexes, want %d: %+v", len(plan), len(want), plan)
	}
	for _, spec := range plan {
		expected, ok := want[spec.name]
		if !ok {
			t.Fatalf("unexpected search index %q", spec.name)
		}
		if spec.collection != expected.collection {
			t.Errorf("%s collection = %q, want %q", spec.name, spec.collection, expected.collection)
		}
		if !reflect.DeepEqual(spec.keys, expected.keys) {
			t.Errorf("%s keys = %v, want %v", spec.name, spec.keys, expected.keys)
		}
	}
}

func TestStoreSearchIndexesToggle(t *testing.T) {
	store := NewStore(nil, log.DefaultLogger)
	if !store.searchIndexes {
		t.Fatal("NewStore should default search index creation to enabled")
	}
	if len(searchIndexPlan(store.searchIndexes)) != 2 {
		t.Fatalf("default plan = %+v, want both search indexes", searchIndexPlan(store.searchIndexes))
	}

	store.SetSearchIndexes(false)
	if store.searchIndexes {
		t.Fatal("SetSearchIndexes(false) did not disable search index creation")
	}
	if got := searchIndexPlan(store.searchIndexes); len(got) != 0 {
		t.Fatalf("disabled plan = %+v, want none", got)
	}
}
