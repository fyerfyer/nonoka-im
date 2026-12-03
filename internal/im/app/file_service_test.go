package app

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"
)

type fileStoreStub struct{ files map[string]FileObject }

func (s *fileStoreStub) Put(_ context.Context, file FileObject) error {
	s.files[file.ID] = file
	return nil
}
func (s *fileStoreStub) Get(_ context.Context, fileID string) (FileObject, error) {
	return s.GetMeta(context.Background(), fileID)
}
func (s *fileStoreStub) GetMeta(_ context.Context, fileID string) (FileObject, error) {
	file, ok := s.files[fileID]
	if !ok {
		return FileObject{}, ErrFileNotFound
	}
	file.Data = nil
	return file, nil
}

type fileAuthorizerStub struct {
	shared map[string]string
	writes int
	err    error
}

func (a *fileAuthorizerStub) CanReadFile(context.Context, int64, string) error  { return nil }
func (a *fileAuthorizerStub) SetFileOwner(context.Context, string, int64) error { return nil }
func (a *fileAuthorizerStub) SetFileViewer(context.Context, string, int64, bool) error {
	return nil
}
func (a *fileAuthorizerStub) SetFileSharedTopic(_ context.Context, fileID, topic string, enabled bool) error {
	if a.err != nil {
		return a.err
	}
	a.writes++
	if a.shared == nil {
		a.shared = map[string]string{}
	}
	if enabled {
		a.shared[fileID] = topic
	} else {
		delete(a.shared, fileID)
	}
	return nil
}

type shareClaimStub struct {
	claimed   map[string]bool
	confirmed int
	released  int
}

func (s *shareClaimStub) ClaimShare(_ context.Context, fileID, topic string) (bool, error) {
	if s.claimed == nil {
		s.claimed = map[string]bool{}
	}
	key := fileID + "\x00" + topic
	if s.claimed[key] {
		return false, nil
	}
	s.claimed[key] = true
	return true, nil
}

func (s *shareClaimStub) ConfirmShare(_ context.Context, fileID, topic string) {
	s.confirmed++
	s.claimed[fileID+"\x00"+topic] = true
}

func (s *shareClaimStub) ReleaseShare(_ context.Context, fileID, topic string) {
	s.released++
	delete(s.claimed, fileID+"\x00"+topic)
}

func TestFileService_ValidateMediaRequiresOwner(t *testing.T) {
	store := &fileStoreStub{files: map[string]FileObject{
		"owner-file": {ID: "owner-file", OwnerID: 7},
	}}
	svc := &FileService{Store: store}
	content, _ := json.Marshal(map[string]string{"file_id": "owner-file"})
	if err := svc.ValidateMedia(context.Background(), 7, domain.MessageTypeImage, content); err != nil {
		t.Fatalf("owner media rejected: %v", err)
	}
	if err := svc.ValidateMedia(context.Background(), 8, domain.MessageTypeImage, content); !errors.Is(err, ErrInvalidMessageContent) {
		t.Fatalf("non-owner media error = %v, want ErrInvalidMessageContent", err)
	}
	missing, _ := json.Marshal(map[string]string{"file_id": "missing"})
	if err := svc.ValidateMedia(context.Background(), 7, domain.MessageTypeFile, missing); !errors.Is(err, ErrInvalidMessageContent) {
		t.Fatalf("missing media error = %v, want ErrInvalidMessageContent", err)
	}
}

func TestFileService_ShareToTopicRequiresOwnership(t *testing.T) {
	store := &fileStoreStub{files: map[string]FileObject{
		"owner-file": {ID: "owner-file", OwnerID: 7},
	}}
	authz := &fileAuthorizerStub{}
	svc := &FileService{Store: store, Authorizer: authz}

	content, _ := json.Marshal(map[string]string{"file_id": "owner-file", "url": "/v1/files/owner-file"})
	svc.ShareToTopic(context.Background(), 8, domain.MessageTypeImage, content, "grp_team")
	if _, ok := authz.shared["owner-file"]; ok {
		t.Fatal("non-owner was able to share a file into a topic")
	}

	svc.ShareToTopic(context.Background(), 7, domain.MessageTypeImage, content, "grp_team")
	if got := authz.shared["owner-file"]; got != "grp_team" {
		t.Fatalf("owner share topic = %q, want grp_team", got)
	}
}

func TestFileService_ShareToTopicDeduplicatesRepeatedSends(t *testing.T) {
	store := &fileStoreStub{files: map[string]FileObject{
		"owner-file": {ID: "owner-file", OwnerID: 7},
	}}
	authz := &fileAuthorizerStub{}
	claims := &shareClaimStub{}
	svc := &FileService{Store: store, Authorizer: authz, ShareClaims: claims}
	content, _ := json.Marshal(map[string]string{"file_id": "owner-file"})

	for i := 0; i < 3; i++ {
		svc.ShareToTopic(context.Background(), 7, domain.MessageTypeImage, content, "grp_team")
	}
	if authz.writes != 1 {
		t.Fatalf("share writes = %d, want 1 for repeated sends", authz.writes)
	}
	if got := authz.shared["owner-file"]; got != "grp_team" {
		t.Fatalf("owner share topic = %q, want grp_team", got)
	}

	// A different topic is a different authorization grant.
	svc.ShareToTopic(context.Background(), 7, domain.MessageTypeImage, content, "p2p_7_8")
	if authz.writes != 2 {
		t.Fatalf("share writes = %d, want 2 after another topic", authz.writes)
	}
	if claims.confirmed != 2 {
		t.Fatalf("confirmed claims = %d, want 2", claims.confirmed)
	}
}

func TestFileService_ShareToTopicReleasesClaimWhenAuthzFails(t *testing.T) {
	store := &fileStoreStub{files: map[string]FileObject{
		"owner-file": {ID: "owner-file", OwnerID: 7},
	}}
	authz := &fileAuthorizerStub{err: errors.New("openfga unavailable")}
	claims := &shareClaimStub{}
	svc := &FileService{Store: store, Authorizer: authz, ShareClaims: claims}
	content, _ := json.Marshal(map[string]string{"file_id": "owner-file"})

	svc.ShareToTopic(context.Background(), 7, domain.MessageTypeImage, content, "grp_team")
	if claims.released != 1 {
		t.Fatalf("released claims = %d, want 1", claims.released)
	}
	authz.err = nil
	svc.ShareToTopic(context.Background(), 7, domain.MessageTypeImage, content, "grp_team")
	if authz.writes != 1 {
		t.Fatalf("share writes = %d, want retry after release", authz.writes)
	}
}
