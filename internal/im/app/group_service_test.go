package app

import (
	"context"
	"errors"
	"testing"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"
)

type groupRepoStub struct {
	GroupRepository
	group   *domain.Group
	deleted string
}

func (s *groupRepoStub) CreateGroup(context.Context, string, int64, []int64) (*domain.Group, error) {
	if s.group == nil {
		s.group = &domain.Group{GroupID: "g1", Topic: "grp_g1", Name: "team", OwnerID: 7}
	}
	return s.group, nil
}

func (s *groupRepoStub) DeleteGroup(_ context.Context, groupID string) error {
	s.deleted = groupID
	return nil
}

func (s *groupRepoStub) GetGroup(context.Context, string) (*domain.Group, error) {
	if s.group == nil {
		return nil, errors.New("not found")
	}
	return s.group, nil
}

func (s *groupRepoStub) AddMember(context.Context, string, int64) error    { return nil }
func (s *groupRepoStub) RemoveMember(context.Context, string, int64) error { return nil }

type invalidatorStub struct {
	called  bool
	groupID string
}

func (s *invalidatorStub) InvalidateGroupMembers(_ context.Context, groupID string) error {
	s.called = true
	s.groupID = groupID
	return nil
}

type batchAuthzStub struct {
	GroupAuthorizer
	err     error
	called  bool
	members []int64
	groupID string
	topic   string
	ownerID int64
}

func (s *batchAuthzStub) SetGroupAccess(_ context.Context, groupID, topic string, ownerID int64, memberIDs []int64) error {
	s.called = true
	s.groupID, s.topic, s.ownerID, s.members = groupID, topic, ownerID, append([]int64(nil), memberIDs...)
	return s.err
}

func (s *batchAuthzStub) CanManageGroup(context.Context, int64, string) error {
	return s.err
}

func (s *batchAuthzStub) SetGroupMember(context.Context, string, int64, bool) error {
	return s.err
}

func TestGroupCreateUsesBatchAuthorization(t *testing.T) {
	repo := &groupRepoStub{}
	authz := &batchAuthzStub{}
	svc := &GroupService{Repo: repo, Authorizer: authz}
	group, err := svc.Create(context.Background(), 7, "team", []int64{8, 9})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if group == nil || !authz.called {
		t.Fatalf("batch authorization was not used: %+v", authz)
	}
	if authz.groupID != "g1" || authz.topic != "grp_g1" || authz.ownerID != 7 || len(authz.members) != 2 {
		t.Fatalf("unexpected batch write: %+v", authz)
	}
}

func TestGroupCreateRollsBackWhenAuthorizationFails(t *testing.T) {
	repo := &groupRepoStub{}
	authz := &batchAuthzStub{err: errors.New("openfga unavailable")}
	svc := &GroupService{Repo: repo, Authorizer: authz}
	if _, err := svc.Create(context.Background(), 7, "team", []int64{8}); err == nil {
		t.Fatal("expected create failure")
	}
	if repo.deleted != "g1" {
		t.Fatalf("group was not rolled back: deleted=%q", repo.deleted)
	}
}

func TestGroupAddMemberRequiresManagerAndInvalidatesCache(t *testing.T) {
	repo := &groupRepoStub{group: &domain.Group{GroupID: "g1", Topic: "grp_g1", Name: "team", OwnerID: 7}}
	denied := &GroupService{Repo: repo, Authorizer: &batchAuthzStub{err: errors.New("denied")}}
	if err := denied.AddMember(context.Background(), 9, "g1", 8); !errors.Is(err, ErrGroupForbidden) {
		t.Fatalf("non-owner add = %v, want ErrGroupForbidden", err)
	}

	invalidator := &invalidatorStub{}
	svc := &GroupService{Repo: repo, Authorizer: &batchAuthzStub{}, Invalidator: invalidator}
	if err := svc.AddMember(context.Background(), 7, "g1", 8); err != nil {
		t.Fatalf("owner add: %v", err)
	}
	if !invalidator.called || invalidator.groupID != "g1" {
		t.Fatalf("cache invalidation not called: %+v", invalidator)
	}
}

func TestGroupRemoveMemberInvalidatesCache(t *testing.T) {
	repo := &groupRepoStub{group: &domain.Group{GroupID: "g1", Topic: "grp_g1", Name: "team", OwnerID: 7}}
	invalidator := &invalidatorStub{}
	svc := &GroupService{Repo: repo, Authorizer: &batchAuthzStub{}, Invalidator: invalidator}
	if err := svc.RemoveMember(context.Background(), 7, "g1", 8); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if !invalidator.called || invalidator.groupID != "g1" {
		t.Fatalf("cache invalidation not called: %+v", invalidator)
	}
}

type orderedGroupRepo struct {
	GroupRepository
	group     *domain.Group
	events    *[]string
	removeErr error
	member    bool
	memberErr error
}

func (r *orderedGroupRepo) GetGroup(context.Context, string) (*domain.Group, error) {
	return r.group, nil
}

func (r *orderedGroupRepo) RemoveMember(context.Context, string, int64) error {
	if r.removeErr != nil {
		*r.events = append(*r.events, "pg:remove:failed")
		return r.removeErr
	}
	*r.events = append(*r.events, "pg:remove")
	return nil
}

func (r *orderedGroupRepo) IsGroupMember(context.Context, string, int64) (bool, error) {
	return r.member, r.memberErr
}

type unavailableGroupAuthz struct{ GroupAuthorizer }

func (unavailableGroupAuthz) CanAccessTopic(context.Context, int64, string) error {
	return errors.New("openfga unavailable")
}
func (unavailableGroupAuthz) IsDenied(error) bool { return false }

type orderedAuthz struct {
	GroupAuthorizer
	events     *[]string
	revokeErr  error
	denyAccess bool
}

func (a *orderedAuthz) CanManageGroup(context.Context, int64, string) error { return nil }

func (a *orderedAuthz) CanAccessTopic(context.Context, int64, string) error {
	if a.denyAccess {
		return errors.New("denied")
	}
	return nil
}

func (a *orderedAuthz) SetGroupMember(_ context.Context, _ string, _ int64, enabled bool) error {
	if !enabled {
		*a.events = append(*a.events, "fga:revoke")
	}
	return a.revokeErr
}

type orderedInvalidator struct {
	events    *[]string
	failFirst int
	calls     int
	err       error
}

func (i *orderedInvalidator) InvalidateGroupMembers(context.Context, string) error {
	*i.events = append(*i.events, "cache:invalidate")
	i.calls++
	if i.calls <= i.failFirst {
		return i.err
	}
	return nil
}

func TestGroupRemoveMemberPersistsBeforeCacheAndACL(t *testing.T) {
	events := []string{}
	repo := &orderedGroupRepo{
		group:  &domain.Group{GroupID: "g1", Topic: "grp_g1", OwnerID: 7},
		events: &events,
	}
	authz := &orderedAuthz{events: &events}
	invalidator := &orderedInvalidator{events: &events}
	svc := &GroupService{Repo: repo, Authorizer: authz, Invalidator: invalidator}

	if err := svc.RemoveMember(context.Background(), 7, "g1", 8); err != nil {
		t.Fatalf("remove: %v", err)
	}
	want := []string{"pg:remove", "cache:invalidate", "fga:revoke"}
	if len(events) != len(want) {
		t.Fatalf("events=%v want %v", events, want)
	}
	for i := range want {
		if events[i] != want[i] {
			t.Fatalf("events=%v want %v", events, want)
		}
	}
}

func TestGroupRemoveMemberStopsWhenPersistenceFails(t *testing.T) {
	events := []string{}
	repo := &orderedGroupRepo{
		group:     &domain.Group{GroupID: "g1", Topic: "grp_g1", OwnerID: 7},
		events:    &events,
		removeErr: errors.New("postgres unavailable"),
	}
	authz := &orderedAuthz{events: &events}
	invalidator := &orderedInvalidator{events: &events}
	svc := &GroupService{Repo: repo, Authorizer: authz, Invalidator: invalidator}

	if err := svc.RemoveMember(context.Background(), 7, "g1", 8); err == nil {
		t.Fatal("expected persistence failure")
	}
	if len(events) != 1 || events[0] != "pg:remove:failed" {
		t.Fatalf("events=%v want only the failed PostgreSQL removal", events)
	}
}

func TestGroupRemoveMemberRetriesCacheInvalidation(t *testing.T) {
	events := []string{}
	repo := &orderedGroupRepo{
		group:  &domain.Group{GroupID: "g1", Topic: "grp_g1", OwnerID: 7},
		events: &events,
	}
	authz := &orderedAuthz{events: &events}
	invalidator := &orderedInvalidator{events: &events, failFirst: 1, err: errors.New("redis timeout")}
	svc := &GroupService{Repo: repo, Authorizer: authz, Invalidator: invalidator}

	if err := svc.RemoveMember(context.Background(), 7, "g1", 8); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if invalidator.calls != 2 {
		t.Fatalf("cache invalidations=%d want 2", invalidator.calls)
	}
	if events[len(events)-1] != "fga:revoke" {
		t.Fatalf("ACL revoke did not run after cache retry: %v", events)
	}
}

func TestGroupRemoveMemberReportsAuthzFailureAfterMembershipGone(t *testing.T) {
	events := []string{}
	repo := &orderedGroupRepo{
		group:  &domain.Group{GroupID: "g1", Topic: "grp_g1", OwnerID: 7},
		events: &events,
	}
	authz := &orderedAuthz{events: &events, revokeErr: errors.New("openfga unavailable")}
	svc := &GroupService{Repo: repo, Authorizer: authz, Invalidator: &orderedInvalidator{events: &events}}

	err := svc.RemoveMember(context.Background(), 7, "g1", 8)
	if err == nil {
		t.Fatal("expected the failed ACL revoke to be reported")
	}
	if events[0] != "pg:remove" {
		t.Fatalf("events=%v want PostgreSQL removal first", events)
	}
	if countEvent(events, "cache:invalidate") != 1 {
		t.Fatalf("cache was not invalidated exactly once: %v", events)
	}
	if countEvent(events, "fga:revoke") != groupMutationAttempts {
		t.Fatalf("ACL revoke retries=%d want %d: %v", countEvent(events, "fga:revoke"), groupMutationAttempts, events)
	}
}

func TestGroupRemoveMemberRejectsOwnerLeave(t *testing.T) {
	events := []string{}
	repo := &orderedGroupRepo{
		group:  &domain.Group{GroupID: "g1", Topic: "grp_g1", OwnerID: 7},
		events: &events,
	}
	svc := &GroupService{Repo: repo, Authorizer: &orderedAuthz{events: &events}, Invalidator: &orderedInvalidator{events: &events}}

	if err := svc.RemoveMember(context.Background(), 7, "g1", 7); !errors.Is(err, ErrGroupOwnerCannotLeave) {
		t.Fatalf("owner leave error = %v, want ErrGroupOwnerCannotLeave", err)
	}
	if len(events) != 0 {
		t.Fatalf("owner leave mutated state: %v", events)
	}
}

func TestGroupRequireMemberDistinguishesOutageFromDenial(t *testing.T) {
	group := &domain.Group{GroupID: "g1", Topic: "grp_g1", OwnerID: 7}
	repo := &orderedGroupRepo{group: group, events: new([]string), member: true}
	svc := &GroupService{Repo: repo, Authorizer: unavailableGroupAuthz{}, MemberChecker: repo}
	if err := svc.requireMember(context.Background(), 8, group); !errors.Is(err, ErrAuthzUnavailable) {
		t.Fatalf("authz outage error = %v, want ErrAuthzUnavailable", err)
	}

	svc.Authorizer = &orderedAuthz{events: new([]string)}
	repo.memberErr = errors.New("postgres unavailable")
	if err := svc.requireMember(context.Background(), 8, group); !errors.Is(err, ErrAuthzUnavailable) {
		t.Fatalf("membership outage error = %v, want ErrAuthzUnavailable", err)
	}
}

func TestGroupRequireMemberUsesDurableFallback(t *testing.T) {
	group := &domain.Group{GroupID: "g1", Topic: "grp_g1", OwnerID: 7}
	repo := &orderedGroupRepo{group: group, events: new([]string), member: false}
	svc := &GroupService{
		Repo: repo, Authorizer: &orderedAuthz{events: new([]string)},
		MemberChecker: repo,
	}
	if err := svc.requireMember(context.Background(), 8, group); !errors.Is(err, ErrGroupForbidden) {
		t.Fatalf("removed member passed the ACL fallback: %v", err)
	}

	repo.member = true
	if err := svc.requireMember(context.Background(), 8, group); err != nil {
		t.Fatalf("durable member rejected: %v", err)
	}
}

func countEvent(events []string, want string) int {
	count := 0
	for _, event := range events {
		if event == want {
			count++
		}
	}
	return count
}
