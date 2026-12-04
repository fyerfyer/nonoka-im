package app

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"

	"github.com/go-kratos/kratos/v2/log"
)

const (
	// Membership mutation side effects use a detached context: a canceled
	// HTTP/gRPC request must not leave every msgworker on a stale Redis member
	// set or leave OpenFGA denying/allowing the wrong user.
	groupMutationTimeout  = 5 * time.Second
	groupMutationAttempts = 3
	groupMutationBackoff  = 25 * time.Millisecond
)

// GroupService provides group conversation usecases.
type GroupService struct {
	Repo        GroupRepository
	Authorizer  GroupAuthorizer
	Invalidator GroupMemberCacheInvalidator
	// MemberChecker is the durable membership fallback used after an authz
	// allow. It closes the window where OpenFGA still allows a removed member
	// because the revoke write failed.
	MemberChecker GroupMembershipChecker
}

// retryGroupMutation runs one idempotent membership side effect against a
// detached context. Retries absorb transient Redis/OpenFGA failures without
// blocking the request forever. The returned error is the last failure.
func retryGroupMutation(ctx context.Context, groupID string, operation func(context.Context) error) error {
	mutationCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), groupMutationTimeout)
	defer cancel()
	var err error
	for attempt := 0; attempt < groupMutationAttempts; attempt++ {
		if err = operation(mutationCtx); err == nil {
			return nil
		}
		if attempt == groupMutationAttempts-1 {
			break
		}
		select {
		case <-mutationCtx.Done():
			return err
		case <-time.After(groupMutationBackoff << attempt):
		}
	}
	log.NewHelper(log.DefaultLogger).Warnf("group membership side effect failed: group=%s err=%v", groupID, err)
	return err
}

func (s *GroupService) invalidateMembers(ctx context.Context, groupID string) error {
	if s.Invalidator == nil {
		return nil
	}
	return retryGroupMutation(ctx, groupID, func(mutationCtx context.Context) error {
		return s.Invalidator.InvalidateGroupMembers(mutationCtx, groupID)
	})
}

// revokeMemberAccess removes the OpenFGA member tuple. Deleting it twice is
// idempotent, so a retry after a timeout is safe.
func (s *GroupService) revokeMemberAccess(ctx context.Context, groupID string, memberID int64) error {
	if s.Authorizer == nil {
		return nil
	}
	return retryGroupMutation(ctx, groupID, func(mutationCtx context.Context) error {
		return s.Authorizer.SetGroupMember(mutationCtx, groupID, memberID, false)
	})
}

func (s *GroupService) Create(ctx context.Context, userID int64, name string, memberIDs []int64) (*domain.Group, error) {
	if userID <= 0 {
		return nil, ErrAuthRequired
	}
	name = strings.TrimSpace(name)
	if name == "" {
		return nil, ErrInvalidGroupName
	}
	group, err := s.Repo.CreateGroup(ctx, name, userID, memberIDs)
	if err != nil {
		return nil, err
	}
	if s.Authorizer != nil {
		aclErr := s.writeGroupAccess(ctx, group, userID, memberIDs)
		if aclErr != nil {
			// The request context may already be canceled (the HTTP/gRPC
			// deadline is easy to hit for large groups). Compensate with a
			// detached context so a group with no ACL is not left behind.
			rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			if rbErr := s.Repo.DeleteGroup(rollbackCtx, group.GroupID); rbErr != nil {
				// Nothing else can be done here; surface the original ACL
				// failure but include the rollback failure for operators.
				cancel()
				return nil, &groupCreateError{cause: aclErr, rollback: rbErr}
			}
			cancel()
			return nil, aclErr
		}
	}
	return group, nil
}

// groupAccessWriter is implemented by authorizers that can write all group
// tuples in one request. It is optional so custom authorizers keep the
// per-tuple interface.
type groupAccessWriter interface {
	SetGroupAccess(ctx context.Context, groupID, topic string, ownerID int64, memberIDs []int64) error
}

func (s *GroupService) writeGroupAccess(ctx context.Context, group *domain.Group, ownerID int64, memberIDs []int64) error {
	if batch, ok := s.Authorizer.(groupAccessWriter); ok {
		return batch.SetGroupAccess(ctx, group.GroupID, group.Topic, ownerID, memberIDs)
	}
	if err := s.Authorizer.SetGroupOwner(ctx, group.GroupID, ownerID); err != nil {
		return err
	}
	for _, memberID := range memberIDs {
		if err := s.Authorizer.SetGroupMember(ctx, group.GroupID, memberID, true); err != nil {
			return err
		}
	}
	return s.Authorizer.SetTopicGroup(ctx, group.Topic, group.GroupID)
}

// groupCreateError preserves both the ACL failure and a failed compensation.
type groupCreateError struct {
	cause    error
	rollback error
}

func (e *groupCreateError) Error() string {
	return e.cause.Error() + " (rollback group: " + e.rollback.Error() + ")"
}
func (e *groupCreateError) Unwrap() error { return e.cause }

func (s *GroupService) ListMine(ctx context.Context, userID int64) ([]*domain.Group, error) {
	if userID <= 0 {
		return nil, ErrAuthRequired
	}
	groups, err := s.Repo.ListMyGroups(ctx, userID)
	if err != nil {
		return nil, err
	}
	if s.Authorizer == nil {
		return groups, nil
	}
	visible := make([]*domain.Group, 0, len(groups))
	for _, group := range groups {
		err := s.Authorizer.CanAccessTopic(ctx, userID, group.Topic)
		if err == nil {
			visible = append(visible, group)
			continue
		}
		if mapped := mapAuthzError(s.Authorizer, err); errors.Is(mapped, ErrAuthzUnavailable) {
			return nil, mapped
		}
	}
	return visible, nil
}

func (s *GroupService) Get(ctx context.Context, userID int64, groupID string) (*domain.Group, error) {
	if userID <= 0 {
		return nil, ErrAuthRequired
	}
	if !validGroupID(groupID) {
		return nil, ErrGroupNotFound
	}
	group, err := s.Repo.GetGroup(ctx, groupID)
	if err != nil {
		return nil, ErrGroupNotFound
	}
	if err := s.requireMember(ctx, userID, group); err != nil {
		return nil, err
	}
	return group, nil
}

func (s *GroupService) AddMember(ctx context.Context, userID int64, groupID string, memberID int64) error {
	if userID <= 0 {
		return ErrAuthRequired
	}
	if !validGroupID(groupID) {
		return ErrGroupNotFound
	}
	if memberID <= 0 {
		return ErrGroupNotFound
	}
	group, err := s.Repo.GetGroup(ctx, groupID)
	if err != nil {
		return ErrGroupNotFound
	}
	// Only the owner (or an explicitly authorized manager) may add members.
	// The old behavior let any group member invite arbitrary user IDs.
	if group.OwnerID != userID {
		if s.Authorizer == nil || s.Authorizer.CanManageGroup(ctx, userID, groupID) != nil {
			return ErrGroupForbidden
		}
	}
	if err := s.Repo.AddMember(ctx, groupID, memberID); err != nil {
		return err
	}
	if s.Authorizer != nil {
		if err := s.Authorizer.SetGroupMember(ctx, groupID, memberID, true); err != nil {
			return err
		}
	}
	return s.invalidateMembers(ctx, groupID)
}

func (s *GroupService) RemoveMember(ctx context.Context, userID int64, groupID string, memberID int64) error {
	if userID <= 0 {
		return ErrAuthRequired
	}
	if !validGroupID(groupID) {
		return ErrGroupNotFound
	}
	group, err := s.Repo.GetGroup(ctx, groupID)
	if err != nil {
		return ErrGroupNotFound
	}
	// OpenFGA's owner relation implies member, so an owner who "leaves" keeps
	// access while the persisted group has no owner. There is no ownership
	// transfer API yet, so reject the operation instead of creating an
	// ownerless group.
	if memberID == group.OwnerID && userID == group.OwnerID {
		return ErrGroupOwnerCannotLeave
	}
	if s.Authorizer != nil {
		if memberID != userID && s.Authorizer.CanManageGroup(ctx, userID, groupID) != nil {
			return ErrGroupForbidden
		}
	} else if group.OwnerID != userID && memberID != userID {
		return ErrGroupForbidden
	}
	if memberID == group.OwnerID && userID != group.OwnerID {
		return ErrGroupForbidden
	}

	// Persist the removal before touching any cache or ACL. If this fails the
	// member remains fully authorized and receives fan-out, which is at least
	// consistent; the old order revoked OpenFGA first and could leave a user
	// denied reads while still receiving live messages.
	if err := s.Repo.RemoveMember(ctx, groupID, memberID); err != nil {
		return err
	}
	// Invalidate immediately. Live fan-out reads this cache, so a stale set
	// would keep delivering group messages to the removed member. Retries use
	// a detached context because the HTTP request may already be canceled.
	cacheErr := s.invalidateMembers(ctx, groupID)
	// Revoke the ACL even when cache invalidation failed: both mutations are
	// idempotent and the caller can retry the whole operation.
	authzErr := s.revokeMemberAccess(ctx, groupID, memberID)
	if cacheErr != nil {
		cacheErr = fmt.Errorf("invalidate group member cache: %w", cacheErr)
	}
	if authzErr != nil {
		authzErr = fmt.Errorf("revoke group member authorization: %w", authzErr)
	}
	return errors.Join(cacheErr, authzErr)
}

func (s *GroupService) ListMembers(ctx context.Context, userID int64, groupID string) ([]domain.GroupMember, error) {
	if userID <= 0 {
		return nil, ErrAuthRequired
	}
	if !validGroupID(groupID) {
		return nil, ErrGroupNotFound
	}
	group, err := s.Repo.GetGroup(ctx, groupID)
	if err != nil {
		return nil, ErrGroupNotFound
	}
	if err := s.requireMember(ctx, userID, group); err != nil {
		return nil, err
	}
	return s.Repo.ListMembers(ctx, groupID)
}

func (s *GroupService) requireMember(ctx context.Context, userID int64, group *domain.Group) error {
	if s.Authorizer != nil {
		if err := s.Authorizer.CanAccessTopic(ctx, userID, group.Topic); err != nil {
			mapped := mapAuthzError(s.Authorizer, err)
			if errors.Is(mapped, ErrAuthzUnavailable) {
				return mapped
			}
			return ErrGroupForbidden
		}
		// A failed ACL revoke must not leave a removed member with group read
		// access. PostgreSQL is the durable membership source; fail closed if
		// the fallback cannot be evaluated.
		if s.MemberChecker == nil {
			return fmt.Errorf("%w: durable group membership checker not configured", ErrAuthzUnavailable)
		}
		member, err := s.MemberChecker.IsGroupMember(ctx, group.GroupID, userID)
		if err != nil {
			return fmt.Errorf("%w: %v", ErrAuthzUnavailable, err)
		}
		if !member {
			return ErrGroupForbidden
		}
		return nil
	}
	member, err := s.Repo.IsGroupMember(ctx, group.GroupID, userID)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrAuthzUnavailable, err)
	}
	if !member {
		return ErrGroupForbidden
	}
	return nil
}
