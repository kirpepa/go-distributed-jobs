package scheduler

import (
	"sync/atomic"
	"time"

	"github.com/replace-me/go-distributed-jobs/internal/config"
)

type RuntimeSnapshot struct {
	InstanceID       string     `json:"instance_id"`
	LockKey          string     `json:"lock_key"`
	IsLeader         bool       `json:"is_leader"`
	LeaderTTL        string     `json:"leader_ttl"`
	RenewInterval    string     `json:"renew_interval"`
	PlannerEnabled   bool       `json:"planner_enabled"`
	RecoveryEnabled  bool       `json:"recovery_enabled"`
	RelayEnabled     bool       `json:"relay_enabled"`
	LastRenewAt      *time.Time `json:"last_renew_at,omitempty"`
	LastLeadershipAt *time.Time `json:"last_leadership_change_at,omitempty"`
}

type RuntimeState struct {
	instanceID       string
	lockKey          string
	relayEnabled     bool
	isLeader         atomic.Bool
	lastRenewAt      atomic.Int64
	lastLeadershipAt atomic.Int64
}

func NewRuntimeState(cfg config.Config, instanceID string) *RuntimeState {
	return &RuntimeState{
		instanceID:   instanceID,
		lockKey:      cfg.Scheduler.LeaderLockKey,
		relayEnabled: true,
	}
}

func (s *RuntimeState) MarkLeaderAcquired(now time.Time) {
	s.isLeader.Store(true)
	s.lastRenewAt.Store(now.UnixNano())
	s.lastLeadershipAt.Store(now.UnixNano())
}

func (s *RuntimeState) MarkLeaderLost(now time.Time) {
	s.isLeader.Store(false)
	s.lastLeadershipAt.Store(now.UnixNano())
}

func (s *RuntimeState) MarkRenewed(now time.Time) {
	s.lastRenewAt.Store(now.UnixNano())
}

func (s *RuntimeState) Snapshot(cfg config.Config) RuntimeSnapshot {
	isLeader := s.isLeader.Load()

	return RuntimeSnapshot{
		InstanceID:       s.instanceID,
		LockKey:          s.lockKey,
		IsLeader:         isLeader,
		LeaderTTL:        cfg.Scheduler.LeaderTTL.String(),
		RenewInterval:    cfg.Scheduler.LeaderRenewInterval.String(),
		PlannerEnabled:   isLeader,
		RecoveryEnabled:  isLeader,
		RelayEnabled:     s.relayEnabled,
		LastRenewAt:      loadAtomicTime(&s.lastRenewAt),
		LastLeadershipAt: loadAtomicTime(&s.lastLeadershipAt),
	}
}

func loadAtomicTime(value *atomic.Int64) *time.Time {
	raw := value.Load()
	if raw == 0 {
		return nil
	}

	timestamp := time.Unix(0, raw).UTC()
	return &timestamp
}
