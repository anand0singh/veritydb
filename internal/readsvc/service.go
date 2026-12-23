package readsvc

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"veritydb/internal/model"
	"veritydb/internal/raft"
	"veritydb/internal/statemachine"
	"veritydb/internal/storage/mvcc"
	"veritydb/pkg/protocol"
)

// BarrierProposer is implemented by *raft.Node (or controlled test fakes).
type BarrierProposer interface {
	Status(ctx context.Context) (raft.EngineStatus, error)
	ProposeReadBarrier(ctx context.Context, minVersion uint64) (raft.ReadBarrierResult, error)
}

// RootProvider is implemented by *statemachine.Machine (or controlled test fakes).
type RootProvider interface {
	Snapshot() (statemachine.PublishedState, error)
	AcquireAt(version uint64) (*mvcc.ReadView, error)
	FatalErr() error
}

// ServiceHooks provides optional test-only pause/observation seams.
// Production verityd leaves Hooks nil.
type ServiceHooks struct {
	OnAfterBarrierAuthBeforeLookup func(barrierIndex, barrierTerm uint64)
	OnBeforeEncode                 func(mode Mode, snapshotVersion uint64)
}

// ServiceOptions configures bounded read coordinator resources and identity.
type ServiceOptions struct {
	ClusterID              string
	NodeID                 string
	Incarnation            uint64
	Limits                 model.Limits
	Barriers               BarrierProposer
	Roots                  RootProvider
	MaxStrongWaiters       int
	MaxReadWorkers         int
	MaxRespBytes           int
	MaxAggregateRespBudget int64
	DefaultTimeout         time.Duration
	MaxTimeout             time.Duration
	Hooks                  *ServiceHooks
}

// ServiceMetrics exposes fixed-cardinality diagnostic read counters (no keys/IDs as labels).
type ServiceMetrics struct {
	ActiveStrongWaiters   int64  `json:"active_strong_waiters"`
	ActiveWorkers         int64  `json:"active_workers"`
	ReservedResponseBytes int64  `json:"reserved_response_bytes"`
	TotalRequests         uint64 `json:"total_requests"`
	TotalLinearizableOK   uint64 `json:"total_linearizable_ok"`
	TotalAtVersionOK      uint64 `json:"total_at_version_ok"`
	TotalLocalOK          uint64 `json:"total_local_ok"`
	TotalErrors           uint64 `json:"total_errors"`
	TotalOverloadRejected uint64 `json:"total_overload_rejected"`
	NotifierActiveWaiters int    `json:"notifier_active_waiters"`
	NotifierConfirmed     uint64 `json:"notifier_confirmed"`
	NotifierRegistered    uint64 `json:"notifier_registered"`
	NotifierCompleted     uint64 `json:"notifier_completed"`
	NotifierCanceled      uint64 `json:"notifier_canceled"`
}

// Service coordinates validated LINEARIZABLE, AT_VERSION, and LOCAL reads with
// bounded strong waiters, worker permits, memory reservations, and version notifications.
// Deadlock-free acquisition order: strongSem -> min wait / barrier -> workerSem -> memReserve.
type Service struct {
	clusterID      string
	nodeID         string
	incarnation    uint64
	limits         model.Limits
	barriers       BarrierProposer
	roots          RootProvider
	notifier       *VersionNotifier
	maxRespBytes   int
	defaultTimeout time.Duration
	maxTimeout     time.Duration
	hooks          *ServiceHooks

	strongSem chan struct{}
	workerSem chan struct{}

	memMu   sync.Mutex
	memUsed int64
	memMax  int64

	closed atomic.Bool

	activeStrong atomic.Int64
	activeWorker atomic.Int64
	totalReq     atomic.Uint64
	totalLinOK   atomic.Uint64
	totalAtOK    atomic.Uint64
	totalLocalOK atomic.Uint64
	totalErr     atomic.Uint64
	totalOvl     atomic.Uint64
}

// NewService constructs a read coordinator with validated default resource caps.
func NewService(opts ServiceOptions) (*Service, error) {
	if opts.Barriers == nil {
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "readsvc.barriers", "BarrierProposer is required")
	}
	if opts.Roots == nil {
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "readsvc.roots", "RootProvider is required")
	}
	if opts.Incarnation == 0 {
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "readsvc.incarnation", "incarnation must be positive")
	}
	lim := opts.Limits
	if lim == (model.Limits{}) {
		lim = model.DefaultLimits()
	}
	maxStrong := opts.MaxStrongWaiters
	if maxStrong <= 0 {
		maxStrong = DefaultMaxStrongWaiters
	}
	maxWorkers := opts.MaxReadWorkers
	if maxWorkers <= 0 {
		maxWorkers = DefaultMaxReadWorkers
	}
	maxResp := opts.MaxRespBytes
	if maxResp <= 0 {
		maxResp = DefaultMaxRespBodyBytes
	}
	maxMem := opts.MaxAggregateRespBudget
	if maxMem <= 0 {
		maxMem = DefaultMaxAggregateRespBudget
	}
	defTimeout := opts.DefaultTimeout
	if defTimeout <= 0 {
		defTimeout = DefaultReadTimeout
	}
	maxTimeout := opts.MaxTimeout
	if maxTimeout <= 0 {
		maxTimeout = MaxReadTimeout
	}

	return &Service{
		clusterID:      opts.ClusterID,
		nodeID:         opts.NodeID,
		incarnation:    opts.Incarnation,
		limits:         lim,
		barriers:       opts.Barriers,
		roots:          opts.Roots,
		notifier:       NewVersionNotifier(opts.Incarnation, maxStrong),
		maxRespBytes:   maxResp,
		defaultTimeout: defTimeout,
		maxTimeout:     maxTimeout,
		hooks:          opts.Hooks,
		strongSem:      make(chan struct{}, maxStrong),
		workerSem:      make(chan struct{}, maxWorkers),
		memMax:         maxMem,
	}, nil
}

// Notifier exposes the incarnation-scoped VersionNotifier for owner-confirmed application hooks.
func (s *Service) Notifier() *VersionNotifier {
	return s.notifier
}

// DefaultTimeout returns the configured default read request deadline.
func (s *Service) DefaultTimeout() time.Duration { return s.defaultTimeout }

// MaxTimeout returns the configured maximum permitted read request deadline.
func (s *Service) MaxTimeout() time.Duration { return s.maxTimeout }

// Close terminates waiting readers and prohibits new read admissions. Idempotent.
func (s *Service) Close() {
	s.closed.Store(true)
	s.notifier.Close()
}

// MarkFatal wakes all passive version waiters with a fatal error and prohibits further reads.
func (s *Service) MarkFatal(err error) {
	s.closed.Store(true)
	s.notifier.MarkFatal(err)
}

// Metrics returns a point-in-time snapshot of fixed-cardinality coordinator counters.
func (s *Service) Metrics() ServiceMetrics {
	ns := s.notifier.Stats()
	s.memMu.Lock()
	mem := s.memUsed
	s.memMu.Unlock()
	return ServiceMetrics{
		ActiveStrongWaiters:   s.activeStrong.Load(),
		ActiveWorkers:         s.activeWorker.Load(),
		ReservedResponseBytes: mem,
		TotalRequests:         s.totalReq.Load(),
		TotalLinearizableOK:   s.totalLinOK.Load(),
		TotalAtVersionOK:      s.totalAtOK.Load(),
		TotalLocalOK:          s.totalLocalOK.Load(),
		TotalErrors:           s.totalErr.Load(),
		TotalOverloadRejected: s.totalOvl.Load(),
		NotifierActiveWaiters: ns.ActiveWaiters,
		NotifierConfirmed:     ns.Confirmed,
		NotifierRegistered:    ns.Registered,
		NotifierCompleted:     ns.Completed,
		NotifierCanceled:      ns.Canceled,
	}
}

func (s *Service) reserveBytes(n int64) bool {
	if n < 0 {
		return false
	}
	s.memMu.Lock()
	defer s.memMu.Unlock()
	if s.memUsed > s.memMax || n > s.memMax-s.memUsed {
		return false
	}
	s.memUsed += n
	return true
}

func (s *Service) releaseBytes(n int64) {
	if n <= 0 {
		return
	}
	s.memMu.Lock()
	defer s.memMu.Unlock()
	s.memUsed -= n
	if s.memUsed < 0 {
		s.memUsed = 0
	}
}

func (s *Service) baseResponse(mode Mode) protocol.ReadV2Response {
	return protocol.ReadV2Response{
		ProtocolVersion:  protocol.ClientProtocolVersion1,
		SemanticsEpoch:   protocol.SemanticsEpoch8,
		ClusterID:        s.clusterID,
		NodeID:           s.nodeID,
		Incarnation:      protocol.Uint64String(s.incarnation),
		Mode:             string(mode),
		StaleAllowed:     mode != ModeLinearizable,
		ConsistencyLabel: mode.ConsistencyLabel(),
	}
}

func (s *Service) errResponse(mode Mode, httpCode int, err error, leaderHint string, diagApplied *protocol.Uint64String) (protocol.ReadV2Response, []byte, int, error) {
	s.totalErr.Add(1)
	env := protocol.ErrorEnvelopeFrom(err)
	resp := s.baseResponse(mode)
	resp.LeaderHint = leaderHint
	resp.DiagnosticLocalApplied = diagApplied
	resp.Error = &env
	raw, _ := json.Marshal(resp)
	raw = append(raw, '\n')
	return resp, raw, httpCode, err
}

func httpStatusForError(err error) int {
	code, _ := model.ErrorCodeOf(err)
	switch code {
	case model.ErrInvalidCommand:
		return http.StatusBadRequest
	case model.ErrUnsupportedVersion:
		return http.StatusBadRequest
	case model.ErrNotLeader:
		return http.StatusConflict
	case model.ErrVersionNotApplied, model.ErrVersionCompacted:
		return http.StatusConflict
	case model.ErrOverload:
		return http.StatusTooManyRequests
	case model.ErrLimitExceeded:
		return http.StatusRequestEntityTooLarge
	case model.ErrCanceled:
		return http.StatusGatewayTimeout
	case model.ErrNotImplemented:
		return http.StatusNotImplemented
	case model.ErrPoisoned, model.ErrStorageFailure, model.ErrVersionUnavailable, model.ErrNoQuorum:
		return http.StatusServiceUnavailable
	default:
		return http.StatusServiceUnavailable
	}
}

// Execute runs a validated ReadSpec through the normative Phase 09 strong/exact/local path
// and returns the structured response, complete encoded JSON bytes (with trailing '\n'),
// HTTP status code, and any typed error. On non-200 returns, encoded bytes contain NO data items.
func (s *Service) Execute(ctx context.Context, spec ReadSpec) (protocol.ReadV2Response, []byte, int, error) {
	s.totalReq.Add(1)
	if !spec.Mode.IsValid() {
		return s.errResponse(spec.Mode, http.StatusBadRequest,
			model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "mode", "invalid read mode"), "", nil)
	}
	timeout := spec.Timeout
	if timeout <= 0 || timeout > s.maxTimeout {
		timeout = s.defaultTimeout
	}
	readCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if s.closed.Load() {
		return s.errResponse(spec.Mode, http.StatusServiceUnavailable,
			model.NewError(model.ErrVersionUnavailable, model.CategoryAvailability, "runtime", "read service shutting down"), "", nil)
	}
	if ferr := s.roots.FatalErr(); ferr != nil {
		return s.errResponse(spec.Mode, http.StatusServiceUnavailable, ferr, "", nil)
	}

	var (
		cutoff      uint64
		barrierDTO  *protocol.BarrierAuthDTO
		minRequired uint64
	)
	if spec.HasMinVersion {
		minRequired = spec.MinVersion
	}

	if spec.Mode == ModeLinearizable {
		// Step 1: Acquire bounded strong-read waiter permit (never blocks Raft owner).
		select {
		case s.strongSem <- struct{}{}:
		default:
			s.totalOvl.Add(1)
			return s.errResponse(spec.Mode, http.StatusTooManyRequests,
				model.NewError(model.ErrOverload, model.CategoryBackpressure, "read.strong_waiters",
					"concurrent strong read waiter limit reached"), "", nil)
		}
		s.activeStrong.Add(1)
		defer func() {
			s.activeStrong.Add(-1)
			<-s.strongSem
		}()

		// Step 2: Check leader readiness and conservative min_version passive wait (ADR-053).
		st, err := s.barriers.Status(readCtx)
		if err != nil {
			code := http.StatusServiceUnavailable
			if readCtx.Err() != nil {
				code = http.StatusGatewayTimeout
				err = model.WrapError(model.ErrCanceled, model.CategoryCanceled, "read.status", "deadline expired querying leader readiness", readCtx.Err())
			}
			return s.errResponse(spec.Mode, code, err, "", nil)
		}
		if !st.Healthy || st.ConsumerFailed {
			return s.errResponse(spec.Mode, http.StatusServiceUnavailable,
				model.NewError(model.ErrPoisoned, model.CategoryStorage, "read", "node consensus or state machine unhealthy"), "", nil)
		}
		if st.Role != raft.RoleLeader {
			return s.errResponse(spec.Mode, http.StatusConflict,
				model.FormatCodedError(model.ErrNotLeader, model.CategoryLeadership, "role",
					"node %q is not leader (term=%d)", s.nodeID, st.CurrentTerm), st.LeaderHint, nil)
		}
		if !st.LeaderAdmissionReady {
			return s.errResponse(spec.Mode, http.StatusServiceUnavailable,
				model.FormatCodedError(model.ErrVersionNotApplied, model.CategoryLeadership, "readiness",
					"leader %q has not yet applied current-term leadership no-op", s.nodeID), "", nil)
		}

		if minRequired > 0 && st.ConsumedIndex < minRequired {
			if !spec.Wait {
				diag := protocol.Uint64String(st.ConsumedIndex)
				return s.errResponse(spec.Mode, http.StatusConflict,
					model.FormatCodedError(model.ErrVersionNotApplied, model.CategoryConsistency, "min_version",
						"confirmed applied boundary %d is below requested min_version %d", st.ConsumedIndex, minRequired), "", &diag)
			}
			// Passive wait under single operation deadline; zero probe RPCs, zero barrier loop.
			if _, werr := s.notifier.WaitUntil(readCtx, minRequired); werr != nil {
				return s.errResponse(spec.Mode, httpStatusForError(werr), werr, "", nil)
			}
			st, err = s.barriers.Status(readCtx)
			if err != nil {
				return s.errResponse(spec.Mode, httpStatusForError(err), err, "", nil)
			}
			if !st.Healthy || st.ConsumerFailed {
				return s.errResponse(spec.Mode, http.StatusServiceUnavailable,
					model.NewError(model.ErrPoisoned, model.CategoryStorage, "read", "node became unhealthy while waiting for min_version"), "", nil)
			}
			if st.Role != raft.RoleLeader || !st.LeaderAdmissionReady {
				return s.errResponse(spec.Mode, http.StatusConflict,
					model.NewError(model.ErrNotLeader, model.CategoryLeadership, "role",
						"leadership or readiness lost while waiting for min_version"), st.LeaderHint, nil)
			}
			if st.ConsumedIndex < minRequired {
				diag := protocol.Uint64String(st.ConsumedIndex)
				return s.errResponse(spec.Mode, http.StatusConflict,
					model.FormatCodedError(model.ErrVersionNotApplied, model.CategoryConsistency, "min_version",
						"confirmed applied boundary %d still below min_version %d", st.ConsumedIndex, minRequired), "", &diag)
			}
		}

		// Step 3: Propose one fresh empty internal no-op barrier and await single terminal authorization.
		if readCtx.Err() != nil {
			return s.errResponse(spec.Mode, http.StatusGatewayTimeout,
				model.WrapError(model.ErrCanceled, model.CategoryCanceled, "read_barrier", "deadline expired before barrier admission", readCtx.Err()), "", nil)
		}
		bres, berr := s.barriers.ProposeReadBarrier(readCtx, minRequired)
		if berr != nil || !bres.Authorized {
			errOut := berr
			if errOut == nil {
				errOut = model.NewError(model.ErrVersionUnavailable, model.CategoryAvailability, "read_barrier", "read barrier not authorized")
			}
			code := httpStatusForError(errOut)
			if code == http.StatusTooManyRequests {
				s.totalOvl.Add(1)
			}
			var diag *protocol.Uint64String
			if ec, _ := model.ErrorCodeOf(errOut); ec == model.ErrVersionNotApplied {
				if curSt, serr := s.barriers.Status(context.Background()); serr == nil {
					v := protocol.Uint64String(curSt.ConsumedIndex)
					diag = &v
				}
			}
			return s.errResponse(spec.Mode, code, errOut, "", diag)
		}
		if bres.BarrierIndex < minRequired {
			return s.errResponse(spec.Mode, http.StatusServiceUnavailable,
				model.FormatCodedError(model.ErrInvariantViolation, model.CategoryConsistency, "barrier_index",
					"authorized barrier index %d < requested min_version %d", bres.BarrierIndex, minRequired), "", nil)
		}
		cutoff = bres.BarrierIndex
		barrierDTO = &protocol.BarrierAuthDTO{
			BarrierIndex:       protocol.Uint64String(bres.BarrierIndex),
			BarrierTerm:        protocol.Uint64String(bres.BarrierTerm),
			ObservedRoleAtAuth: string(bres.ObservedRoleAtAuth),
			ObservedTermAtAuth: protocol.Uint64String(bres.ObservedTermAtAuth),
			AttemptID:          fmt.Sprintf("rb-%d-%d", bres.Token.LeaderGen, bres.Token.AttemptID),
		}

		// Optional test-only pause seam after terminal authorization before lookup (P09-VIEW-03, P09-BAR-08, P09-INT-04).
		if s.hooks != nil && s.hooks.OnAfterBarrierAuthBeforeLookup != nil {
			s.hooks.OnAfterBarrierAuthBeforeLookup(bres.BarrierIndex, bres.BarrierTerm)
		}
	} else {
		// Weak mode (AT_VERSION or LOCAL): requires healthy, local-read-ready replica; zero barriers/peers.
		st, err := s.barriers.Status(readCtx)
		if err != nil {
			code := http.StatusServiceUnavailable
			if readCtx.Err() != nil {
				code = http.StatusGatewayTimeout
			}
			return s.errResponse(spec.Mode, code, err, "", nil)
		}
		if !st.Healthy || st.ConsumerFailed {
			return s.errResponse(spec.Mode, http.StatusServiceUnavailable,
				model.NewError(model.ErrPoisoned, model.CategoryStorage, "read", "node state machine unhealthy"), "", nil)
		}
		if !st.LocalReadReady {
			return s.errResponse(spec.Mode, http.StatusServiceUnavailable,
				model.NewError(model.ErrVersionUnavailable, model.CategoryAvailability, "readiness",
					"node is recovering committed state; public reads unavailable until local readiness target is applied"), "", nil)
		}

		target := uint64(0)
		if spec.Mode == ModeAtVersion {
			target = spec.AtVersion
		} else if spec.HasMinVersion {
			target = spec.MinVersion
		}
		if target > 0 && st.ConsumedIndex < target {
			if !spec.Wait {
				diag := protocol.Uint64String(st.ConsumedIndex)
				return s.errResponse(spec.Mode, http.StatusConflict,
					model.FormatCodedError(model.ErrVersionNotApplied, model.CategoryConsistency, "version",
						"confirmed applied boundary %d is below requested version %d", st.ConsumedIndex, target), "", &diag)
			}
			if _, werr := s.notifier.WaitUntil(readCtx, target); werr != nil {
				return s.errResponse(spec.Mode, httpStatusForError(werr), werr, "", nil)
			}
			st, err = s.barriers.Status(readCtx)
			if err != nil {
				return s.errResponse(spec.Mode, httpStatusForError(err), err, "", nil)
			}
			if !st.Healthy || st.ConsumerFailed {
				return s.errResponse(spec.Mode, http.StatusServiceUnavailable,
					model.NewError(model.ErrPoisoned, model.CategoryStorage, "read", "node became unhealthy while waiting for version"), "", nil)
			}
			if !st.LocalReadReady {
				return s.errResponse(spec.Mode, http.StatusServiceUnavailable,
					model.NewError(model.ErrVersionUnavailable, model.CategoryAvailability, "readiness",
						"node lost local read readiness while waiting for version"), "", nil)
			}
			if st.ConsumedIndex < target {
				diag := protocol.Uint64String(st.ConsumedIndex)
				return s.errResponse(spec.Mode, http.StatusConflict,
					model.FormatCodedError(model.ErrVersionNotApplied, model.CategoryConsistency, "version",
						"confirmed applied boundary %d still below requested version %d", st.ConsumedIndex, target), "", &diag)
			}
		}

		if spec.Mode == ModeAtVersion {
			cutoff = spec.AtVersion
		} else {
			cutoff = st.ConsumedIndex
		}
	}

	// Check fatal/cancellation before acquiring worker slot and performing lookups.
	if s.closed.Load() {
		return s.errResponse(spec.Mode, http.StatusServiceUnavailable,
			model.NewError(model.ErrVersionUnavailable, model.CategoryAvailability, "runtime", "node shutting down"), "", nil)
	}
	if ferr := s.roots.FatalErr(); ferr != nil {
		return s.errResponse(spec.Mode, http.StatusServiceUnavailable, ferr, "", nil)
	}
	if readCtx.Err() != nil {
		return s.errResponse(spec.Mode, http.StatusGatewayTimeout,
			model.WrapError(model.ErrCanceled, model.CategoryCanceled, "read", "deadline expired or caller canceled before lookup", readCtx.Err()), "", nil)
	}

	// Step 4: Acquire bounded worker permit (strictly after barrier/min wait, before memory reservation).
	select {
	case s.workerSem <- struct{}{}:
	case <-readCtx.Done():
		return s.errResponse(spec.Mode, http.StatusGatewayTimeout,
			model.WrapError(model.ErrCanceled, model.CategoryCanceled, "read.worker", "deadline expired waiting for read worker", readCtx.Err()), "", nil)
	}
	s.activeWorker.Add(1)
	defer func() {
		s.activeWorker.Add(-1)
		<-s.workerSem
	}()

	if ferr := s.roots.FatalErr(); ferr != nil {
		return s.errResponse(spec.Mode, http.StatusServiceUnavailable, ferr, "", nil)
	}

	// Pin exact immutable view at cutoff (even if backing root has advanced to C > B!).
	rv, err := s.roots.AcquireAt(cutoff)
	if err != nil {
		var diag *protocol.Uint64String
		if ec, _ := model.ErrorCodeOf(err); ec == model.ErrVersionNotApplied || ec == model.ErrVersionCompacted {
			if snap, serr := s.roots.Snapshot(); serr == nil {
				v := protocol.Uint64String(snap.Boundary)
				diag = &v
			}
		}
		return s.errResponse(spec.Mode, httpStatusForError(err), err, "", diag)
	}

	batch, err := rv.GetMany(spec.OrderedKeys)
	if err != nil {
		return s.errResponse(spec.Mode, httpStatusForError(err), err, "", nil)
	}
	if batch.Version != cutoff {
		return s.errResponse(spec.Mode, http.StatusInternalServerError,
			model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "read.cutoff",
				"view returned version %d != authorized cutoff %d", batch.Version, cutoff), "", nil)
	}
	if spec.HasMinVersion && batch.Version < spec.MinVersion {
		return s.errResponse(spec.Mode, http.StatusInternalServerError,
			model.FormatCodedError(model.ErrInvariantViolation, model.CategoryConsistency, "read.min_version",
				"view version %d < requested min_version %d", batch.Version, spec.MinVersion), "", nil)
	}
	if readCtx.Err() != nil {
		return s.errResponse(spec.Mode, http.StatusGatewayTimeout,
			model.WrapError(model.ErrCanceled, model.CategoryCanceled, "read", "deadline expired after lookup before encoding", readCtx.Err()), "", nil)
	}

	// Step 5: Checked memory estimation and bounded aggregate response reservation.
	rawVals := make([][]byte, len(batch.Items))
	for i, it := range batch.Items {
		if it.Found {
			rawVals[i] = it.Value
		}
	}
	estBytes, err := CheckedEstimateReadV2ResponseBytes(spec.OrderedKeys, rawVals, int64(s.maxRespBytes))
	if err != nil {
		return s.errResponse(spec.Mode, httpStatusForError(err), err, "", nil)
	}
	if !s.reserveBytes(estBytes) {
		s.totalOvl.Add(1)
		return s.errResponse(spec.Mode, http.StatusServiceUnavailable,
			model.NewError(model.ErrOverload, model.CategoryBackpressure, "read.memory",
				"concurrent read response memory budget exhausted"), "", nil)
	}
	defer s.releaseBytes(estBytes)

	if s.hooks != nil && s.hooks.OnBeforeEncode != nil {
		s.hooks.OnBeforeEncode(spec.Mode, batch.Version)
	}
	if ferr := s.roots.FatalErr(); ferr != nil {
		return s.errResponse(spec.Mode, http.StatusServiceUnavailable, ferr, "", nil)
	}

	itemsDTO := make([]protocol.ReadV2ItemDTO, len(batch.Items))
	for i, item := range batch.Items {
		var valPtr *string
		if item.Found {
			enc := base64.StdEncoding.EncodeToString(item.Value)
			valPtr = &enc
		}
		itemsDTO[i] = protocol.ReadV2ItemDTO{
			Key:              base64.StdEncoding.EncodeToString(spec.OrderedKeys[i]),
			Status:           string(item.Status),
			Found:            item.Found,
			Value:            valPtr,
			MutationVersion:  protocol.Uint64String(item.MutationIndex),
			Deleted:          item.Deleted,
			TombstoneVersion: protocol.Uint64String(item.TombstoneVersion),
		}
	}

	resp := s.baseResponse(spec.Mode)
	resp.SnapshotVersion = protocol.Uint64String(batch.Version)
	resp.RetentionFloor = protocol.Uint64String(rv.RetentionFloor())
	resp.Barrier = barrierDTO
	resp.Items = itemsDTO

	encoded, merr := json.Marshal(resp)
	if merr != nil {
		return s.errResponse(spec.Mode, http.StatusInternalServerError,
			model.WrapError(model.ErrInvariantViolation, model.CategoryInternal, "read.marshal", "failed encoding read v2 response", merr), "", nil)
	}
	encoded = append(encoded, '\n')
	if len(encoded) > s.maxRespBytes {
		return s.errResponse(spec.Mode, http.StatusRequestEntityTooLarge,
			model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "read.response_bytes",
				"encoded read v2 response %d exceeds limit %d", len(encoded), s.maxRespBytes), "", nil)
	}
	if readCtx.Err() != nil {
		return s.errResponse(spec.Mode, http.StatusGatewayTimeout,
			model.WrapError(model.ErrCanceled, model.CategoryCanceled, "read", "deadline expired before sending response", readCtx.Err()), "", nil)
	}

	switch spec.Mode {
	case ModeLinearizable:
		s.totalLinOK.Add(1)
	case ModeAtVersion:
		s.totalAtOK.Add(1)
	case ModeLocal:
		s.totalLocalOK.Add(1)
	}
	return resp, encoded, http.StatusOK, nil
}
