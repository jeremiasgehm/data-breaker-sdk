package breaker

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"time"
)

// Config configures a generic DataBreaker[T].
type Config[T any] struct {
	// Name uniquely identifies this breaker in shared Storage, CacheStore, logs, and metrics.
	// Defaults to "default".
	Name string

	// MaxFailures is the consecutive failure threshold when WindowType == WindowTypeConsecutive.
	// Defaults to 5.
	MaxFailures int

	// RecoveryTimeout is how long the circuit stays OPEN before transitioning to HALF-OPEN.
	// Defaults to 30s.
	RecoveryTimeout time.Duration

	// HalfOpenMaxRequests limits concurrent probe requests in HALF-OPEN state (prevents thundering herd).
	// Defaults to 1.
	HalfOpenMaxRequests int

	// HalfOpenSuccessThreshold is the number of consecutive successes required in HALF-OPEN
	// before closing the circuit. Defaults to 1.
	HalfOpenSuccessThreshold int

	// ActionTimeout optionally bounds each individual action execution with context.WithTimeout.
	// Zero disables the per-action timeout (relying on the caller's context).
	ActionTimeout time.Duration

	// WindowType selects consecutive, count-based, or time-based failure tracking.
	WindowType WindowType

	// WindowSize is the number of recent executions tracked when WindowType == WindowTypeCount.
	// Defaults to 10.
	WindowSize int

	// WindowDuration is the rolling duration tracked when WindowType == WindowTypeTime.
	// Defaults to 60s.
	WindowDuration time.Duration

	// FailureRateThreshold is the failure ratio in (0, 1] required to trip count/time windows (e.g. 0.5 = 50%).
	// Defaults to 0.5.
	FailureRateThreshold float64

	// MinimumRequests is the minimum number of samples in a count/time window before failure rate can trip.
	// Defaults to 5 (or WindowSize if smaller).
	MinimumRequests int

	// ShouldTrip classifies whether an error counts as a circuit failure.
	// Defaults to DefaultShouldTrip (all errors except context.Canceled).
	ShouldTrip func(err error) bool

	// Validator implements a Data Quality Gate on live payloads before accepting success or caching.
	// Returning a non-nil error wraps it with ErrDataQuality, trips/counts as failure, and prevents cache poisoning.
	Validator func(ctx context.Context, data T) error

	// Cache optionally enables automatic stale-data fallback: valid live responses are saved
	// and served when the upstream fails or the circuit is open, subject to MaxStaleness.
	Cache CacheStore[T]

	// CacheKey overrides the key used in Cache. Defaults to Name.
	CacheKey string

	// MaxStaleness bounds how old a cached entry may be and still be served as fallback.
	// Zero means no age limit.
	MaxStaleness time.Duration

	// Observer receives structured state transition and execution telemetry events.
	Observer Observer

	// OnStateChange is a lightweight convenience hook for state transitions.
	OnStateChange func(oldState, newState State)

	// Clock overrides time.Now for deterministic testing. Defaults to time.Now.
	Clock func() time.Time
}

// DefaultShouldTrip counts every error as a circuit failure except client-initiated context.Canceled.
// Timeouts (context.DeadlineExceeded), data quality errors, and panics all trip the circuit.
func DefaultShouldTrip(err error) bool {
	if err == nil {
		return false
	}
	return !errors.Is(err, context.Canceled)
}

func (c Config[T]) withDefaultsAndValidate() (Config[T], error) {
	if c.Name == "" {
		c.Name = "default"
	}
	if c.RecoveryTimeout < 0 {
		return c, fmt.Errorf("%w: RecoveryTimeout must be >= 0", ErrInvalidConfig)
	}
	if c.RecoveryTimeout == 0 {
		c.RecoveryTimeout = 30 * time.Second
	}
	if c.HalfOpenMaxRequests < 0 {
		return c, fmt.Errorf("%w: HalfOpenMaxRequests must be >= 0", ErrInvalidConfig)
	}
	if c.HalfOpenMaxRequests == 0 {
		c.HalfOpenMaxRequests = 1
	}
	if c.HalfOpenSuccessThreshold < 0 {
		return c, fmt.Errorf("%w: HalfOpenSuccessThreshold must be >= 0", ErrInvalidConfig)
	}
	if c.HalfOpenSuccessThreshold == 0 {
		c.HalfOpenSuccessThreshold = 1
	}
	if c.ActionTimeout < 0 {
		return c, fmt.Errorf("%w: ActionTimeout must be >= 0", ErrInvalidConfig)
	}
	if c.MaxStaleness < 0 {
		return c, fmt.Errorf("%w: MaxStaleness must be >= 0", ErrInvalidConfig)
	}

	switch c.WindowType {
	case WindowTypeConsecutive:
		if c.MaxFailures < 0 {
			return c, fmt.Errorf("%w: MaxFailures must be >= 0", ErrInvalidConfig)
		}
		if c.MaxFailures == 0 {
			c.MaxFailures = 5
		}
	case WindowTypeCount:
		if c.WindowSize < 0 {
			return c, fmt.Errorf("%w: WindowSize must be >= 0", ErrInvalidConfig)
		}
		if c.WindowSize == 0 {
			c.WindowSize = 10
		}
		if c.FailureRateThreshold == 0 {
			c.FailureRateThreshold = 0.5
		}
		if c.FailureRateThreshold <= 0 || c.FailureRateThreshold > 1 {
			return c, fmt.Errorf("%w: FailureRateThreshold must be in (0, 1]", ErrInvalidConfig)
		}
		if c.MinimumRequests < 0 {
			return c, fmt.Errorf("%w: MinimumRequests must be >= 0", ErrInvalidConfig)
		}
		if c.MinimumRequests == 0 {
			c.MinimumRequests = min(5, c.WindowSize)
		}
	case WindowTypeTime:
		if c.WindowDuration < 0 {
			return c, fmt.Errorf("%w: WindowDuration must be >= 0", ErrInvalidConfig)
		}
		if c.WindowDuration == 0 {
			c.WindowDuration = 60 * time.Second
		}
		if c.FailureRateThreshold == 0 {
			c.FailureRateThreshold = 0.5
		}
		if c.FailureRateThreshold <= 0 || c.FailureRateThreshold > 1 {
			return c, fmt.Errorf("%w: FailureRateThreshold must be in (0, 1]", ErrInvalidConfig)
		}
		if c.MinimumRequests < 0 {
			return c, fmt.Errorf("%w: MinimumRequests must be >= 0", ErrInvalidConfig)
		}
		if c.MinimumRequests == 0 {
			c.MinimumRequests = 5
		}
	default:
		return c, fmt.Errorf("%w: unknown WindowType %d", ErrInvalidConfig, c.WindowType)
	}

	if c.ShouldTrip == nil {
		c.ShouldTrip = DefaultShouldTrip
	}
	if c.CacheKey == "" {
		c.CacheKey = c.Name
	}
	if c.Clock == nil {
		c.Clock = time.Now
	}

	var observers []Observer
	if c.Observer != nil {
		observers = append(observers, c.Observer)
	}
	if c.OnStateChange != nil {
		hook := c.OnStateChange
		observers = append(observers, FuncObserver{
			StateChangeFunc: func(_ context.Context, ev StateChangeEvent) {
				hook(ev.From, ev.To)
			},
		})
	}
	switch len(observers) {
	case 0:
		c.Observer = NoopObserver{}
	case 1:
		c.Observer = observers[0]
	default:
		c.Observer = NewMultiObserver(observers...)
	}

	return c, nil
}

// DataBreaker orchestrates circuit breaking, data quality validation, stale-data caching,
// fallback execution, and observability for a typed data pipeline source.
type DataBreaker[T any] struct {
	config  Config[T]
	storage Storage
}

// New creates a validated DataBreaker[T]. If storage is nil, an in-memory MemoryStorage is used.
func New[T any](cfg Config[T], storage Storage) (*DataBreaker[T], error) {
	validated, err := cfg.withDefaultsAndValidate()
	if err != nil {
		return nil, err
	}
	if storage == nil {
		storage = NewMemoryStorage()
	}
	return &DataBreaker[T]{
		config:  validated,
		storage: storage,
	}, nil
}

// MustNew creates a DataBreaker[T] and panics if the configuration is invalid.
func MustNew[T any](cfg Config[T], storage Storage) *DataBreaker[T] {
	db, err := New(cfg, storage)
	if err != nil {
		panic(err)
	}
	return db
}

// Name returns the configured breaker name.
func (db *DataBreaker[T]) Name() string {
	return db.config.Name
}

// State returns the current effective state of the circuit breaker (accounting for RecoveryTimeout).
func (db *DataBreaker[T]) State(ctx context.Context) (State, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	snap, err := db.storage.Get(ctx, db.config.Name)
	if err != nil {
		return StateClosed, err
	}
	if snap.State == StateOpen && db.config.Clock().Sub(snap.OpenedAt) >= db.config.RecoveryTimeout {
		return StateHalfOpen, nil
	}
	return snap.State, nil
}

// Snapshot returns the raw persisted state snapshot from Storage.
func (db *DataBreaker[T]) Snapshot(ctx context.Context) (Snapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	return db.storage.Get(ctx, db.config.Name)
}

// Reset manually closes the circuit breaker and clears all failure counters/windows.
func (db *DataBreaker[T]) Reset(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	now := db.config.Clock()
	var transition *StateChangeEvent

	_, err := db.storage.Update(ctx, db.config.Name, func(current Snapshot) (Snapshot, error) {
		if current.State != StateClosed {
			transition = &StateChangeEvent{
				BreakerName: db.config.Name,
				From:        current.State,
				To:          StateClosed,
				Timestamp:   now,
			}
		}
		return Snapshot{
			State:      StateClosed,
			Generation: current.Generation + 1,
		}, nil
	})
	if err != nil {
		return err
	}
	if transition != nil {
		db.config.Observer.OnStateChange(ctx, *transition)
	}
	return nil
}

// ForceOpen manually opens the circuit breaker (e.g. during planned upstream maintenance).
func (db *DataBreaker[T]) ForceOpen(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	now := db.config.Clock()
	var transition *StateChangeEvent

	_, err := db.storage.Update(ctx, db.config.Name, func(current Snapshot) (Snapshot, error) {
		if current.State != StateOpen {
			transition = &StateChangeEvent{
				BreakerName: db.config.Name,
				From:        current.State,
				To:          StateOpen,
				Timestamp:   now,
			}
		}
		next := current
		next.State = StateOpen
		next.Generation = current.Generation + 1
		next.OpenedAt = now
		next.HalfOpenInFlight = 0
		next.HalfOpenSuccesses = 0
		return next, nil
	})
	if err != nil {
		return err
	}
	if transition != nil {
		db.config.Observer.OnStateChange(ctx, *transition)
	}
	return nil
}

type admission struct {
	generation  uint64
	state       State
	wasHalfOpen bool
}

// Execute runs action protected by the circuit breaker, Data Quality Gate, optional stale-data Cache,
// and optional custom fallback.
//
// When degraded data is successfully served from Cache or fallback, Execute returns (result, nil)
// with result.IsStale == true, result.Source set to SourceCache or SourceFallback, and result.OriginErr
// populated with the root cause. When no fallback succeeds, Execute returns the error.
func (db *DataBreaker[T]) Execute(
	ctx context.Context,
	action func(ctx context.Context) (T, error),
	fallback func(ctx context.Context, err error) (T, error),
) (Result[T], error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if action == nil {
		return Result[T]{}, fmt.Errorf("%w: action function must not be nil", ErrInvalidConfig)
	}

	start := db.config.Clock()

	// 1. Check admission (fast-path read for Closed / active Open, atomic Update for Half-Open transitions/slots).
	adm, rejectErr := db.beforeRequest(ctx, start)
	if rejectErr != nil {
		state := adm.state
		res, finalErr := db.resolveFallback(ctx, rejectErr, state, db.config.Clock(), fallback)
		db.emitExecution(ctx, ExecutionEvent{
			BreakerName: db.config.Name,
			State:       state,
			Outcome:     OutcomeRejected,
			Source:      res.Source,
			Duration:    db.config.Clock().Sub(start),
			IsStale:     res.IsStale,
			CacheAge:    res.Age,
			Err:         rejectErr,
		})
		return res, finalErr
	}

	// 2. Execute action with optional per-action timeout and panic recovery.
	actCtx := ctx
	var cancel context.CancelFunc
	if db.config.ActionTimeout > 0 {
		actCtx, cancel = context.WithTimeout(ctx, db.config.ActionTimeout)
		defer cancel()
	}

	val, actErr, outcome := db.runActionSafe(ctx, actCtx, action)

	// 3. Run Data Quality Gate on live data before accepting success or writing to cache.
	if actErr == nil && db.config.Validator != nil {
		if valErr := db.runValidatorSafe(actCtx, val); valErr != nil {
			actErr = valErr
			outcome = OutcomeValidationFailure
		}
	}

	now := db.config.Clock()
	storageCtx := context.WithoutCancel(ctx)

	// 4. Atomically update state machine based on outcome.
	finalState, _ := db.afterRequest(storageCtx, adm, outcome, actErr, now)

	// 5. Handle live success: update cache (best-effort) and return fresh Result.
	if actErr == nil {
		if db.config.Cache != nil {
			_ = db.config.Cache.Save(storageCtx, db.config.CacheKey, CacheEntry[T]{
				Data:    val,
				SavedAt: now,
			})
		}
		res := Result[T]{
			Value:   val,
			Source:  SourceLive,
			IsStale: false,
			State:   finalState,
		}
		db.emitExecution(ctx, ExecutionEvent{
			BreakerName: db.config.Name,
			State:       finalState,
			Outcome:     OutcomeSuccess,
			Source:      SourceLive,
			Duration:    db.config.Clock().Sub(start),
			IsStale:     false,
		})
		return res, nil
	}

	// 6. Handle failure/timeout/validation/panic: attempt Cache -> custom fallback chain.
	res, finalErr := db.resolveFallback(ctx, actErr, finalState, now, fallback)
	db.emitExecution(ctx, ExecutionEvent{
		BreakerName: db.config.Name,
		State:       finalState,
		Outcome:     outcome,
		Source:      res.Source,
		Duration:    db.config.Clock().Sub(start),
		IsStale:     res.IsStale,
		CacheAge:    res.Age,
		Err:         actErr,
	})
	return res, finalErr
}

func (db *DataBreaker[T]) beforeRequest(ctx context.Context, now time.Time) (admission, error) {
	snap, err := db.storage.Get(ctx, db.config.Name)
	if err != nil {
		return admission{state: StateClosed}, err
	}

	// Fast path: closed state needs no write before running action.
	if snap.State == StateClosed {
		return admission{generation: snap.Generation, state: StateClosed}, nil
	}

	// Fast path: open state still within RecoveryTimeout rejects with zero writes.
	if snap.State == StateOpen && now.Sub(snap.OpenedAt) < db.config.RecoveryTimeout {
		return admission{generation: snap.Generation, state: StateOpen}, ErrCircuitOpen
	}

	// Slow path: atomic state transition (OPEN -> HALF-OPEN) and/or claiming a Half-Open probe slot.
	var transition *StateChangeEvent
	var adm admission

	updated, err := db.storage.Update(ctx, db.config.Name, func(current Snapshot) (Snapshot, error) {
		transition = nil // Reset in case Storage retries CAS loop (e.g. Redis).

		switch current.State {
		case StateClosed:
			adm = admission{generation: current.Generation, state: StateClosed}
			return current, nil

		case StateOpen:
			if now.Sub(current.OpenedAt) < db.config.RecoveryTimeout {
				adm = admission{generation: current.Generation, state: StateOpen}
				return current, ErrCircuitOpen
			}
			next := current
			next.State = StateHalfOpen
			next.Generation = current.Generation + 1
			next.HalfOpenInFlight = 1
			next.HalfOpenSuccesses = 0
			next.ConsecutiveFailures = 0
			next.ConsecutiveSuccesses = 0
			transition = &StateChangeEvent{
				BreakerName: db.config.Name,
				From:        StateOpen,
				To:          StateHalfOpen,
				Timestamp:   now,
			}
			adm = admission{generation: next.Generation, state: StateHalfOpen, wasHalfOpen: true}
			return next, nil

		case StateHalfOpen:
			if current.HalfOpenInFlight >= db.config.HalfOpenMaxRequests {
				adm = admission{generation: current.Generation, state: StateHalfOpen}
				return current, ErrTooManyRequests
			}
			next := current
			next.HalfOpenInFlight++
			adm = admission{generation: next.Generation, state: StateHalfOpen, wasHalfOpen: true}
			return next, nil

		default:
			adm = admission{generation: current.Generation, state: StateClosed}
			return current, nil
		}
	})

	if transition != nil {
		db.config.Observer.OnStateChange(ctx, *transition)
	}
	if err != nil {
		return adm, err
	}
	adm.state = updated.State
	return adm, nil
}

func (db *DataBreaker[T]) afterRequest(
	ctx context.Context,
	adm admission,
	outcome Outcome,
	actErr error,
	now time.Time,
) (State, error) {
	isSuccess := outcome == OutcomeSuccess
	shouldTrip := !isSuccess && db.config.ShouldTrip(actErr)

	// If the error shouldn't trip and this wasn't a half-open probe holding a slot, skip storage write.
	if !isSuccess && !shouldTrip && !adm.wasHalfOpen {
		snap, err := db.storage.Get(ctx, db.config.Name)
		return snap.State, err
	}

	var transition *StateChangeEvent

	updated, err := db.storage.Update(ctx, db.config.Name, func(current Snapshot) (Snapshot, error) {
		transition = nil
		next := current

		// Always release the half-open slot if this request belongs to the active half-open generation.
		if adm.wasHalfOpen && next.State == StateHalfOpen && next.Generation == adm.generation && next.HalfOpenInFlight > 0 {
			next.HalfOpenInFlight--
		}

		// Ignore outcomes belonging to an older generation (e.g., circuit was already tripped or reset).
		if next.Generation != adm.generation {
			return next, nil
		}

		if isSuccess {
			next.TotalRequests++
			next.TotalSuccesses++
			next.ConsecutiveSuccesses++
			next.ConsecutiveFailures = 0
			db.recordWindowSample(&next, now, false)

			if next.State == StateHalfOpen {
				next.HalfOpenSuccesses++
				if next.HalfOpenSuccesses >= db.config.HalfOpenSuccessThreshold {
					transition = &StateChangeEvent{
						BreakerName: db.config.Name,
						From:        StateHalfOpen,
						To:          StateClosed,
						Timestamp:   now,
					}
					next.State = StateClosed
					next.Generation++
					next.HalfOpenInFlight = 0
					next.HalfOpenSuccesses = 0
					next.ConsecutiveFailures = 0
					next.CountSamples = nil
					next.TimeBuckets = nil
				}
			}
			return next, nil
		}

		if !shouldTrip {
			return next, nil
		}

		next.TotalRequests++
		next.TotalFailures++
		next.ConsecutiveFailures++
		next.ConsecutiveSuccesses = 0
		next.LastErrorAt = now
		db.recordWindowSample(&next, now, true)

		if next.State == StateHalfOpen || (next.State == StateClosed && db.shouldOpen(next, now)) {
			transition = &StateChangeEvent{
				BreakerName: db.config.Name,
				From:        next.State,
				To:          StateOpen,
				Timestamp:   now,
			}
			next.State = StateOpen
			next.Generation++
			next.OpenedAt = now
			next.HalfOpenInFlight = 0
			next.HalfOpenSuccesses = 0
		}

		return next, nil
	})

	if transition != nil {
		db.config.Observer.OnStateChange(ctx, *transition)
	}
	if err != nil {
		return adm.state, err
	}
	return updated.State, nil
}

func (db *DataBreaker[T]) recordWindowSample(snap *Snapshot, now time.Time, failed bool) {
	switch db.config.WindowType {
	case WindowTypeCount:
		snap.CountSamples = recordCountSample(snap.CountSamples, failed, db.config.WindowSize)
	case WindowTypeTime:
		snap.TimeBuckets = recordTimeBucket(snap.TimeBuckets, now, failed, db.config.WindowDuration)
	}
}

func (db *DataBreaker[T]) shouldOpen(snap Snapshot, now time.Time) bool {
	switch db.config.WindowType {
	case WindowTypeConsecutive:
		return snap.ConsecutiveFailures >= db.config.MaxFailures
	case WindowTypeCount:
		total, failures := countWindowStats(snap.CountSamples)
		if total < db.config.MinimumRequests {
			return false
		}
		return float64(failures)/float64(total) >= db.config.FailureRateThreshold
	case WindowTypeTime:
		total, failures := timeWindowStats(snap.TimeBuckets, now, db.config.WindowDuration)
		if total < db.config.MinimumRequests {
			return false
		}
		return float64(failures)/float64(total) >= db.config.FailureRateThreshold
	default:
		return snap.ConsecutiveFailures >= db.config.MaxFailures
	}
}

type actionOutcome[T any] struct {
	val      T
	err      error
	panicked bool
}

func (db *DataBreaker[T]) runActionSafe(
	parentCtx context.Context,
	actCtx context.Context,
	action func(ctx context.Context) (T, error),
) (T, error, Outcome) {
	done := make(chan actionOutcome[T], 1)

	go func() {
		defer func() {
			if r := recover(); r != nil {
				done <- actionOutcome[T]{
					err:      &PanicError{Value: r, Stack: debug.Stack()},
					panicked: true,
				}
			}
		}()

		val, err := action(actCtx)
		done <- actionOutcome[T]{val: val, err: err}
	}()

	select {
	case out := <-done:
		if out.panicked {
			var zero T
			return zero, out.err, OutcomePanic
		}
		if out.err != nil {
			var zero T
			return zero, out.err, classifyErrorOutcome(out.err)
		}
		return out.val, nil, OutcomeSuccess

	case <-actCtx.Done():
		var zero T
		err := actCtx.Err()
		// Distinguish parent cancellation from timeout (including ActionTimeout).
		if errors.Is(parentCtx.Err(), context.Canceled) {
			return zero, parentCtx.Err(), OutcomeCanceled
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return zero, err, OutcomeTimeout
		}
		return zero, err, classifyErrorOutcome(err)
	}
}

func (db *DataBreaker[T]) runValidatorSafe(ctx context.Context, val T) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &DataQualityError{Cause: &PanicError{Value: r, Stack: debug.Stack()}}
		}
	}()
	if vErr := db.config.Validator(ctx, val); vErr != nil {
		return &DataQualityError{Cause: vErr}
	}
	return nil
}

func classifyErrorOutcome(err error) Outcome {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return OutcomeTimeout
	case errors.Is(err, context.Canceled):
		return OutcomeCanceled
	case errors.Is(err, ErrDataQuality):
		return OutcomeValidationFailure
	case errors.Is(err, ErrPanic):
		return OutcomePanic
	default:
		return OutcomeFailure
	}
}

func (db *DataBreaker[T]) resolveFallback(
	ctx context.Context,
	originErr error,
	state State,
	now time.Time,
	fallback func(ctx context.Context, err error) (T, error),
) (Result[T], error) {
	fallbackCtx := context.WithoutCancel(ctx)
	var cacheErr error

	// 1. Try stale-data CacheStore if configured.
	if db.config.Cache != nil {
		entry, err := db.config.Cache.Load(fallbackCtx, db.config.CacheKey)
		if err == nil {
			age := now.Sub(entry.SavedAt)
			if age < 0 {
				age = 0
			}
			if db.config.MaxStaleness == 0 || age <= db.config.MaxStaleness {
				return Result[T]{
					Value:     entry.Data,
					Source:    SourceCache,
					IsStale:   true,
					CachedAt:  entry.SavedAt,
					Age:       age,
					State:     state,
					OriginErr: originErr,
				}, nil
			}
			cacheErr = ErrCacheStale
		} else if !errors.Is(err, ErrCacheMiss) {
			cacheErr = err
		}
	}

	// 2. Try custom fallback function if provided.
	if fallback != nil {
		fbVal, fbErr := fallback(fallbackCtx, originErr)
		if fbErr == nil {
			return Result[T]{
				Value:     fbVal,
				Source:    SourceFallback,
				IsStale:   true,
				State:     state,
				OriginErr: originErr,
			}, nil
		}
		if cacheErr != nil {
			return Result[T]{State: state, OriginErr: originErr}, errors.Join(originErr, cacheErr, fbErr)
		}
		return Result[T]{State: state, OriginErr: originErr}, errors.Join(originErr, fbErr)
	}

	if cacheErr != nil {
		return Result[T]{State: state, OriginErr: originErr}, errors.Join(originErr, cacheErr)
	}
	return Result[T]{State: state, OriginErr: originErr}, originErr
}

func (db *DataBreaker[T]) emitExecution(ctx context.Context, ev ExecutionEvent) {
	db.config.Observer.OnExecution(ctx, ev)
}
