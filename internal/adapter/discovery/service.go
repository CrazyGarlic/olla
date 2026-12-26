package discovery

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/thushan/olla/internal/adapter/filter"
	"github.com/thushan/olla/internal/adapter/proxy/slots"
	"github.com/thushan/olla/internal/adapter/registry"
	"github.com/thushan/olla/internal/core/domain"
	"github.com/thushan/olla/internal/core/ports"
	"github.com/thushan/olla/internal/logger"
)

const (
	MaxConsecutiveFailures = 5 // Disable discovery after this many failures
	DefaultCleanupInterval = 10 * time.Minute
)

// checkWaits is how long the background check waits before looking at a box
// again: 5 s after a change, then one step longer each time the box reports the
// same as last time. It stops growing at 60 s because this check is also the
// box's heartbeat.
var checkWaits = []time.Duration{
	5 * time.Second, 10 * time.Second, 20 * time.Second, 30 * time.Second,
	40 * time.Second, 50 * time.Second, 60 * time.Second,
}

// boxCheck is one box's place in the background check schedule.
type boxCheck struct {
	due  time.Time
	seen string // what the box reported at its last check; "" if it failed
	step int    // index into the service's waits
}

// ModelDiscoveryService coordinates model discovery across all endpoints
type ModelDiscoveryService struct {
	// lastRefreshStart and lastRefresh are the latest on-demand pass; guarded
	// by pass.
	lastRefreshStart  time.Time
	client            ModelDiscoveryClient
	endpointRepo      domain.EndpointRepository
	modelRegistry     domain.ModelRegistry
	logger            logger.StyledLogger
	modelFilter       ports.Filter
	cooldowns         ports.CooldownStore // dropped marks follow each good scan; nil when unused
	stopCh            chan struct{}
	disabledEndpoints map[string]int                  // tracks consecutive failures
	endpointFilters   map[string]*domain.FilterConfig // per-endpoint filter configs
	slots             *slots.Table                    // slot-aware dispatch; nil when slots are off

	// pass is held by every discovery pass (timer, on-demand, recovery) so
	// passes never overlap and an older scan can't overwrite a newer one.
	pass chan struct{}

	// checks is the background check schedule per box URL; guarded by checksMu.
	checks      map[string]*boxCheck
	slotWarned  sync.Map // key -> true, warnings already emitted (once per box/name)
	lastRefresh []EndpointRefresh

	waits     []time.Duration
	config    DiscoveryConfig
	mu        sync.RWMutex
	checksMu  sync.Mutex
	isRunning atomic.Bool
}

// EndpointRefresh is the result of rescanning one box on demand.
type EndpointRefresh struct {
	Name  string `json:"name"`
	Error string `json:"error,omitempty"`
	OK    bool   `json:"ok"`
}

// DiscoveryConfig holds configuration for the discovery service
type DiscoveryConfig struct {
	Timeout           time.Duration // Timeout for individual discovery requests
	ConcurrentWorkers int           // Max concurrent discovery operations
	RetryAttempts     int           // Number of retry attempts for failed discoveries
	RetryBackoff      time.Duration // Backoff between retries
}

func NewModelDiscoveryService(client ModelDiscoveryClient, endpointRepo domain.EndpointRepository, modelRegistry domain.ModelRegistry, config DiscoveryConfig, logger logger.StyledLogger) *ModelDiscoveryService {
	return &ModelDiscoveryService{
		client:            client,
		endpointRepo:      endpointRepo,
		modelRegistry:     modelRegistry,
		logger:            logger,
		config:            config,
		stopCh:            make(chan struct{}),
		disabledEndpoints: make(map[string]int),
		modelFilter:       filter.NewGlobFilter(),
		endpointFilters:   make(map[string]*domain.FilterConfig),
		pass:              make(chan struct{}, 1),
		checks:            make(map[string]*boxCheck),
		waits:             checkWaits,
	}
}

// lockPass waits for the running discovery pass, if any, to finish.
func (s *ModelDiscoveryService) lockPass(ctx context.Context) error {
	select {
	case s.pass <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *ModelDiscoveryService) unlockPass() { <-s.pass }

// SetSlotTable wires the slot-aware dispatch table. Call it before the first
// DiscoverAll so the field is set before any discovery goroutine reads it.
func (s *ModelDiscoveryService) SetSlotTable(t *slots.Table) {
	s.slots = t
}

// SetCooldownStore wires the cooldown marks so a successful scan can drop the
// marks of models a box no longer lists. Call it before the first DiscoverAll.
func (s *ModelDiscoveryService) SetCooldownStore(c ports.CooldownStore) {
	s.cooldowns = c
}

// refreshLMStudioSlots reads /api/v1/models for an LM Studio box, updates the
// slot table and the box's model facts, and returns the loaded models' slot
// counts. A 404 drops the box's limits and facts; any other failure keeps the
// last known slots, drops the facts (they may be out of date) and is returned.
// Loaded names that do not match a discovered /v1/models name are flagged as
// unmatched.
func (s *ModelDiscoveryService) refreshLMStudioSlots(ctx context.Context, endpoint *domain.Endpoint, discovered []*domain.ModelInfo) (map[string]int, error) {
	if s.slots == nil {
		return nil, nil
	}

	read, err := readLMStudioSlots(ctx, endpoint)
	if err != nil {
		s.logger.WarnWithContext("Keeping previous LM Studio slot state after failed /api/v1/models read", endpoint.Name,
			logger.LogContext{DetailedArgs: []interface{}{"detailed_error", err}})
		s.slots.ForgetFacts(endpoint.URLString)
		return nil, err
	}

	if read.NotFound {
		s.warnOnce(slotWarnKey(endpoint.URLString, "not_found"),
			"LM Studio /api/v1/models returned 404; box has no limits (older than 0.4?)", nil)
		s.slots.ForgetBox(endpoint.URLString)
		return nil, nil
	}

	unmatched := unmatchedLoadedNames(read.Loaded, discovered)
	for _, name := range unmatched {
		s.warnOnce(slotWarnKey(endpoint.URLString, name),
			"LM Studio loaded model not matched to any discovered /v1/models name; box has no limit for it",
			[]interface{}{"model", name})
	}

	s.slots.SetUnmatched(endpoint.URLString, unmatched)
	s.slots.SetBox(endpoint.URLString, read.Loaded)
	s.slots.SetFacts(endpoint.URLString, read.Facts)
	return read.Loaded, nil
}

// warnOnce logs msg once per key. args are appended to the log's user args.
func (s *ModelDiscoveryService) warnOnce(key, msg string, args []interface{}) {
	if _, stored := s.slotWarned.LoadOrStore(key, struct{}{}); !stored {
		userArgs := append([]interface{}{}, args...)
		s.logger.WarnWithContext(msg, "", logger.LogContext{UserArgs: userArgs})
	}
}

// slotWarnKey builds a once-per-warning key from a box URL and a warning name.
func slotWarnKey(endpointURL, name string) string {
	return endpointURL + "\x00" + name
}

func (s *ModelDiscoveryService) Start(ctx context.Context) error {
	if !s.isRunning.CompareAndSwap(false, true) {
		return errors.New("discovery service is already running")
	}

	s.logger.Info("Initialising model discovery service",
		"first_wait", s.waits[0], "longest_wait", s.waits[len(s.waits)-1])

	go s.discoveryLoop(ctx)

	return nil
}

func (s *ModelDiscoveryService) Stop(ctx context.Context) error {
	if !s.isRunning.CompareAndSwap(true, false) {
		return nil // looks like this has stopped earlier?
	}

	s.logger.Info("Stopping model discovery service")

	close(s.stopCh)
	return nil
}

// discoveryLoop checks each box when its wait is up.
func (s *ModelDiscoveryService) discoveryLoop(ctx context.Context) {
	defer s.isRunning.Store(false)

	timer := time.NewTimer(s.untilNextCheck(time.Now()))
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stopCh:
			return
		case <-timer.C:
			s.checkDue(ctx)
			timer.Reset(s.untilNextCheck(time.Now()))
		}
	}
}

// untilNextCheck is the time until the next box is due. It is never longer
// than the first wait, so a box that has just turned healthy, or whose check
// came due while a pass was running, is picked up soon.
func (s *ModelDiscoveryService) untilNextCheck(now time.Time) time.Duration {
	s.checksMu.Lock()
	defer s.checksMu.Unlock()

	next := s.waits[0]
	for _, c := range s.checks {
		if d := c.due.Sub(now); d > 0 && d < next {
			next = d
		}
	}
	return next
}

// checkDue checks every healthy, active box whose wait is up, each on its own
// so one failing box does not stop the others.
func (s *ModelDiscoveryService) checkDue(ctx context.Context) {
	endpoints, err := s.endpointRepo.GetHealthy(ctx)
	if err != nil {
		s.LogErrorsWithContext(fmt.Errorf("failed to get healthy endpoints: %w", err))
		return
	}
	due := s.dueBoxes(s.filterActiveEndpoints(endpoints), time.Now())
	if len(due) == 0 {
		return
	}

	if err := s.lockPass(ctx); err != nil {
		return
	}
	defer s.unlockPass()

	var wg sync.WaitGroup
	for _, ep := range due {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// rescanEndpoint logs a failure and records the check either way.
			_, _ = s.rescanEndpoint(ctx, ep)
		}()
	}
	wg.Wait()
}

// dueBoxes returns the boxes whose wait is up; a box never checked is due.
func (s *ModelDiscoveryService) dueBoxes(endpoints []*domain.Endpoint, now time.Time) []*domain.Endpoint {
	s.checksMu.Lock()
	defer s.checksMu.Unlock()

	var due []*domain.Endpoint
	for _, ep := range endpoints {
		if c, ok := s.checks[ep.URLString]; !ok || !c.due.After(now) {
			due = append(due, ep)
		}
	}
	return due
}

// noteCheck records a check of one box and sets when the background check
// looks at it next. A failed check ("") counts as a change: the box's models
// are unknown, so it is looked at again soon.
func (s *ModelDiscoveryService) noteCheck(endpointURL, seen string) {
	s.checksMu.Lock()
	defer s.checksMu.Unlock()

	c, ok := s.checks[endpointURL]
	switch {
	case !ok:
		c = &boxCheck{}
		s.checks[endpointURL] = c
	case seen != "" && seen == c.seen:
		c.step = min(c.step+1, len(s.waits)-1)
	default:
		c.step = 0
	}
	c.seen = seen
	c.due = time.Now().Add(s.waits[c.step])
}

// restartChecks puts every box back to the first wait after a forced refresh.
func (s *ModelDiscoveryService) restartChecks() {
	s.checksMu.Lock()
	defer s.checksMu.Unlock()

	due := time.Now().Add(s.waits[0])
	for _, c := range s.checks {
		c.step, c.due = 0, due
	}
}

// boxSeen is what a check saw on a box, for telling whether anything changed:
// the model names with their loaded state, and how many requests each loaded
// model can run at once. It is never "", which marks a failed check.
func boxSeen(models []*domain.ModelInfo, loaded map[string]int) string {
	parts := make([]string, 0, len(models)+len(loaded))
	for _, m := range models {
		state := ""
		if m.Details != nil && m.Details.State != nil {
			state = *m.Details.State
		}
		parts = append(parts, "model\x00"+m.Name+"\x00"+state)
	}
	for name, n := range loaded {
		parts = append(parts, "loaded\x00"+name+"\x00"+strconv.Itoa(n))
	}
	sort.Strings(parts)
	return "seen\n" + strings.Join(parts, "\n")
}
func (s *ModelDiscoveryService) LogErrorsWithContext(err error) {
	userMsg := GetUserFriendlyMessage(err)
	logCtx := logger.LogContext{
		UserArgs:     []interface{}{},
		DetailedArgs: []interface{}{"detailed_error", err},
	}
	s.logger.WarnWithContext(fmt.Sprintf("Regular discovery failed (%s)", userMsg), "", logCtx)
}

// DiscoverAll discovers models from all healthy endpoints
func (s *ModelDiscoveryService) DiscoverAll(ctx context.Context) error {
	endpoints, err := s.endpointRepo.GetHealthy(ctx)
	if err != nil {
		return fmt.Errorf("failed to get healthy endpoints: %w", err)
	}

	if len(endpoints) == 0 {
		s.logger.Debug("No healthy endpoints available for discovery")
		return nil
	}

	// FIX: have to filter only active endpoitns here, otherwise we're stuck in a loop
	activeEndpoints := s.filterActiveEndpoints(endpoints)
	if len(activeEndpoints) == 0 {
		s.logger.Debug("No active endpoints available for discovery")
		return nil
	}

	s.logger.InfoWithCount("Starting model discovery on healthy endpoints", len(activeEndpoints))

	if err := s.lockPass(ctx); err != nil {
		return err
	}
	defer s.unlockPass()

	// Use worker pool for concurrent discovery
	return s.discoverConcurrently(ctx, activeEndpoints)
}

// RefreshNow rescans every configured box now, healthy or not, each on its own
// so one failing box does not stop the others, and returns once the combined
// model list is updated, with a result per box. The caller always gets a pass
// that started after it asked; callers that waited for the same running pass
// share the next one.
func (s *ModelDiscoveryService) RefreshNow(ctx context.Context) ([]EndpointRefresh, error) {
	asked := time.Now()
	if err := s.lockPass(ctx); err != nil {
		return nil, err
	}
	defer s.unlockPass()

	if s.lastRefreshStart.After(asked) {
		return append([]EndpointRefresh(nil), s.lastRefresh...), nil
	}

	start := time.Now()
	endpoints, err := s.endpointRepo.GetAll(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get endpoints: %w", err)
	}

	results := make([]EndpointRefresh, len(endpoints))
	var wg sync.WaitGroup
	for i, ep := range endpoints {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = EndpointRefresh{Name: ep.Name, OK: true}
			factsErr, err := s.rescanEndpoint(ctx, ep)
			switch {
			case err != nil:
				results[i] = EndpointRefresh{Name: ep.Name, Error: err.Error()}
			case factsErr != nil:
				results[i] = EndpointRefresh{Name: ep.Name, Error: "model facts: " + factsErr.Error()}
			}
		}()
	}
	wg.Wait()
	s.restartChecks()

	s.lastRefreshStart, s.lastRefresh = start, results
	return append([]EndpointRefresh(nil), results...), nil
}

// DiscoverEndpoint discovers models from a specific endpoint. It waits for any
// running pass so it can't overwrite a newer scan.
func (s *ModelDiscoveryService) DiscoverEndpoint(ctx context.Context, endpoint *domain.Endpoint) error {
	if err := s.lockPass(ctx); err != nil {
		return err
	}
	defer s.unlockPass()
	return s.discoverEndpoint(ctx, endpoint)
}

// discoverEndpoint is DiscoverEndpoint for a caller that holds the pass.
func (s *ModelDiscoveryService) discoverEndpoint(ctx context.Context, endpoint *domain.Endpoint) error {
	_, err := s.rescanEndpoint(ctx, endpoint)
	return err
}

// rescanEndpoint reads one box's models and registers them. factsErr is a
// failed LM Studio facts read, which does not fail the model list. Every rescan
// counts as a check of the box for the background schedule.
func (s *ModelDiscoveryService) rescanEndpoint(ctx context.Context, endpoint *domain.Endpoint) (factsErr, err error) {
	seen := ""
	defer func() { s.noteCheck(endpoint.URLString, seen) }()

	// [TF]	Note: Don't skip disabled endpoints in tests, as they might be testing re-enabling
	// 		In release, the filterActiveEndpoints in DiscoverAll handles this nicely

	discoveryCtx, cancel := context.WithTimeout(ctx, s.config.Timeout)
	defer cancel()

	models, err := s.client.DiscoverModels(discoveryCtx, endpoint)
	if err != nil {
		s.handleDiscoveryError(endpoint, err)
		return nil, err
	}

	// Reset failure count on success
	s.resetFailureCount(endpoint.URLString)

	// Apply model filtering if configured for this endpoint
	filteredModels := models
	if filterConfig := s.getEndpointFilterConfig(endpoint); filterConfig != nil {
		filteredModels, err = s.applyModelFilter(ctx, models, filterConfig)
		if err != nil {
			s.logger.ErrorWithEndpoint("Failed to apply model filter", endpoint.Name, "error", err)
			// Continue with unfiltered models rather than failing completely
			filteredModels = models
		} else if len(filteredModels) < len(models) {
			s.logger.InfoWithEndpoint("Applied model filter", endpoint.Name,
				"original_count", len(models),
				"filtered_count", len(filteredModels))
		}
	}

	// Check if registry supports endpoint registration
	if unifiedRegistry, ok := s.modelRegistry.(*registry.UnifiedMemoryModelRegistry); ok {
		// Use the new method that accepts endpoint objects
		if err := unifiedRegistry.RegisterModelsWithEndpoint(ctx, endpoint, filteredModels); err != nil {
			s.logger.ErrorWithEndpoint("Failed to register discovered models", endpoint.Name, "error", err)
			return nil, fmt.Errorf("failed to register models: %w", err)
		}
	} else {
		// Fall back to string-based registration
		if err := s.modelRegistry.RegisterModels(ctx, endpoint.URLString, filteredModels); err != nil {
			s.logger.ErrorWithEndpoint("Failed to register discovered models", endpoint.Name, "error", err)
			return nil, fmt.Errorf("failed to register models: %w", err)
		}
	}

	s.logger.InfoWithEndpoint(" ", endpoint.Name, "models", len(filteredModels))

	// A good scan is the only proof a model left the box: a failed scan returned
	// above, so it never reaches here and a cooldown mark survives it.
	s.dropGoneCooldowns(endpoint, filteredModels)

	// Slot-aware dispatch: learn how many requests this box can run at once.
	// Only LM Studio boxes expose loaded_instances; never fail discovery for it.
	var loaded map[string]int
	if endpoint.Type == domain.ProfileLmStudio {
		loaded, factsErr = s.refreshLMStudioSlots(discoveryCtx, endpoint, filteredModels)
	}
	if factsErr == nil {
		seen = boxSeen(filteredModels, loaded)
	}

	return factsErr, nil
}

// dropGoneCooldowns clears the box's cooldown marks for models its new list no
// longer has. A model still listed but not loaded keeps its mark.
func (s *ModelDiscoveryService) dropGoneCooldowns(endpoint *domain.Endpoint, listed []*domain.ModelInfo) {
	if s.cooldowns == nil {
		return
	}
	names := make([]string, 0, len(listed))
	for _, m := range listed {
		if m != nil {
			names = append(names, m.Name)
		}
	}
	if n := s.cooldowns.RetainModels(endpoint.URLString, names); n > 0 {
		s.logger.InfoWithEndpoint("Cooldown cleared, model no longer listed", endpoint.Name, "cleared", n)
	}
}

func (s *ModelDiscoveryService) discoverConcurrently(ctx context.Context, endpoints []*domain.Endpoint) error {
	workerCount := s.config.ConcurrentWorkers
	// Guard against zero from user config overrides — errgroup.SetLimit panics on <= 0.
	if workerCount <= 0 {
		s.logger.Warn("ConcurrentWorkers is zero or negative, defaulting to 1", "configured", workerCount)
		workerCount = 1
	}
	if workerCount > len(endpoints) {
		workerCount = len(endpoints)
	}

	eg, ctx := errgroup.WithContext(ctx)
	eg.SetLimit(workerCount)

	for _, ep := range endpoints {
		eg.Go(func() error {
			if err := s.discoverEndpoint(ctx, ep); err != nil && !errors.Is(err, context.Canceled) {
				return err
			}
			return nil
		})
	}

	if err := eg.Wait(); err != nil {
		return fmt.Errorf("discovery failed: %w", err)
	}

	s.logger.InfoWithCount("Finished model discovery on healthy endpoints", len(endpoints))
	return nil
}

// handleDiscoveryError processes discovery errors and manages endpoint disabling
func (s *ModelDiscoveryService) handleDiscoveryError(endpoint *domain.Endpoint, err error) {
	// Create user-friendly message for console output and detailed error for logs
	userMsg := GetUserFriendlyMessage(err)

	logCtx := logger.LogContext{
		UserArgs:     []interface{}{},
		DetailedArgs: []interface{}{"detailed_error", err},
	}

	s.logger.ErrorWithContext(fmt.Sprintf("Model discovery failed (%s)", userMsg), endpoint.Name, logCtx)

	if !IsRecoverable(err) {
		s.logger.WarnWithEndpoint("Disabling discovery for endpoint due to non-recoverable error", endpoint.Name)
		s.disableEndpoint(endpoint.URLString)
		return
	}

	s.incrementFailureCount(endpoint.URLString)

	failureCount := s.getFailureCount(endpoint.URLString)
	if failureCount >= MaxConsecutiveFailures {
		s.logger.WarnWithEndpoint("Disabling discovery for endpoint after consequent failures", endpoint.Name, "failures", failureCount)
		s.disableEndpoint(endpoint.URLString)
	}
}

// filterActiveEndpoints removes disabled endpoints from the list
func (s *ModelDiscoveryService) filterActiveEndpoints(endpoints []*domain.Endpoint) []*domain.Endpoint {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if len(s.disabledEndpoints) == 0 {
		return endpoints
	}

	active := make([]*domain.Endpoint, 0, len(endpoints))
	for _, endpoint := range endpoints {
		if failureCount, exists := s.disabledEndpoints[endpoint.URLString]; !exists || failureCount < MaxConsecutiveFailures {
			active = append(active, endpoint)
		}
	}

	return active
}

// isEndpointDisabled checks if an endpoint is disabled for discovery
func (s *ModelDiscoveryService) isEndpointDisabled(endpointURL string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	failureCount, exists := s.disabledEndpoints[endpointURL]
	return exists && failureCount >= MaxConsecutiveFailures
}

// disableEndpoint marks an endpoint as disabled for discovery
func (s *ModelDiscoveryService) disableEndpoint(endpointURL string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.disabledEndpoints[endpointURL] = MaxConsecutiveFailures
}

// incrementFailureCount increments the failure count for an endpoint
func (s *ModelDiscoveryService) incrementFailureCount(endpointURL string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.disabledEndpoints[endpointURL]++
}

// getFailureCount returns the current failure count for an endpoint
func (s *ModelDiscoveryService) getFailureCount(endpointURL string) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.disabledEndpoints[endpointURL]
}

// resetFailureCount resets the failure count for an endpoint
func (s *ModelDiscoveryService) resetFailureCount(endpointURL string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.disabledEndpoints, endpointURL)
}

// GetMetrics returns combined discovery metrics
func (s *ModelDiscoveryService) GetMetrics() DiscoveryMetrics {
	metrics := s.client.GetMetrics()

	s.mu.RLock()
	disabledCount := len(s.disabledEndpoints)
	s.mu.RUnlock()

	if disabledCount > 0 {
		if metrics.ErrorsByEndpoint == nil {
			metrics.ErrorsByEndpoint = make(map[string]int64)
		}
		metrics.ErrorsByEndpoint["_disabled_endpoints"] = int64(disabledCount)
	}

	return metrics
}

// SetEndpointFilterConfig sets a filter configuration for a specific endpoint
func (s *ModelDiscoveryService) SetEndpointFilterConfig(endpointName string, filterConfig *domain.FilterConfig) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if filterConfig != nil {
		s.endpointFilters[endpointName] = filterConfig
	} else {
		delete(s.endpointFilters, endpointName)
	}
}

// getEndpointFilterConfig retrieves the filter configuration for an endpoint
func (s *ModelDiscoveryService) getEndpointFilterConfig(endpoint *domain.Endpoint) *domain.FilterConfig {
	s.mu.RLock()
	defer s.mu.RUnlock()

	// Check by endpoint name first
	if config, exists := s.endpointFilters[endpoint.Name]; exists {
		return config
	}

	// Fallback to URL string if name doesn't match
	if config, exists := s.endpointFilters[endpoint.URLString]; exists {
		return config
	}

	// Use the endpoint's own ModelFilter if no override has been set
	if endpoint.ModelFilter != nil {
		return endpoint.ModelFilter
	}

	return nil
}

// applyModelFilter applies filtering to discovered models
func (s *ModelDiscoveryService) applyModelFilter(ctx context.Context, models []*domain.ModelInfo, filterConfig *domain.FilterConfig) ([]*domain.ModelInfo, error) {
	if filterConfig == nil || filterConfig.IsEmpty() {
		return models, nil
	}

	// Use the filter to process models
	result, err := s.modelFilter.Apply(ctx, filterConfig, models, func(item interface{}) string {
		if model, ok := item.(*domain.ModelInfo); ok {
			return model.Name
		}
		return ""
	})

	if err != nil {
		return nil, fmt.Errorf("failed to apply model filter: %w", err)
	}

	// Convert filtered results back to ModelInfo slice
	filtered := make([]*domain.ModelInfo, 0, len(result.Accepted))
	for _, item := range result.Accepted {
		if model, ok := item.(*domain.ModelInfo); ok {
			filtered = append(filtered, model)
		}
	}

	return filtered, nil
}
