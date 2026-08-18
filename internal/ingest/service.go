// Package ingest accepts call-completion webhooks and processes them.
package ingest

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/convin/webhook-ingest/internal/stats"
	"github.com/convin/webhook-ingest/internal/store"
)

// recordingWork stands in for downloading and transcoding a recording.
const recordingWork = 50 * time.Millisecond

// Service ingests webhook deliveries.
type Service struct {
	store                  *store.Store
	cache                  *stats.Cache
	rdb                    *redis.Client
	log                    *slog.Logger
	wg                     sync.WaitGroup
	testHookRecordingStart func()
}

// New builds a Service.
func New(s *store.Store, c *stats.Cache, rdb *redis.Client, log *slog.Logger) *Service {
	return &Service{store: s, cache: c, rdb: rdb, log: log}
}

// SetTestHookRecordingStart registers an optional callback invoked when processRecording begins.
func (s *Service) SetTestHookRecordingStart(fn func()) {
	s.testHookRecordingStart = fn
}

// Stats returns the cached totals for an account.
func (s *Service) Stats(accountID string) stats.AccountStats {
	return s.cache.Get(accountID)
}

/*
// Ingest stores a delivery and kicks off processing. Processing runs
// asynchronously so the provider gets a fast acknowledgement.
func (s *Service) Ingest(ctx context.Context, evt Event) error {
	exists, err := s.store.EventExists(ctx, evt.EventID)
	if err != nil {
		return err
	}
	if exists {
		s.log.Info("duplicate delivery ignored", "event_id", evt.EventID)
		return nil
	}

	payload, err := json.Marshal(evt)
	if err != nil {
		return err
	}

	rec := store.Event{
		EventID:      evt.EventID,
		CallID:       evt.CallID,
		AccountID:    evt.AccountID,
		Status:       evt.Status,
		DurationSec:  evt.DurationSec,
		RecordingURL: evt.RecordingURL,
		OccurredAt:   evt.OccurredAt,
		Payload:      payload,
	}
	if err := s.store.InsertEvent(ctx, rec); err != nil {
		return err
	}
	if err := s.store.UpsertCall(ctx, rec); err != nil {
		return err
	}
	if err := s.store.IncrementAccountStats(ctx, rec.AccountID, rec.DurationSec); err != nil {
		return err
	}
	s.cache.Record(rec.AccountID, rec.DurationSec)

	// Recordings are slow to fetch, so that part does not block the provider.
	if rec.RecordingURL != "" {
		go func() {
			if err := s.processRecording(ctx, rec); err != nil {
				// TODO: handle
			}
		}()
	}

	return nil
}
*/

// Updated implementation for Bug 1
// Ingest stores a delivery idempotently and kicks off processing.
// Processing runs asynchronously so the provider gets a fast acknowledgement.
func (s *Service) Ingest(ctx context.Context, evt Event) error {
	payload, err := json.Marshal(evt)
	if err != nil {
		return err
	}

	rec := store.Event{
		EventID:      evt.EventID,
		CallID:       evt.CallID,
		AccountID:    evt.AccountID,
		Status:       evt.Status,
		DurationSec:  evt.DurationSec,
		RecordingURL: evt.RecordingURL,
		OccurredAt:   evt.OccurredAt,
		Payload:      payload,
	}

	inserted, err := s.store.InsertEvent(ctx, rec)
	if err != nil {
		return err
	}
	if !inserted {
		s.log.Info("duplicate delivery ignored", "event_id", evt.EventID)
		return nil
	}

	if err := s.store.UpsertCall(ctx, rec); err != nil {
		return err
	}
	if err := s.store.IncrementAccountStats(ctx, rec.AccountID, rec.DurationSec); err != nil {
		return err
	}
	s.cache.Record(rec.AccountID, rec.DurationSec)

	/*
		// Recordings are slow to fetch, so that part does not block the provider.
		if rec.RecordingURL != "" {
			go func() {
				if err := s.processRecording(ctx, rec); err != nil {
					// TODO: handle
				}
			}()
		}
	*/

	/*
		// Updated implementation for Bug 2
		// Recordings are slow to fetch, so that part does not block the provider.
		// We detach the background context from the HTTP request context so cancellation/timeout
		// of the HTTP request does not interrupt background recording processing.
		if rec.RecordingURL != "" {
			bgCtx := context.WithoutCancel(ctx)
			go func() {
				if err := s.processRecording(bgCtx, rec); err != nil {
					s.log.Error("process recording failed", "event_id", rec.EventID, "call_id", rec.CallID, "err", err)
				}
			}()
		}
	*/

	// Updated implementation for Bug 3
	// Track in-flight recording work with WaitGroup so Shutdown can wait gracefully.
	if rec.RecordingURL != "" {
		bgCtx := context.WithoutCancel(ctx)
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			if err := s.processRecording(bgCtx, rec); err != nil {
				s.log.Error("process recording failed", "event_id", rec.EventID, "call_id", rec.CallID, "err", err)
			}
		}()
	}

	return nil
}

// Shutdown waits for all active in-flight recording jobs to complete,
// or until the provided context is cancelled/timed out.
func (s *Service) Shutdown(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// processRecording downloads and transcodes the call recording, then marks
// the call as done.
func (s *Service) processRecording(ctx context.Context, rec store.Event) error {
	if s.testHookRecordingStart != nil {
		s.testHookRecordingStart()
	}
	time.Sleep(recordingWork)
	return s.store.MarkRecordingProcessed(ctx, rec.CallID)
}
