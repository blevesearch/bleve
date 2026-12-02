//  Copyright (c) 2026 Couchbase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// 		http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package scorch

import (
	"sync"
	"sync/atomic"
	"time"

	index "github.com/blevesearch/bleve_index_api"
	segment "github.com/blevesearch/scorch_segment_api/v2"
)

var (
	// LongSegmentMaxBytes closes the open segment once the documents folded
	// into it total this many bytes.
	LongSegmentMaxBytes = 16 * 1024 * 1024

	// LongSegmentMaxAge closes the open segment after this long regardless of
	// size
	LongSegmentMaxAge = 100 * time.Millisecond

	// LongSegmentFlushQueue bounds how many closed segments may await the
	// flusher.
	LongSegmentFlushQueue = 2
)

// pendingSegment is a segment under construction, fed by several batches.
type pendingSegment struct {
	builder segment.StreamingSegmentBuilder

	// ids accumulated across every batch folded in, including deletions. This
	// is what the single obsoletes walk consumes at close.
	ids []string

	// idSet detects an id arriving twice. A batch that updates or deletes a
	// document already in the OPEN segment cannot be resolved by the obsoletes
	// walk, which only sees segments at root, so it forces a flush first.
	idSet map[string]struct{}

	// internal ops merged across batches; later batches win
	internal map[string][]byte

	callbacks []index.BatchCallback

	// docBytes is the summed wire size of every mutation folded in
	docBytes uint64
	openedAt time.Time

	// barrier marks a sentinel rather than a real segment: the flusher closes
	// it instead of flushing. The queue is FIFO with one consumer, so by the
	// time it is closed every segment dispatched before it is introduced.
	barrier chan struct{}

	// Set by the builder goroutine under LongSegmentParallelBuild; builtCh is
	// closed when the other three are readable.
	built      segment.Segment
	builtBytes uint64
	builtErr   error
	builtCh    chan struct{}
}

func newPendingSegment(b segment.StreamingSegmentBuilder) *pendingSegment {
	return &pendingSegment{
		builder:  b,
		idSet:    make(map[string]struct{}),
		internal: map[string][]byte{},
		openedAt: time.Now(),
	}
}

// conflicts reports whether any of these ids is already in the open segment.
func (p *pendingSegment) conflicts(ids []string) bool {
	for _, id := range ids {
		if _, exists := p.idSet[id]; exists {
			return true
		}
	}
	return false
}

func (p *pendingSegment) absorb(ids []string, internal map[string][]byte,
	cb index.BatchCallback) {
	for _, id := range ids {
		p.ids = append(p.ids, id)
		p.idSet[id] = struct{}{}
	}
	for k, v := range internal {
		p.internal[k] = v
	}
	if cb != nil {
		p.callbacks = append(p.callbacks, cb)
	}
}

func (p *pendingSegment) full() bool {
	return p.docBytes >= uint64(LongSegmentMaxBytes) ||
		time.Since(p.openedAt) >= LongSegmentMaxAge
}

// combinedCallback fans a single persisted notification out to every batch
// that contributed to the segment.
func (p *pendingSegment) combinedCallback() index.BatchCallback {
	if len(p.callbacks) == 0 {
		return nil
	}
	cbs := p.callbacks
	return func(err error) {
		for _, cb := range cbs {
			cb(err)
		}
	}
}

// pendingSegmentState lives on Scorch.
type pendingSegmentState struct {
	m   sync.Mutex
	cur *pendingSegment

	// flushCh carries closed segments to pendingFlushLoop.
	flushCh chan *pendingSegment
}

// batchIntoPendingSegment folds one batch into the open segment instead of
// building and introducing a segment of its own. The segment is closed, walked
// and introduced only when it fills up, ages out, or an id collides.
func (s *Scorch) batchIntoPendingSegment(plugin segment.StreamingSegmentPlugin,
	batch *index.Batch, ids []string, numUpdates, numDeletes,
	numPlainTextBytes uint64, resultChan chan index.Document,
	start time.Time) error {

	// Drain analysis first
	analysed := make([]index.Document, 0, numUpdates)
	var totalAnalysisSize int
	var itemsDeQueued uint64
	for itemsDeQueued < numUpdates {
		result := <-resultChan
		resultSize := result.Size()
		if result.Indexed() {
			atomic.AddUint64(&s.stats.TotMutationsFiltered, 1)
		}
		atomic.AddUint64(&s.iStats.analysisBytesAdded, uint64(resultSize))
		totalAnalysisSize += resultSize
		analysed = append(analysed, result)
		itemsDeQueued++
	}
	close(resultChan)
	defer atomic.AddUint64(&s.iStats.analysisBytesRemoved, uint64(totalAnalysisSize))
	atomic.AddUint64(&s.stats.TotAnalysisTime, uint64(time.Since(start)))

	indexStart := time.Now()

	var toFlush *pendingSegment
	var err error

	s.pending.m.Lock()
	// An id already in the open segment cannot be superseded by the obsoletes
	// walk, which only sees segments at root. Close first, then start fresh.
	if s.pending.cur != nil && s.pending.cur.conflicts(ids) {
		toFlush = s.pending.cur
		s.pending.cur = nil
		atomic.AddUint64(&s.stats.TotPendingSegmentFlushOnConflict, 1)
	}
	if s.pending.cur == nil {
		var b segment.StreamingSegmentBuilder
		b, err = plugin.NewStreamingSegment(s.segmentConfig)
		if err != nil {
			s.pending.m.Unlock()
			return err
		}
		s.pending.cur = newPendingSegment(b)
	}
	cur := s.pending.cur
	if err = cur.builder.AddDocuments(analysed); err != nil {
		s.pending.cur = nil
		s.pending.m.Unlock()
		return err
	}
	cur.docBytes += batch.ReceivedBytes
	cur.absorb(ids, batch.InternalOps, batch.PersistedCallback())

	if toFlush == nil && cur.full() {
		toFlush = cur
		s.pending.cur = nil
		atomic.AddUint64(&s.stats.TotPendingSegmentFlushOnFull, 1)
	}
	s.pending.m.Unlock()

	// release our references before the (possibly blocking) introduction
	for i := range analysed {
		analysed[i] = nil
	}
	for k := range batch.IndexOps {
		batch.IndexOps[k] = nil
	}

	if toFlush != nil {
		if err = s.dispatchPendingSegment(toFlush); err != nil {
			return err
		}
	}

	atomic.AddUint64(&s.stats.TotIndexTime, uint64(time.Since(indexStart)))
	atomic.AddUint64(&s.stats.TotUpdates, numUpdates)
	atomic.AddUint64(&s.stats.TotDeletes, numDeletes)
	atomic.AddUint64(&s.stats.TotBatches, 1)
	atomic.AddUint64(&s.stats.TotIndexedPlainTextBytes, numPlainTextBytes)
	return nil
}

// dispatchPendingSegment gets a closed segment flushed, on the flusher when one
// is running and on the caller's goroutine otherwise. The caller is normally a
// cbft batch worker, so whatever it waits on, ingest waits on too.
func (s *Scorch) dispatchPendingSegment(p *pendingSegment) error {
	ch := s.pending.flushCh
	if ch == nil {
		return s.flushPendingSegment(p)
	}
	select {
	case ch <- p:
	case <-s.closeCh:
		// the flusher may already be gone; close it here rather than lose it
		return s.flushPendingSegment(p)
	}
	return nil
}

// pendingFlushLoop closes segments handed to it by the batch workers and by
// pendingSegmentLoop. A close costs ~127 ms at 100M, and keeping it off the
// batch worker matters because that worker's channel send happens on the DCP
// reader goroutine: a close there is time the stream is not read.
//
// ONE flusher, deliberately: segments are introduced in the order they closed,
// so an id written into segment N and rewritten into N+1 still resolves.
func (s *Scorch) pendingFlushLoop() {
	defer s.asyncTasks.Done()

	flush := func(p *pendingSegment) {
		if p.barrier != nil {
			close(p.barrier)
			return
		}
		if err := s.flushPendingSegment(p); err != nil {
			s.fireAsyncError(err)
		}
	}
	for {
		select {
		case p := <-s.pending.flushCh:
			flush(p)
		case <-s.closeCh:
			// drain what is already queued before leaving, otherwise those
			// documents vanish the way a missing pendingSegmentLoop lost a
			// trailing segment and reported success
			for {
				select {
				case p := <-s.pending.flushCh:
					flush(p)
				default:
					return
				}
			}
		}
	}
}

// waitPendingFlushes blocks until every segment dispatched so far has been
// introduced.
func (s *Scorch) waitPendingFlushes() {
	if s.pending.flushCh == nil {
		return
	}
	done := make(chan struct{})
	select {
	case s.pending.flushCh <- &pendingSegment{barrier: done}:
	case <-s.closeCh:
		return
	}
	select {
	case <-done:
	case <-s.closeCh:
	}
}

// flushPendingSegment closes the segment and runs the single obsoletes walk and
// introduction for every batch that contributed to it.
func (s *Scorch) flushPendingSegment(p *pendingSegment) error {
	newSegment, bufBytes, err := p.builder.Done()
	if err != nil {
		return err
	}

	if segB, ok := newSegment.(segment.DiskStatsReporter); ok {
		atomic.AddUint64(&s.stats.TotBytesWrittenAtIndexTime, segB.BytesWritten())
	}
	atomic.AddUint64(&s.iStats.newSegBufBytesAdded, bufBytes)

	err = s.prepareSegment(newSegment, p.ids, p.internal, p.combinedCallback())
	if err != nil {
		if newSegment != nil {
			_ = newSegment.Close()
		}
		atomic.AddUint64(&s.stats.TotOnErrors, 1)
	}

	return err
}

// flushPendingSegmentIfAny closes any open segment, e.g. on Close().
func (s *Scorch) flushPendingSegmentIfAny() error {
	s.pending.m.Lock()
	p := s.pending.cur
	s.pending.cur = nil
	s.pending.m.Unlock()
	if p == nil {
		return nil
	}
	// dispatch, not flush: anything already queued must be introduced first.
	// The caller is responsible for draining -- see Scorch.Close.
	return s.dispatchPendingSegment(p)
}

// pendingSegmentLoop closes the open segment once it has aged out.
func (s *Scorch) pendingSegmentLoop() {
	defer s.asyncTasks.Done()

	// check several times per max-age window so visibility lag is bounded by
	// roughly LongSegmentMaxAge rather than a multiple of it.
	interval := LongSegmentMaxAge / 4
	if interval < 10*time.Millisecond {
		interval = 10 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-s.closeCh:
			return
		case <-ticker.C:
			s.pending.m.Lock()
			p := s.pending.cur
			if p == nil || !p.full() {
				s.pending.m.Unlock()
				continue
			}
			s.pending.cur = nil
			s.pending.m.Unlock()

			atomic.AddUint64(&s.stats.TotPendingSegmentFlushOnAge, 1)
			if err := s.dispatchPendingSegment(p); err != nil {
				atomic.AddUint64(&s.stats.TotOnErrors, 1)
			}
		}
	}
}
