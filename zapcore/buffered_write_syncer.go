package zapcore

import (
	"sync"
	"time"

	"go.uber.org/zap/internal/zapio"
)

// BufferedWriteSyncer is a WriteSyncer that buffers writes in memory.
// ... (existing implementation details) ...

type BufferedWriteSyncer struct {
	WS WriteSyncer
	Size int
	FlushInterval time.Duration

	mu sync.Mutex
	buf []byte
	stop chan struct{}
	stopped bool
	wg sync.WaitGroup
}

func (s *BufferedWriteSyncer) Stop() error {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return nil
	}
	s.stopped = true
	close(s.stop)
	s.mu.Unlock()

	s.wg.Wait()

	s.mu.Lock()
	defer s.mu.Unlock()
	return s.flushLocked()
}

func (s *BufferedWriteSyncer) start() {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ticker := time.NewTicker(s.FlushInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				s.Sync()
			case <-s.stop:
				return
			}
		}
	}()
}