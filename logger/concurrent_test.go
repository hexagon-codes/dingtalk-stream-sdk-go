package logger

import (
	"sync"
	"testing"
)

func TestLoggerMayBeSharedByIndependentClients(t *testing.T) {
	previous := GetLogger()
	defer SetLogger(previous)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); <-start; SetLogger(&doNothingLogger{}); GetLogger().Infof("local") }()
	}
	close(start)
	wg.Wait()
}
