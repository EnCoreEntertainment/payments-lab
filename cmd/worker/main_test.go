package main

import (
	"sync"
	"testing"
	"time"
)

func TestWaitGroupWithTimeout(t *testing.T) {
	var doneWG sync.WaitGroup
	doneWG.Add(1)
	go func() {
		time.Sleep(10 * time.Millisecond)
		doneWG.Done()
	}()
	if !waitGroupWithTimeout(&doneWG, time.Second) {
		t.Fatalf("expected wait group to finish before timeout")
	}

	var blockedWG sync.WaitGroup
	blockedWG.Add(1)
	defer blockedWG.Done()
	if waitGroupWithTimeout(&blockedWG, 20*time.Millisecond) {
		t.Fatalf("expected wait group to time out")
	}
}
