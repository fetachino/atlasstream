package store

import (
	"context"
	"testing"
	"time"
)

func TestIntegrationAdvisoryLockElectsOneOwner(t *testing.T) {
	st := integrationStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	release, acquired, err := st.TryAdvisoryLock(ctx, ReconcilerLockKey)
	if err != nil {
		t.Fatalf("first acquire: %v", err)
	}
	if !acquired {
		t.Fatal("first acquire was not granted")
	}
	t.Cleanup(func() {
		if release != nil {
			release()
		}
	})

	_, second, err := st.TryAdvisoryLock(ctx, ReconcilerLockKey)
	if err != nil {
		t.Fatalf("second acquire: %v", err)
	}
	if second {
		t.Fatal("second concurrent acquire was granted")
	}

	release()
	release = nil
	releaseAgain, third, err := st.TryAdvisoryLock(ctx, ReconcilerLockKey)
	if err != nil {
		t.Fatalf("acquire after release: %v", err)
	}
	if !third {
		t.Fatal("lock was not reusable after release")
	}
	releaseAgain()
}
