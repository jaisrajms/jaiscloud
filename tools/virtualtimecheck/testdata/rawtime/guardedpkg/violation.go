package guardedpkg

import (
	"time"

	"jaiscloud/internal/clock"
)

func RawNow() time.Time { return time.Now() }

func RawTimer() *time.Timer { return time.NewTimer(time.Second) }

func ResetClock() { clock.SetGlobalClock(nil) }
