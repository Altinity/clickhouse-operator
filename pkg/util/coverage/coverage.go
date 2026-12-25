// Copyright 2019 Altinity Ltd and/or its affiliates. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package coverage lets long-running binaries built with "go build -cover -covermode=atomic"
// write their coverage data while they run. Go itself writes counters only on a clean exit,
// but the operator and metrics-exporter are pods that get deleted and restarted by tests.
package coverage

import (
	"context"
	"os"
	"runtime/coverage"
	"sync"
	"time"

	log "github.com/altinity/clickhouse-operator/pkg/announcer"
)

const (
	// coverDirEnvName is the standard Go env var naming the directory for coverage data
	coverDirEnvName = "GOCOVERDIR"
	// flushIntervalEnvName overrides defaultFlushInterval, value is time.ParseDuration format
	flushIntervalEnvName = "GOCOVER_FLUSH_INTERVAL"
	defaultFlushInterval = 10 * time.Second
)

// Start flushes coverage counters into $GOCOVERDIR every $GOCOVER_FLUSH_INTERVAL
// and once more when ctx is done. wg tracks the flushing goroutine, so the caller can wait for the final flush.
// It does nothing when GOCOVERDIR is empty or the binary is not built with -cover.
func Start(ctx context.Context, wg *sync.WaitGroup) {
	dir := os.Getenv(coverDirEnvName)
	if dir == "" {
		return
	}
	if err := os.MkdirAll(dir, 0777); err != nil {
		log.Warning("coverage: unable to create %s: %v", dir, err)
		return
	}
	if err := coverage.WriteMetaDir(dir); err != nil {
		// Binary is not built with -cover, nothing to collect
		return
	}

	flushInterval := defaultFlushInterval
	if value := os.Getenv(flushIntervalEnvName); value != "" {
		if parsed, err := time.ParseDuration(value); err == nil && parsed > 0 {
			flushInterval = parsed
		}
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(flushInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				flushCoverageCounters(dir)
			case <-ctx.Done():
				flushCoverageCounters(dir)
				return
			}
		}
	}()
}

// flushCoverageCounters writes counters collected so far into a new file in dir and zeroes them,
// so that summing all the files of the dir gives exact totals.
func flushCoverageCounters(dir string) {
	if err := coverage.WriteCountersDir(dir); err != nil {
		log.Warning("coverage: unable to write counters to %s: %v", dir, err)
		return
	}
	if err := coverage.ClearCounters(); err != nil {
		log.Warning("coverage: unable to clear counters (build with -covermode=atomic): %v", err)
	}
}
