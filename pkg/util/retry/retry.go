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

package retry

import (
	"context"
	"time"

	log "github.com/altinity/clickhouse-operator/pkg/announcer"
	"github.com/altinity/clickhouse-operator/pkg/util"
)

// DefaultBackoff is the pause Retry makes after the failed attempt number try: 5s, 10s, 15s, ...
func DefaultBackoff(try int) time.Duration {
	return time.Duration(try*5) * time.Second
}

// Retry retries specified function
func Retry(ctx context.Context, tries int, desc string, a log.Announcer, f func() error) error {
	return RetryWithBackoff(ctx, tries, DefaultBackoff, desc, a, f)
}

// RetryWithBackoff retries specified function, pausing backoff(try) after the failed attempt number try
func RetryWithBackoff(ctx context.Context, tries int, backoff func(try int) time.Duration, desc string, a log.Announcer, f func() error) error {
	var err error
	for try := 1; try <= tries; try++ {
		if util.IsContextDone(ctx) {
			a.Info("ctx is done")
			return nil
		}
		// Do useful things
		err = f()

		if err == nil {
			// All ok, no need to retry more
			if try > 1 {
				// Done, but after some retries, this is not 'clean'
				a.Info("DONE attempt %d of %d: %s", try, tries, desc)
			}
			return nil
		}

		if try < tries {
			// Try failed, need to sleep and retry
			pause := backoff(try)
			a.Info("FAILED attempt %d of %d, sleep %s and retry: %s", try, tries, pause, desc)
			util.WaitContextDoneOrTimeout(ctx, pause)
		} else if tries == 1 {
			// On single try do not put so much emotion. It just failed and user is not intended to retry
			a.Warning("FAILED single try. No retries will be made for %s", desc)
		} else {
			// On last try no need to wait more
			a.Warning("FAILED AND ABORT. All %d attempts: %s", tries, desc)
		}
	}

	return err
}
