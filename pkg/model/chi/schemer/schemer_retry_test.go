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

package schemer

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"
)

// The peer schema read retries pause 5s and 10s in production. No test needs those pauses.
func TestMain(m *testing.M) {
	schemaReadRetryBackoff = func(int) time.Duration { return 0 }
	os.Exit(m.Run())
}

// A transient peer read failure, such as Code 516 while a users.d ConfigMap update is still
// propagating, must be retried instead of aborting the migration.
func TestPeerSchemaReadRetriesTransientFailure(t *testing.T) {
	attempts := 0
	err := retryPeerSchemaRead(context.Background(), func() error {
		attempts++
		if attempts == 1 {
			return errors.New("Code: 516. DB::Exception: clickhouse_operator: Authentication failed")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("expected success after a retry, got %v", err)
	}
	if attempts != 2 {
		t.Fatalf("expected 2 attempts, got %d", attempts)
	}
}

// When every attempt fails, the last error must still be returned after exactly 3 attempts.
func TestPeerSchemaReadReturnsErrorAfterThreeFailures(t *testing.T) {
	readErr := errors.New("Code: 516. DB::Exception: clickhouse_operator: Authentication failed")
	attempts := 0
	err := retryPeerSchemaRead(context.Background(), func() error {
		attempts++
		return readErr
	})
	if !errors.Is(err, readErr) {
		t.Fatalf("expected the read error, got %v", err)
	}
	if attempts != schemaReadRetryAttempts {
		t.Fatalf("expected %d attempts, got %d", schemaReadRetryAttempts, attempts)
	}
}
