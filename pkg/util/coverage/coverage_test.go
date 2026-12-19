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

package coverage

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestStart_NoGoCoverDir verifies Start is a silent no-op when GOCOVERDIR is not set.
func TestStart_NoGoCoverDir(t *testing.T) {
	t.Setenv(coverDirEnvName, "")
	var wg sync.WaitGroup
	Start(context.Background(), &wg)
	wg.Wait()
}

// TestStart_NotBuiltWithCover verifies nothing is written when the binary is not built with -cover.
// Go test binaries never have the runtime/coverage data available, so this test binary stands for such a binary.
func TestStart_NotBuiltWithCover(t *testing.T) {
	dir := t.TempDir()
	t.Setenv(coverDirEnvName, dir)

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	Start(ctx, &wg)
	cancel()
	wg.Wait()

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries)
}

// TestStart_BuiltWithCover builds a tiny binary with -cover -covermode=atomic, runs it with GOCOVERDIR
// and verifies the meta and counters files are written by the final flush on shutdown.
func TestStart_BuiltWithCover(t *testing.T) {
	goBinary, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go toolchain is not available")
	}
	binary := filepath.Join(t.TempDir(), "flushapp")
	build := exec.Command(goBinary, "build", "-cover", "-covermode=atomic", "-o", binary, "./testdata/flushapp")
	output, err := build.CombinedOutput()
	require.NoError(t, err, string(output))

	dir := filepath.Join(t.TempDir(), "nested")
	run := exec.Command(binary)
	run.Env = append(os.Environ(), coverDirEnvName+"="+dir)
	output, err = run.CombinedOutput()
	require.NoError(t, err, string(output))

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	var meta, counters int
	for _, entry := range entries {
		switch {
		case strings.HasPrefix(entry.Name(), "covmeta."):
			meta++
		case strings.HasPrefix(entry.Name(), "covcounters."):
			counters++
		}
	}
	require.Equal(t, 1, meta, "meta files")
	require.GreaterOrEqual(t, counters, 1, "counters files")
}
