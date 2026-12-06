// Copyright 2026 Dolthub, Inc.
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

// NOTICE (Apache License 2.0, section 4(b)): this file was modified in 2026 by
// Brandon Fryslie for the links-issue-tracker (`lit`) project. It is not the
// upstream github.com/dolthub/dolt version. What changed, why, and what would
// let the change be dropped are recorded in the patch ledger that
// README.lit-fork.md at the root of this fork points to.

package git

import (
	"context"
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// readHelperPid waits for the holdpipe helper to record its pid in |path| and
// arranges for it to be killed when the test ends.
func readHelperPid(t *testing.T, path string) int {
	t.Helper()

	deadline := time.Now().Add(20 * time.Second)
	for {
		b, err := os.ReadFile(path)
		if err == nil && len(b) > 0 {
			pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
			if err != nil {
				t.Fatalf("bad pid file %q: %v", string(b), err)
			}
			t.Cleanup(func() {
				if p, err := os.FindProcess(pid); err == nil {
					_ = p.Kill()
				}
			})
			return pid
		}
		if time.Now().After(deadline) {
			t.Fatalf("helper never recorded its pid at %s", path)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A warning git prints to stderr while succeeding must not reach callers that
// parse stdout.
func TestRunner_RunReturnsOnlyStdoutOnSuccess(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/12488
	out, err := helperCommandRunner(t).Run(context.Background(), RunOptions{}, "warnsize")
	if err != nil {
		t.Fatal(err)
	}
	if string(out) != "321\n" {
		t.Fatalf("got %q, want only stdout", out)
	}
}

// Splitting stdout from stderr for the success case must not cost a failure
// either stream: error matching reads both from the CmdError.
func TestRunner_RunFailureCarriesStdoutThenStderr(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/12488
	out, err := helperCommandRunner(t).Run(context.Background(), RunOptions{}, "warnfail")
	var cerr *CmdError
	if !errors.As(err, &cerr) {
		t.Fatalf("expected a CmdError, got %v", err)
	}
	const want = "out\nfatal: boom\n"
	if string(out) != want || string(cerr.Output) != want {
		t.Fatalf("output %q / error output %q, want %q", out, cerr.Output, want)
	}
}
