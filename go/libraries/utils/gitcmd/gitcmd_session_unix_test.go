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

// NOTICE (Apache License 2.0, section 4(b)): this file is not part of upstream
// github.com/dolthub/dolt; it was added in 2026 by Brandon Fryslie for the
// links-issue-tracker (`lit`) project. What it adds, why, and what would let
// it be dropped are recorded in the patch ledger that README.lit-fork.md at
// the root of this fork points to.

//go:build !windows

package gitcmd

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

const reportSessionEnv = "GITCMD_TEST_REPORT_SESSION"

// TestMain lets this test binary stand in for a process git starts: run with
// reportSessionEnv set, it prints its session id and exits.
func TestMain(m *testing.M) {
	if os.Getenv(reportSessionEnv) != "" {
		sid, err := unix.Getsid(0)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		fmt.Print(sid)
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// What git starts (ssh, a credential helper, an alias) runs in a session other
// than its caller's, so it has no controlling terminal to prompt on.
func TestGitRunsOutsideItsCallersSession(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not available")
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ours, err := unix.Getsid(0)
	if err != nil {
		t.Fatal(err)
	}
	cmd := Command(context.Background(), Spec{
		Dir: t.TempDir(),
		Env: append(os.Environ(), reportSessionEnv+"=1", "HOME="+t.TempDir()),
	}, "-c", "alias.session=!"+strconv.Quote(self), "session")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("git session alias: %v", err)
	}
	theirs, err := strconv.Atoi(strings.TrimSpace(string(out)))
	if err != nil {
		t.Fatalf("session report %q: %v", out, err)
	}
	if theirs == ours {
		t.Fatalf("git's child runs in the caller's session %d; want a session of its own", ours)
	}
}
