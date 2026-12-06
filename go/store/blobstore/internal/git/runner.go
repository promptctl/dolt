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

// Package git provides helpers for invoking git plumbing commands against a bare
// repository or .git directory without a working tree checkout.
package git

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"

	"github.com/dolthub/dolt/go/libraries/utils/gitauth"
	"github.com/dolthub/dolt/go/libraries/utils/gitcmd"
)

const maxCapturedOutputBytes = 64 * 1024

// Runner executes git commands with GIT_DIR set (and optionally GIT_INDEX_FILE).
// It is intended for git plumbing usage and should not require a working tree.
type Runner struct {
	gitDir string
	// extraEnv is appended to os.Environ() for every command.
	extraEnv []string
}

// NewRunner creates a Runner using the git binary on PATH.
func NewRunner(gitDir string) (*Runner, error) {
	if _, err := exec.LookPath("git"); err != nil {
		return nil, fmt.Errorf("git not found on PATH: %w", err)
	}
	return &Runner{gitDir: gitDir}, nil
}

// WithExtraEnv returns a copy of r that appends env entries (e.g. "K=V") to all commands.
func (r *Runner) WithExtraEnv(env ...string) *Runner {
	cp := *r
	cp.extraEnv = append(append([]string(nil), r.extraEnv...), env...)
	return &cp
}

// RunOptions control a single git invocation.
type RunOptions struct {
	// Dir is the working directory for the git process. Optional.
	Dir string
	// IndexFile sets GIT_INDEX_FILE for the git process. Optional.
	IndexFile string
	// Stdin provides stdin to the git process. Optional.
	Stdin io.Reader
	// Stderr also receives the command's stderr, for a caller that reads
	// what git reports there on success. Optional.
	Stderr io.Writer
	// Env is appended to the process environment.
	Env []string
}

// CmdError represents a failed git invocation with captured output.
type CmdError struct {
	Args     []string
	Dir      string
	ExitCode int
	Output   []byte
	Cause    error
}

func (e *CmdError) Error() string {
	var b strings.Builder
	b.WriteString("git command failed")
	if e.ExitCode != 0 {
		b.WriteString(fmt.Sprintf(" (exit %d)", e.ExitCode))
	}
	if len(e.Args) > 0 {
		b.WriteString("\ncommand: git ")
		b.WriteString(strings.Join(e.Args, " "))
	}
	if e.Dir != "" {
		b.WriteString("\ndir: ")
		b.WriteString(e.Dir)
	}
	b.WriteString("\noutput:\n")
	b.WriteString(formatOutput(e.Output))
	if e.Cause != nil {
		b.WriteString("\nerror: ")
		b.WriteString(e.Cause.Error())
	}
	return b.String()
}

func (e *CmdError) Unwrap() error { return e.Cause }

// OutputText is the command's captured output as Error prints it: trailing
// newlines trimmed and capped at its last maxCapturedOutputBytes.
func (e *CmdError) OutputText() string { return formatOutput(e.Output) }

// Run executes "git <args...>" with GIT_DIR set and returns its stdout.
// [LAW:parse-dont-validate] stdout alone is what a caller parses — an object
// id, a listing — so a warning git prints on stderr never becomes part of
// one. stderr goes to opts.Stderr, and with stdout into the CmdError of a run
// that fails.
func (r *Runner) Run(ctx context.Context, opts RunOptions, args ...string) ([]byte, error) {
	var stdout, stderr bytes.Buffer
	err := r.command(ctx, opts, args).Run(&stdout, io.MultiWriter(&stderr, cmp.Or(opts.Stderr, io.Discard)))
	if err == nil {
		return stdout.Bytes(), nil
	}
	out := slices.Concat(stdout.Bytes(), stderr.Bytes())

	exitCode := 0
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		exitCode = ee.ExitCode()
	}
	cerr := &CmdError{
		Args:     append([]string(nil), args...),
		Dir:      opts.Dir,
		ExitCode: exitCode,
		Output:   out,
		Cause:    err,
	}
	return stdout.Bytes(), gitauth.NormalizeError(cerr, out)
}

// Start starts "git <args...>" and returns a ReadCloser for stdout. Close
// waits for git, so call it even when bailing early, and returns how git ended.
func (r *Runner) Start(ctx context.Context, opts RunOptions, args ...string) (io.ReadCloser, error) {
	// Capture stderr into a buffer so failures have actionable output.
	var stderr bytes.Buffer
	stdout, err := r.command(ctx, opts, args).Stream(&stderr)
	if err != nil {
		return nil, err
	}
	return &cmdReadCloser{
		r:      stdout,
		stderr: &stderr,
		args:   append([]string(nil), args...),
		dir:    opts.Dir,
	}, nil
}

type cmdReadCloser struct {
	r      io.ReadCloser
	stderr *bytes.Buffer
	args   []string
	dir    string
}

func (c *cmdReadCloser) Read(p []byte) (int, error) { return c.r.Read(p) }

func (c *cmdReadCloser) Close() error {
	err := c.r.Close()
	if err == nil {
		return nil
	}
	exitCode := 0
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		exitCode = ee.ExitCode()
	}
	cerr := &CmdError{
		Args:     c.args,
		Dir:      c.dir,
		ExitCode: exitCode,
		Output:   c.stderr.Bytes(),
		Cause:    err,
	}
	return gitauth.NormalizeError(cerr, cerr.Output)
}

// command builds "git <args...>" for Run and Start, through gitcmd, the one
// way lit and Dolt start git.
func (r *Runner) command(ctx context.Context, opts RunOptions, args []string) *gitcmd.Cmd {
	return gitcmd.Command(ctx, gitcmd.Spec{Dir: opts.Dir, Env: r.env(opts), Stdin: opts.Stdin}, args...)
}

func (r *Runner) env(opts RunOptions) []string {
	env := append([]string(nil), os.Environ()...)
	env = append(env, "GIT_DIR="+r.gitDir)
	// Force English output so error-message parsing (e.g. isRemoteRefNotFoundErr)
	// works regardless of the user's locale.
	env = append(env, "LC_ALL=C")
	if opts.IndexFile != "" {
		env = append(env, "GIT_INDEX_FILE="+opts.IndexFile)
	}
	env = append(env, r.extraEnv...)
	env = append(env, opts.Env...)
	return env
}

func formatOutput(out []byte) string {
	if len(out) == 0 {
		return "(no output)"
	}
	if len(out) <= maxCapturedOutputBytes {
		return strings.TrimRight(string(out), "\n")
	}
	trimmed := out[len(out)-maxCapturedOutputBytes:]
	return fmt.Sprintf("... (truncated; showing last %d bytes)\n%s", maxCapturedOutputBytes, strings.TrimRight(string(trimmed), "\n"))
}
