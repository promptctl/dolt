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
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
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
	// Stdout and Stderr override output destinations. If both are nil, output is captured and returned.
	Stdout io.Writer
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

// Run executes "git <args...>" with GIT_DIR set. When Stdout/Stderr are not supplied
// it returns git's stdout alone on success, so that a warning git prints to stderr
// while succeeding cannot corrupt output that callers parse. On failure it returns
// stdout followed by stderr, which is also what the error carries.
func (r *Runner) Run(ctx context.Context, opts RunOptions, args ...string) ([]byte, error) {
	// Capture output unless caller provided destinations.
	var capturedOut, capturedErr bytes.Buffer
	stdout, stderr := opts.Stdout, opts.Stderr
	switch {
	case stdout == nil && stderr == nil:
		stdout, stderr = &capturedOut, &capturedErr
	case stderr == nil:
		// Reasonable default: if only Stdout is set, send stderr there too.
		stderr = stdout
	}

	err := r.command(ctx, opts, args).Run(stdout, stderr)
	if err == nil {
		return capturedOut.Bytes(), nil
	}
	out := append(capturedOut.Bytes(), capturedErr.Bytes()...)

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
	return out, gitauth.NormalizeError(ctx, cerr, out)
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
		ctx:    ctx,
		r:      stdout,
		stderr: &stderr,
		args:   append([]string(nil), args...),
		dir:    opts.Dir,
	}, nil
}

type cmdReadCloser struct {
	// ctx is the context the command was started with, so Close can tell a
	// cancellation from a git failure.
	ctx    context.Context
	r      io.ReadCloser
	stderr *bytes.Buffer
	args   []string
	dir    string
	// ended is set once a Read returns an error: io.EOF, or the error git's
	// run ended with. Only then is all of git's output read.
	ended bool
}

func (c *cmdReadCloser) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if err != nil {
		c.ended = true
	}
	return n, err
}

func (c *cmdReadCloser) Close() error {
	err := c.r.Close()
	// A close before git's output ended cuts a git that is still writing,
	// which then dies of the closed pipe: the caller chose that ending, so it
	// is not git's failure. Reading our own flag is portable, while the exit
	// names the broken pipe only on Unix.
	if err == nil || !c.ended {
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
	return gitauth.NormalizeError(c.ctx, cerr, cerr.Output)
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
