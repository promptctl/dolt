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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
)

// GitAPIImpl implements GitAPI using the git CLI plumbing commands, via Runner.
// It supports reads and writes (temporary index via GIT_INDEX_FILE)
// without requiring a working tree checkout.
type GitAPIImpl struct {
	r *Runner
	// noWriteFetchHeadUnsupported indicates whether git lacks the flag.
	noWriteFetchHeadUnsupported atomic.Bool
}

var _ GitAPI = (*GitAPIImpl)(nil)

func NewGitAPIImpl(r *Runner) *GitAPIImpl {
	return &GitAPIImpl{r: r}
}

func (a *GitAPIImpl) TryResolveRefCommit(ctx context.Context, ref string) (oid OID, ok bool, err error) {
	out, err := a.r.Run(ctx, RunOptions{}, "rev-parse", "--verify", "--quiet", ref+"^{commit}")
	if err == nil {
		s := strings.TrimSpace(string(out))
		if s == "" {
			// Shouldn't happen, but treat as missing.
			return "", false, nil
		}
		return OID(s), true, nil
	}

	if isRefNotFoundErr(err) {
		return "", false, nil
	}
	return "", false, err
}

func (a *GitAPIImpl) ResolveRefCommit(ctx context.Context, ref string) (OID, error) {
	oid, ok, err := a.TryResolveRefCommit(ctx, ref)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", &RefNotFoundError{Ref: ref}
	}
	return oid, nil
}

func (a *GitAPIImpl) ListTreeRecursive(ctx context.Context, commit OID) ([]TreeEntry, error) {
	// Include trees (-t) so callers can resolve directory paths as tree objects.
	// Recurse (-r) so we get a full snapshot in one invocation, carry each
	// blob's size (-l) so no caller has to ask git for it one object at a time,
	// and NUL-terminate entries (-z) so names arrive unquoted.
	out, err := a.r.Run(ctx, RunOptions{}, "ls-tree", "-r", "-t", "-l", "-z", commit.String()+"^{tree}")
	if err != nil {
		return nil, err
	}
	records := strings.Split(strings.TrimSuffix(string(out), "\x00"), "\x00")
	if len(records) == 1 && records[0] == "" {
		return nil, nil
	}
	entries := make([]TreeEntry, 0, len(records))
	for _, rec := range records {
		e, err := parseLsTreeEntry(rec)
		if err != nil {
			return nil, err
		}
		entries = append(entries, e)
	}
	return entries, nil
}

func (a *GitAPIImpl) BlobReader(ctx context.Context, oid OID) (io.ReadCloser, error) {
	rc, err := a.r.Start(ctx, RunOptions{}, "cat-file", "blob", oid.String())
	return rc, err
}

func (a *GitAPIImpl) HashObject(ctx context.Context, contents io.Reader) (OID, error) {
	out, err := a.r.Run(ctx, RunOptions{Stdin: contents}, "hash-object", "-w", "--stdin")
	if err != nil {
		return "", err
	}
	fields := strings.Fields(string(out))
	if len(fields) != 1 {
		return "", fmt.Errorf("git hash-object returned unexpected output: %q", strings.TrimSpace(string(out)))
	}
	return OID(fields[0]), nil
}

func (a *GitAPIImpl) WriteTree(ctx context.Context, entries []TreeEntry) (OID, error) {
	info, err := indexInfo(entries)
	if err != nil {
		return "", err
	}
	// A fresh index outside any GIT_DIR, so a read-only repository or a crash
	// leaves nothing behind in it. git reads a missing index file as empty.
	dir, err := os.MkdirTemp("", "dolt-git-index-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(dir)
	indexFile := filepath.Join(dir, "index")

	// [LAW:parse-dont-validate] -z takes every path byte for byte; without it
	// git splits on newline and C-unquotes a path that starts with a quote.
	if _, err := a.r.Run(ctx, RunOptions{IndexFile: indexFile, Stdin: info}, "update-index", "-z", "--index-info"); err != nil {
		return "", err
	}
	out, err := a.r.Run(ctx, RunOptions{IndexFile: indexFile}, "write-tree")
	if err != nil {
		return "", err
	}
	oid := strings.TrimSpace(string(out))
	if oid == "" {
		return "", fmt.Errorf("git write-tree returned empty oid")
	}
	return OID(oid), nil
}

// indexInfo encodes |entries| as `git update-index -z --index-info` reads
// them. update-index settles a path conflict by silently dropping one side,
// so this refuses a listing no tree can hold.
// [LAW:single-enforcer] The one place a written tree's shape is checked.
func indexInfo(entries []TreeEntry) (*bytes.Buffer, error) {
	paths := make(map[string]bool, len(entries))
	for _, e := range entries {
		if !isTreePath(e.Name) {
			return nil, fmt.Errorf("git write-tree: %q is not a path a tree can hold", e.Name)
		}
		if e.Type == ObjectTypeTree {
			return nil, fmt.Errorf("git write-tree: %q is a tree; a listing names only what trees hold", e.Name)
		}
		if paths[e.Name] {
			return nil, fmt.Errorf("git write-tree: %q listed twice", e.Name)
		}
		paths[e.Name] = true
	}
	var buf bytes.Buffer
	for _, e := range entries {
		for dir := path.Dir(e.Name); dir != "."; dir = path.Dir(dir) {
			if paths[dir] {
				return nil, fmt.Errorf("git write-tree: %q lies beneath the file %q", e.Name, dir)
			}
		}
		fmt.Fprintf(&buf, "%s %s %s\t%s\x00", e.Mode, e.Type, e.OID, e.Name)
	}
	return &buf, nil
}

// isTreePath reports whether |name| is a path a tree can hold: relative, its
// "/"-separated segments none empty, ".", or "..", and no NUL byte. Walking
// such a path's parents with path.Dir ends at ".".
func isTreePath(name string) bool {
	if strings.ContainsRune(name, '\x00') {
		return false
	}
	for _, seg := range strings.Split(name, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
	}
	return true
}

func (a *GitAPIImpl) CommitTree(ctx context.Context, tree OID, parent *OID, message string, author *Identity) (OID, error) {
	args := []string{"commit-tree", tree.String(), "-m", message}
	if parent != nil && parent.String() != "" {
		args = append(args, "-p", parent.String())
	}

	var env []string
	if author != nil {
		if author.Name != "" {
			env = append(env,
				"GIT_AUTHOR_NAME="+author.Name,
				"GIT_COMMITTER_NAME="+author.Name,
			)
		}
		if author.Email != "" {
			env = append(env,
				"GIT_AUTHOR_EMAIL="+author.Email,
				"GIT_COMMITTER_EMAIL="+author.Email,
			)
		}
	}

	out, err := a.r.Run(ctx, RunOptions{Env: env}, args...)
	if err != nil {
		return "", err
	}
	oid := strings.TrimSpace(string(out))
	if oid == "" {
		return "", fmt.Errorf("git commit-tree returned empty oid")
	}
	return OID(oid), nil
}

func (a *GitAPIImpl) RevListCount(ctx context.Context, oid OID, maxCount int) (int, error) {
	args := []string{"rev-list", "--count"}
	if maxCount > 0 {
		args = append(args, fmt.Sprintf("--max-count=%d", maxCount))
	}
	args = append(args, oid.String())
	out, err := a.r.Run(ctx, RunOptions{}, args...)
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(strings.TrimSpace(string(out)))
}

func (a *GitAPIImpl) UpdateRefCAS(ctx context.Context, ref string, newOID OID, oldOID OID, msg string) error {
	args := []string{"update-ref"}
	if msg != "" {
		args = append(args, "-m", msg)
	}
	args = append(args, ref, newOID.String(), oldOID.String())
	_, err := a.r.Run(ctx, RunOptions{}, args...)
	return err
}

func (a *GitAPIImpl) UpdateRef(ctx context.Context, ref string, newOID OID, msg string) error {
	args := []string{"update-ref"}
	if msg != "" {
		args = append(args, "-m", msg)
	}
	args = append(args, ref, newOID.String())
	_, err := a.r.Run(ctx, RunOptions{}, args...)
	return err
}

func (a *GitAPIImpl) FetchRef(ctx context.Context, remote string, srcRef string, dstRef string) error {
	if remote == "" {
		return fmt.Errorf("git fetch: remote is required")
	}
	if srcRef == "" {
		return fmt.Errorf("git fetch: src ref is required")
	}
	if dstRef == "" {
		return fmt.Errorf("git fetch: dst ref is required")
	}
	// Forced refspec to keep tracking refs in sync with remote truth.
	srcRef = strings.TrimPrefix(srcRef, "+")
	refspec := "+" + srcRef + ":" + dstRef
	// --refmap="" prevents git from also applying the remote's configured
	// fetch refspecs. Without this, stale tracking refs from default refspecs
	// can cause directory/file conflicts that make git exit 1 even when our
	// specific refspec succeeds.
	// --no-write-fetch-head: dolt reads only the tracking ref, not FETCH_HEAD.
	unsupported := a.noWriteFetchHeadUnsupported.Load()
	// maintenance.auto / gc.auto: fetch otherwise ends by starting git's automatic
	// maintenance, which detaches and can repack and delete packs after the fetch
	// has returned, while we are reading the objects it fetched.
	args := []string{"-c", "maintenance.auto=false", "-c", "gc.auto=0", "fetch", "--no-tags"}
	if !unsupported {
		args = append(args, "--no-write-fetch-head")
	}
	args = append(args, "--refmap=", remote, refspec)
	_, err := a.r.Run(ctx, RunOptions{}, args...)
	if err != nil && !unsupported && isUnknownOptionErr(err, "no-write-fetch-head") {
		a.noWriteFetchHeadUnsupported.Store(true)
		return a.FetchRef(ctx, remote, srcRef, dstRef)
	}
	if err != nil && isRemoteRefNotFoundErr(err) {
		return &RefNotFoundError{Ref: srcRef}
	}
	return err
}

func (a *GitAPIImpl) PushRefWithLease(ctx context.Context, remote string, srcRef string, dstRef string, expectedDstOID OID) error {
	if remote == "" {
		return fmt.Errorf("git push: remote is required")
	}
	if srcRef == "" {
		return fmt.Errorf("git push: src ref is required")
	}
	if dstRef == "" {
		return fmt.Errorf("git push: dst ref is required")
	}
	srcRef = strings.TrimPrefix(srcRef, "+")
	refspec := srcRef + ":" + dstRef
	lease := "--force-with-lease=" + dstRef + ":" + expectedDstOID.String()
	_, err := a.r.Run(ctx, RunOptions{}, "push", "--porcelain", lease, remote, refspec)
	return err
}

func (a *GitAPIImpl) ForcePushRef(ctx context.Context, remote, srcRef, dstRef string) error {
	if remote == "" {
		return fmt.Errorf("git push: remote is required")
	}
	if srcRef == "" {
		return fmt.Errorf("git push: src ref is required")
	}
	if dstRef == "" {
		return fmt.Errorf("git push: dst ref is required")
	}
	srcRef = strings.TrimPrefix(srcRef, "+")
	refspec := srcRef + ":" + dstRef
	_, err := a.r.Run(ctx, RunOptions{}, "push", "--force", remote, refspec)
	return err
}

func isRefNotFoundErr(err error) bool {
	var ce *CmdError
	if !errors.As(err, &ce) {
		return false
	}
	// For `git rev-parse --verify --quiet <ref>^{commit}`, a missing ref typically yields exit 1 and no output.
	if ce.ExitCode == 1 && len(bytes.TrimSpace(ce.Output)) == 0 {
		return true
	}
	// Some git versions may still emit "fatal: Needed a single revision" without --quiet; keep a defensive check.
	msg := strings.ToLower(string(ce.Output))
	return strings.Contains(msg, "needed a single revision") ||
		strings.Contains(msg, "unknown revision") ||
		strings.Contains(msg, "not a valid object name")
}

// gitUsageExitCode is the status git exits with after a usage error.
const gitUsageExitCode = 129

// isUnknownOptionErr reports whether git says |option| is unknown.
func isUnknownOptionErr(err error, option string) bool {
	var ce *CmdError
	if !errors.As(err, &ce) || ce.ExitCode != gitUsageExitCode {
		return false
	}
	return strings.Contains(string(ce.Output), "unknown option `"+option+"'")
}

func isRemoteRefNotFoundErr(err error) bool {
	var ce *CmdError
	if !errors.As(err, &ce) {
		return false
	}
	msg := strings.ToLower(string(ce.Output))
	// Typical fetch failure when the remote ref doesn't exist:
	//   fatal: couldn't find remote ref refs/dolt/data
	return strings.Contains(msg, "couldn't find remote ref") ||
		strings.Contains(msg, "could not find remote ref") ||
		strings.Contains(msg, "remote ref does not exist")
}

// parseLsTreeEntry parses one entry of `git ls-tree -l -z`:
//
//	<mode> SP <type> SP <oid> SP+ <size> TAB <name>
//
// where <size> is a blob's size in bytes, right-aligned, and "-" for anything
// else. For example:
//
//	100644 blob e69de29bb2d1d6434b8b29ae775ad8c2e48c5391       0	file.txt
func parseLsTreeEntry(rec string) (TreeEntry, error) {
	meta, name, ok := strings.Cut(rec, "\t")
	fields := strings.Fields(meta)
	if !ok || len(fields) != 4 {
		return TreeEntry{}, fmt.Errorf("git ls-tree: malformed entry %q", rec)
	}
	e := TreeEntry{Mode: fields[0], Type: ObjectType(fields[1]), OID: OID(fields[2]), Name: name}
	switch e.Type {
	case ObjectTypeBlob, ObjectTypeTree, ObjectTypeCommit:
	default:
		return TreeEntry{}, fmt.Errorf("git ls-tree: entry of unknown type: %q", rec)
	}
	if e.Type != ObjectTypeBlob {
		if fields[3] != "-" {
			return TreeEntry{}, fmt.Errorf("git ls-tree: %s entry with a size: %q", e.Type, rec)
		}
		return e, nil
	}
	size, err := strconv.ParseInt(fields[3], 10, 64)
	if err != nil || size < 0 {
		return TreeEntry{}, fmt.Errorf("git ls-tree: blob entry without a size: %q", rec)
	}
	e.Size = size
	return e, nil
}
