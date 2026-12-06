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
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// GitAPIImpl implements GitAPI using the git CLI plumbing commands, via Runner.
// It supports reads and writes (temporary index via GIT_INDEX_FILE)
// without requiring a working tree checkout.
type GitAPIImpl struct {
	r *Runner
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
	return parseLsTree(out)
}

// parseLsTree parses the output of `git ls-tree -z`.
func parseLsTree(out []byte) ([]TreeEntry, error) {
	// [LAW:dataflow-not-control-flow] Every entry ends in NUL, so an empty
	// tree's listing is no records, not one empty one, and anything after the
	// last NUL is output that is not a listing.
	records := strings.SplitAfter(string(out), "\x00")
	if rest := records[len(records)-1]; rest != "" {
		return nil, fmt.Errorf("git ls-tree: output that is not an entry: %q", rest)
	}
	records = records[:len(records)-1]
	entries := make([]TreeEntry, 0, len(records))
	for _, rec := range records {
		rec = strings.TrimSuffix(rec, "\x00")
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

func (a *GitAPIImpl) WriteTree(ctx context.Context, entries []TreeEntry) (oid OID, err error) {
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
	// [LAW:no-silent-failure] A directory that outlives the write is this
	// write's error too, and a write that failed names no tree.
	defer func() {
		if err = errors.Join(err, os.RemoveAll(dir)); err != nil {
			oid = ""
		}
	}()
	indexFile := filepath.Join(dir, "index")

	// -z takes every path byte for byte; without it git splits on newline and
	// C-unquotes a path that starts with a quote.
	var report bytes.Buffer
	_, err = a.r.Run(ctx, RunOptions{IndexFile: indexFile, Stdin: info, Stderr: &report}, slices.Concat(protectDotGit, []string{"update-index", "-z", "--index-info"})...)
	if err != nil {
		return "", err
	}
	// [LAW:single-enforcer] git is the judge of what a path can be: update-index
	// leaves out a path it will not hold ("..", "", ".git" and the names a
	// filesystem would read as it) and still exits 0, saying so only on stderr.
	if ignored := ignoredIndexPaths(report.Bytes()); len(ignored) > 0 {
		return "", fmt.Errorf("git write-tree: not paths a tree can hold: %q", ignored)
	}
	out, err := a.r.Run(ctx, RunOptions{IndexFile: indexFile}, "write-tree")
	if err != nil {
		return "", err
	}
	oid = OID(strings.TrimSpace(string(out)))
	if oid == "" {
		return "", fmt.Errorf("git write-tree returned empty oid")
	}
	return oid, nil
}

// protectDotGit turns on git's refusal of every name a filesystem would read as
// ".git", whatever the host's git config says, so the trees WriteTree writes
// are the same on every machine. As -c options they add to any config the
// environment passes, rather than replacing it.
var protectDotGit = []string{"-c", "core.protectNTFS=true", "-c", "core.protectHFS=true"}

// ignoredIndexPaths returns the paths `git update-index --index-info` reports
// it left out of the index, from its stderr.
func ignoredIndexPaths(out []byte) []string {
	const prefix = "Ignoring path "
	var ignored []string
	for _, line := range strings.Split(string(out), "\n") {
		if name, ok := strings.CutPrefix(line, prefix); ok {
			ignored = append(ignored, name)
		}
	}
	return ignored
}

// indexInfo encodes |entries| as `git update-index -z --index-info` reads
// them. update-index settles a path conflict by silently dropping one side,
// so this refuses a listing no tree can hold; which names a path may have is
// git's to say (WriteTree), except NUL, which ends a record here, so git would
// read the rest of the name as another entry.
func indexInfo(entries []TreeEntry) (*bytes.Buffer, error) {
	paths := make(map[string]bool, len(entries))
	for _, e := range entries {
		if strings.ContainsRune(e.Name, '\x00') {
			return nil, fmt.Errorf("git write-tree: %q holds a NUL byte, which ends an index-info record", e.Name)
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
		for i := strings.LastIndexByte(e.Name, '/'); i >= 0; i = strings.LastIndexByte(e.Name[:i], '/') {
			if dir := e.Name[:i]; paths[dir] {
				return nil, fmt.Errorf("git write-tree: %q lies beneath the file %q", e.Name, dir)
			}
		}
		fmt.Fprintf(&buf, "%s %s %s\t%s\x00", e.Mode, e.Type, e.OID, e.Name)
	}
	return &buf, nil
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
	_, err := a.r.Run(ctx, RunOptions{}, "fetch", "--no-tags", "--refmap=", remote, refspec)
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

func isRefNotFoundErr(err error) bool {
	ce, ok := err.(*CmdError)
	if !ok {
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

func isRemoteRefNotFoundErr(err error) bool {
	ce, ok := err.(*CmdError)
	if !ok {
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
//
// [LAW:parse-dont-validate] The one place a listing's text becomes entries: a
// blob's size is checked here, and every reader of TreeEntry.Size trusts it.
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
	// 63 bits: a size is read as an int64 wherever a range is cut from it.
	size, err := strconv.ParseUint(fields[3], 10, 63)
	if err != nil {
		return TreeEntry{}, fmt.Errorf("git ls-tree: blob entry's size: %q: %w", rec, err)
	}
	e.Size = size
	return e, nil
}
