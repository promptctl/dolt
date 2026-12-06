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

package blobstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v4"
	filelocks "github.com/dolthub/file-locks"
	"github.com/google/uuid"

	git "github.com/dolthub/dolt/go/store/blobstore/internal/git"
	"github.com/dolthub/dolt/go/store/util/tempfiles"
)

const gitblobstorePartNameWidth = 4 // "0001"

type chunkPartRef struct {
	oidHex string
	size   uint64
}

type chunkPartSlice struct {
	oidHex string
	offset int64
	length int64
}

// putPlan is what a put places, each entry's Name a full path and each blob's
// Size the bytes hashed into it.
type putPlan struct {
	// key is the key's own entry: the blob it holds, or the tree of its parts,
	// whose id is computed from them, so the key's version is known before any
	// commit holds it.
	key git.TreeEntry
	// parts are a chunked key's numbered part blobs, key/0001 onward, and
	// nothing for a key held inline.
	parts []git.TreeEntry
}

func (p putPlan) entries() []git.TreeEntry {
	return append([]git.TreeEntry{p.key}, p.parts...)
}

// pendingWrite holds a deferred non-manifest write that will be flushed
// in a single commit+push when CheckAndPutManifest is called.
type pendingWrite struct {
	key  string
	plan putPlan
}

type multiPartReadCloser struct {
	ctx context.Context
	api git.GitAPI

	slices []chunkPartSlice
	curIdx int

	curRC io.ReadCloser
	rem   int64
}

func (m *multiPartReadCloser) Read(p []byte) (int, error) {
	for {
		if err := m.ensureCurrent(); err != nil {
			return 0, err
		}
		if m.curRC == nil {
			return 0, io.EOF
		}

		if m.rem == 0 {
			if err := m.closeCurrentAndAdvance(); err != nil {
				return 0, err
			}
			continue
		}
		// [LAW:dataflow-not-control-flow] The loop only steps past exhausted
		// parts; whatever the current part's read returns, (0, nil) for an
		// empty |p| included, is this read's answer.
		return m.readCurrent(p)
	}
}

func (m *multiPartReadCloser) ensureCurrent() error {
	if m.curRC != nil {
		return nil
	}
	if m.curIdx >= len(m.slices) {
		return nil
	}
	s := m.slices[m.curIdx]
	rc, err := m.api.BlobReader(m.ctx, git.OID(s.oidHex))
	if err != nil {
		return err
	}
	if err := skipN(rc, s.offset); err != nil {
		_ = rc.Close()
		return err
	}
	m.curRC = rc
	m.rem = s.length
	return nil
}

func (m *multiPartReadCloser) closeCurrentAndAdvance() error {
	if m.curRC != nil {
		err := m.curRC.Close()
		m.curRC = nil
		m.rem = 0
		m.curIdx++
		return err
	}
	m.curIdx++
	return nil
}

func (m *multiPartReadCloser) readCurrent(p []byte) (int, error) {
	toRead := len(p)
	if int64(toRead) > m.rem {
		toRead = int(m.rem)
	}

	n, err := m.curRC.Read(p[:toRead])
	if n > 0 {
		m.rem -= int64(n)
		return n, nil
	}
	if err == nil {
		return 0, nil
	}
	if errors.Is(err, io.EOF) {
		// Read only asks while the slice has bytes left, so a part that ends
		// first is corrupt, or its git failed, which Close reports.
		return 0, io.ErrUnexpectedEOF
	}
	return 0, err
}

func (m *multiPartReadCloser) Close() error {
	if m.curRC != nil {
		err := m.curRC.Close()
		m.curRC = nil
		return err
	}
	return nil
}

type concatReadCloser struct {
	ctx   context.Context
	keys  []string
	open  func(ctx context.Context, key string) (io.ReadCloser, error)
	cur   int
	curRC io.ReadCloser
	done  bool
}

func (c *concatReadCloser) ensureCurrent() error {
	if c.done || c.curRC != nil {
		return nil
	}
	if c.cur >= len(c.keys) {
		c.done = true
		return nil
	}
	rc, err := c.open(c.ctx, c.keys[c.cur])
	if err != nil {
		return err
	}
	c.curRC = rc
	return nil
}

func (c *concatReadCloser) closeCurrentAndAdvance() error {
	if c.curRC != nil {
		err := c.curRC.Close()
		c.curRC = nil
		c.cur++
		return err
	}
	c.cur++
	return nil
}

func (c *concatReadCloser) Read(p []byte) (int, error) {
	for {
		if err := c.ensureCurrent(); err != nil {
			return 0, err
		}
		if c.curRC == nil {
			return 0, io.EOF
		}

		n, err := c.curRC.Read(p)
		if n > 0 {
			if err == io.EOF {
				return n, c.closeCurrentAndAdvance()
			}
			return n, err
		}
		if err == nil {
			continue
		}
		if err == io.EOF {
			if cerr := c.closeCurrentAndAdvance(); cerr != nil {
				return 0, cerr
			}
			continue
		}
		return 0, err
	}
}

func (c *concatReadCloser) Close() error {
	c.done = true
	if c.curRC != nil {
		err := c.curRC.Close()
		c.curRC = nil
		return err
	}
	return nil
}

// GitBlobstore is a Blobstore implementation backed by a git repository's object
// database (bare repo or .git directory). It stores keys as paths within the tree
// of the commit referenced by a git ref (e.g. refs/dolt/data).
//
// Cache semantics:
//   - GitBlobstore maintains an in-memory path->entry cache of the heads it has
//     taken, in the order its syncs looked at the remote (see cacheEpoch), and
//     of its own deferred writes.
//   - A fetched head's listing only adds: a cached non-manifest key is treated
//     as immutable and keeps its entry. The manifest is the exception, and
//     takes every fetched head's.
//   - A commit this instance pushed also forgets what it removed from its
//     parent and replaces what it wrote.
type GitBlobstore struct {
	// closeCtx is the opener's context without its cancellation. The git this
	// store runs on no caller's context of its own (Teardown's, and the
	// read-path fetch readers share) runs with its values, such as the
	// observer a cancelled git is reported to; a cancel that ended the
	// opener's work does not stop it.
	closeCtx context.Context
	// gcTimeout bounds the periodic gc Teardown runs.
	gcTimeout         time.Duration
	gitDir            string
	remoteRef         string
	localRef          string
	runner            *git.Runner
	api               git.GitAPI
	remoteName        string
	remoteTrackingRef string
	// anchorVersion is the persistent negotiation ref observed before this
	// instance fetches. Teardown uses CAS so an older session cannot overwrite
	// an anchor published by another session. Protected by writeMu after open.
	anchorVersion git.OID
	// writeMu serializes operations that mutate shared git refs and/or perform
	// remote-managed write workflows (commit + push + cache update). Reads
	// never take it: a read does not wait for a push.
	writeMu sync.Mutex
	// writeInProgress avoids fetch contention on slow remotes: syncForRead
	// checks this flag instead of competing with an in-progress push.
	writeInProgress atomic.Bool
	// pendingMu guards pendingWrites, which may be appended to by non-manifest Put/Concatenate
	// while being flushed by CheckAndPutManifest.
	pendingMu sync.Mutex
	// identity, when non-nil, is used as the author/committer identity for new commits.
	// When nil, we prefer whatever identity git derives from env/config, falling back
	// to a deterministic default only if git reports the identity is missing.
	identity *git.Identity
	// maxPartSize, when non-zero, enables the chunked-object representation for objects
	// written by Put/CheckAndPutManifest/Concatenate. When enabled, no single part blob created
	// by this blobstore should exceed maxPartSize bytes.
	//
	// A zero value means "disabled" (store values inline as a single git blob).
	maxPartSize       uint64
	maxHistoryCommits int
	resetOnPrune      bool

	// pendingWrites accumulates non-manifest writes that will be flushed in a single
	// commit+push when CheckAndPutManifest is called. This avoids per-key
	// fetch/commit/push cycles for content-addressed (immutable) table file blobs.
	// Guarded by gbs.pendingMu.
	pendingWrites []pendingWrite

	// syncMu guards the read-path fetch fields below.
	syncMu sync.Mutex
	// inFlightSync is the read-path fetch currently running, which readers
	// arriving during it wait on instead of starting their own. Nil when none
	// is running, so the zero value of GitBlobstore needs no initialization.
	inFlightSync *inFlightSync
	// drainingSync is a fetch that every waiter gave up on, now canceled. Its
	// git process may still be exiting, so the next fetch waits for it rather
	// than run a second one against the same remote-tracking ref.
	drainingSync *inFlightSync
	// syncsDisabled is non-zero while no read-path fetch may start: the store is
	// closed, or a Teardown holds the repository. Reads are answered from
	// whatever the cache already holds.
	syncsDisabled int

	// cacheMu guards all cache fields below.
	cacheMu sync.RWMutex
	// cacheHead is the remote head whose tree the cache last took, fetched or
	// pushed by this instance: the remote state it last knew, which Teardown
	// anchors. Empty until the first sync, and after a pushed commit the
	// cache could not take in order.
	cacheHead git.OID
	// cacheEpoch counts the changes to cacheHead. A sync notes it before it
	// looks at the remote, and its take applies only if no other take applied
	// since. So two takes apply in the order their syncs looked, each seeing
	// the remote no older than the one before, and the cache never takes a
	// head older than one it took — without a read ever waiting for a push.
	// [LAW:no-ambient-temporal-coupling]
	cacheEpoch uint64
	// cacheObjects maps full tree paths to their entries, a blob's carrying its size.
	cacheObjects map[string]git.TreeEntry
	// cacheChildren maps a directory path to its immediate children entries. The
	// entries' Name field is the base name (not a full path).
	cacheChildren map[string][]git.TreeEntry
	// lastSyncedAt is when the cache last took a remote head. Used to skip
	// redundant back-to-back fetches.
	lastSyncedAt time.Time
	// syncForReadTTL controls how long a recent sync remains valid. When non-zero,
	// syncForRead will skip the fetch if the last sync completed within this duration.
	// Defaults to defaultSyncForReadTTL. Set to 0 to disable dedup (useful in tests).
	syncForReadTTL time.Duration
	// now is the clock lastSyncedAt and the dedup window are read on.
	now func() time.Time

	// infoBranch, when non-empty, is the short branch name (e.g. "__dolt_remote_info__")
	// for a visible info branch pushed after each successful data write. The branch
	// contains a single DOLT_REMOTE.md file with remote metadata. Empty means disabled.
	infoBranch string

	// spoolDir holds local copies of this store's blobs.
	spoolDir *tempfiles.LockedDir
}

var _ Blobstore = (*GitBlobstore)(nil)

func (gbs *GitBlobstore) cacheGetObject(path string) (git.TreeEntry, bool) {
	gbs.cacheMu.RLock()
	obj, ok := gbs.cacheObjects[path]
	gbs.cacheMu.RUnlock()
	return obj, ok
}

func (gbs *GitBlobstore) cacheListChildren(dir string) ([]git.TreeEntry, bool) {
	gbs.cacheMu.RLock()
	ents, ok := gbs.cacheChildren[dir]
	gbs.cacheMu.RUnlock()
	if !ok {
		return nil, false
	}
	// Return a copy to prevent callers from mutating internal cache.
	cp := append([]git.TreeEntry(nil), ents...)
	return cp, true
}

// NewGitBlobstore creates a new GitBlobstore rooted at |gitDir| and |ref|.
// |gitDir| should point at a bare repo directory or a .git directory.
func NewGitBlobstore(ctx context.Context, gitDir, ref string) (*GitBlobstore, error) {
	return NewGitBlobstoreWithOptions(ctx, gitDir, ref, GitBlobstoreOptions{})
}

// NewGitBlobstoreWithIdentity creates a GitBlobstore rooted at |gitDir| and |ref|, optionally
// forcing an author/committer identity for write paths.
func NewGitBlobstoreWithIdentity(ctx context.Context, gitDir, ref string, identity *git.Identity) (*GitBlobstore, error) {
	return NewGitBlobstoreWithOptions(ctx, gitDir, ref, GitBlobstoreOptions{Identity: identity})
}

// GitBlobstoreOptions configures optional behaviors of GitBlobstore.
type GitBlobstoreOptions struct {
	// MaxHistoryCommits limits reachable Git commits. Nil defaults to 64;
	// zero means unlimited. Negative values are invalid.
	MaxHistoryCommits *int
	// ResetHistoryOnPrune creates a parentless commit when obsolete tables
	// are removed. Nil defaults to true. False retains parents up to the limit.
	ResetHistoryOnPrune *bool
	// Identity, when non-nil, forces the author/committer identity for commits created by write paths.
	Identity *git.Identity
	// MaxPartSize enables chunked-object writes when non-zero.
	// Read paths always support chunked objects if encountered.
	MaxPartSize uint64
	// RemoteName is the git remote name to use for remote-managed mode (e.g. "origin").
	// If empty, it defaults to "origin".
	RemoteName string
	// InfoBranch, when non-empty, enables pushing a visible branch containing a
	// DOLT_REMOTE.md file after each successful data push. The value is the short
	// branch name (e.g. "__dolt_remote_info__"), used as given: the caller resolves
	// DOLT_REMOTE_INFO_BRANCH (see ResolveInfoBranch), so empty pushes no branch.
	InfoBranch string
	// SyncForReadTTL overrides the read-side fetch dedup window. Zero means
	// use defaultSyncForReadTTL.
	SyncForReadTTL time.Duration
	// Now is the clock the read-side dedup window is measured on. Nil means
	// time.Now.
	Now func() time.Time
	// SpoolDir holds local copies of this store's blobs. Opening a table file through a
	// store with no SpoolDir fails.
	SpoolDir *tempfiles.LockedDir
}

// defaultSyncForReadTTL is the default dedup window for syncForRead. Back-to-back
// reads within this window reuse the cached state instead of re-fetching from remote.
// The write path (fetchParentForWrite) always does its own unconditional fetch,
// so this only affects read-path callers (Get/Exists).
const defaultSyncForReadTTL = 1 * time.Second

// NewGitBlobstoreWithOptions creates a GitBlobstore rooted at |gitDir| and |ref|.
// |ctx| is the opener's: its values reach the git this store runs on its own
// (see closeCtx), and it bounds the git the constructor runs.
func NewGitBlobstoreWithOptions(ctx context.Context, gitDir, ref string, opts GitBlobstoreOptions) (*GitBlobstore, error) {
	maxHistoryCommits := maxParentedCommits
	if opts.MaxHistoryCommits != nil {
		maxHistoryCommits = *opts.MaxHistoryCommits
		if maxHistoryCommits < 0 {
			return nil, fmt.Errorf("gitblobstore: max history commits must be non-negative")
		}
	}
	resetHistoryOnPrune := true
	if opts.ResetHistoryOnPrune != nil {
		resetHistoryOnPrune = *opts.ResetHistoryOnPrune
	}
	r, err := git.NewRunner(gitDir)
	if err != nil {
		return nil, err
	}

	remoteName := opts.RemoteName
	if remoteName == "" {
		remoteName = "origin"
	}
	remoteRef := ref
	instanceID := uuid.NewString()
	remoteTrackingRef := RemoteTrackingRef(remoteName, remoteRef, instanceID)
	localRef := OwnedLocalRef(remoteName, remoteRef, instanceID)
	api := git.NewGitAPIImpl(r)
	anchorVersion, _, err := api.TryResolveRefCommit(ctx, RemoteTrackingRef(remoteName, remoteRef, "last"))
	if err != nil {
		return nil, err
	}

	syncForReadTTL := opts.SyncForReadTTL
	if syncForReadTTL == 0 {
		syncForReadTTL = defaultSyncForReadTTL
	}
	// [LAW:no-ambient-temporal-coupling] the dedup window reads an injected clock, so a test
	// moves time instead of sleeping through it.
	now := opts.Now
	if now == nil {
		now = time.Now
	}

	return &GitBlobstore{
		closeCtx:          context.WithoutCancel(ctx),
		gcTimeout:         5 * time.Minute,
		gitDir:            gitDir,
		remoteRef:         remoteRef,
		localRef:          localRef,
		runner:            r,
		api:               api,
		remoteName:        remoteName,
		remoteTrackingRef: remoteTrackingRef,
		anchorVersion:     anchorVersion,
		identity:          opts.Identity,
		maxPartSize:       opts.MaxPartSize,
		maxHistoryCommits: maxHistoryCommits,
		resetOnPrune:      resetHistoryOnPrune,
		cacheObjects:      make(map[string]git.TreeEntry),
		cacheChildren:     make(map[string][]git.TreeEntry),
		syncForReadTTL:    syncForReadTTL,
		now:               now,
		infoBranch:        opts.InfoBranch,
		spoolDir:          opts.SpoolDir,
	}, nil
}

func splitGitPathParentBase(fullPath string) (parent string, base string) {
	i := strings.LastIndexByte(fullPath, '/')
	if i < 0 {
		return "", fullPath
	}
	return fullPath[:i], fullPath[i+1:]
}

const gitblobstoreManifestKey = "manifest"

// parseManifestTableNames extracts table file base names (hash strings) from
// raw manifest content. These are the names referenced by the current manifest;
// any git tree entries not matching one of these names (or "manifest" itself)
// are dead and can be pruned.
//
// Manifest V5 format: "5:nbfVers:lock:root:gcGen:name1:count1:name2:count2:..."
// Manifest V4 format: "4:nbfVers:lock:root:name1:count1:name2:count2:..."
func parseManifestTableNames(data []byte) []string {
	s := string(data)
	parts := strings.Split(s, ":")
	if len(parts) < 2 {
		return nil
	}

	var specStart int
	switch parts[0] {
	case "5":
		// V5: version + nbfVers + lock + root + gcGen = 5 prefix fields
		specStart = 5
	case "4":
		// V4: version + nbfVers + lock + root = 4 prefix fields
		specStart = 4
	default:
		return nil
	}

	if len(parts) < specStart {
		return nil
	}

	specs := parts[specStart:]
	if len(specs)%2 != 0 {
		return nil
	}

	names := make([]string, 0, len(specs)/2)
	for i := 0; i < len(specs); i += 2 {
		name := specs[i]
		if name != "" {
			names = append(names, name)
		}
	}
	return names
}

// isPathReferencedByManifest returns true if a git tree entry path belongs to a
// table file listed in allowedNames, or is the manifest itself. It strips known
// suffixes (.records, .tail, .darc) and chunked-part directory components
// (key/NNNN) to recover the base table name before checking the set.
func isPathReferencedByManifest(path string, allowedNames map[string]bool) bool {
	if path == gitblobstoreManifestKey {
		return true
	}

	base := path

	// Strip chunked-part directory suffix: "hashname/0001" → "hashname"
	if i := strings.IndexByte(base, '/'); i >= 0 {
		base = base[:i]
	}

	// Strip known file suffixes in order from longest to shortest.
	for _, sfx := range []string{".darc.records", ".darc.tail", ".records", ".tail", ".darc"} {
		if strings.HasSuffix(base, sfx) {
			base = strings.TrimSuffix(base, sfx)
			break
		}
	}

	return allowedNames[base]
}

// mergeCacheEntriesLocked caches each of |entries|, whose Names are full
// paths, as an object and as a child of its parent directory. An entry already
// cached at a path is kept unless |overwrite| says the path was rewritten.
func (gbs *GitBlobstore) mergeCacheEntriesLocked(entries []git.TreeEntry, overwrite func(path string) bool) {
	touchedDirs := make(map[string]struct{})
	for _, e := range entries {
		rewritten := overwrite(e.Name)
		if _, ok := gbs.cacheObjects[e.Name]; !ok || rewritten {
			gbs.cacheObjects[e.Name] = e
		}
		parent, base := splitGitPathParentBase(e.Name)
		child := e
		child.Name = base
		if gbs.mergeCacheChildLocked(parent, child, rewritten) {
			touchedDirs[parent] = struct{}{}
		}
	}
	// Deterministic ordering for callers that require sorted names (e.g. chunk parts 0001..).
	for dir := range touchedDirs {
		sort.Slice(gbs.cacheChildren[dir], func(i, j int) bool { return gbs.cacheChildren[dir][i].Name < gbs.cacheChildren[dir][j].Name })
	}
}

// evictCacheLocked forgets |paths|: each as an object, as its parent's child,
// and, for a directory, its own children.
func (gbs *GitBlobstore) evictCacheLocked(paths []string) {
	for _, p := range paths {
		delete(gbs.cacheObjects, p)
		delete(gbs.cacheChildren, p)
		parent, base := splitGitPathParentBase(p)
		// A fresh slice: cacheListChildren's callers may hold the old one.
		kept := slices.DeleteFunc(slices.Clone(gbs.cacheChildren[parent]), func(e git.TreeEntry) bool { return e.Name == base })
		gbs.cacheChildren[parent] = kept
	}
}

func (gbs *GitBlobstore) mergeCacheChildLocked(parent string, child git.TreeEntry, overwrite bool) (touched bool) {
	ents := gbs.cacheChildren[parent]
	for i := range ents {
		if ents[i].Name != child.Name {
			continue
		}
		if overwrite {
			ents[i] = child
			gbs.cacheChildren[parent] = ents
			return true
		}
		return false
	}
	gbs.cacheChildren[parent] = append(ents, child)
	return true
}

// observeCache returns the epoch a sync notes before it looks at the remote.
func (gbs *GitBlobstore) observeCache() uint64 {
	gbs.cacheMu.RLock()
	defer gbs.cacheMu.RUnlock()
	return gbs.cacheEpoch
}

// mergeCacheFromHead takes the tree of |head|, fetched by a sync that noted
// |epoch|, listing it only when the cache has not already taken it, and
// reports whether the cache now holds |head|.
func (gbs *GitBlobstore) mergeCacheFromHead(ctx context.Context, epoch uint64, head git.OID) (bool, error) {
	// An unchanged head still means the cache is up to date as of now. Say so,
	// or the dedup window never renews against a quiet remote and every
	// cache-missing read fetches again.
	if gbs.markSyncedIfHeadUnchanged(head) {
		return true, nil
	}
	entries, err := gbs.api.ListTreeRecursive(ctx, head)
	if err != nil {
		return false, err
	}
	return gbs.takeListing(epoch, head, entries), nil
}

// takeListing additively merges |entries|, the recursive listing of remote
// |head|'s tree, into the cache, if no take applied since |epoch|. Existing
// entries are never overwritten except the manifest, which takes |head|'s. It
// reports whether the cache now holds |head|: taken here, or by another sync
// that took it first.
func (gbs *GitBlobstore) takeListing(epoch uint64, head git.OID, entries []git.TreeEntry) bool {
	gbs.cacheMu.Lock()
	defer gbs.cacheMu.Unlock()
	if gbs.cacheHead == head {
		gbs.lastSyncedAt = gbs.now()
		return true
	}
	if gbs.cacheEpoch != epoch {
		return false
	}
	gbs.mergeCacheEntriesLocked(entries, func(path string) bool { return path == gitblobstoreManifestKey })
	gbs.setCacheHeadLocked(head, gbs.now())
	return true
}

// takeCommit brings the cache to |built|, a commit this instance pushed over
// |parent|, noting |epoch| before the push: it takes the parent's listing,
// forgets what the commit removed from it, and takes the commit's own entries
// for everything it wrote. This needs no git, and it happens under one lock,
// so no reader sees the cache between forgetting a key and learning it again.
//
// The parent's listing is taken again here, so the commit lands whole even
// over a take that came between the parent's and |epoch|. A take that
// applied since |epoch| may have looked at the remote before the push or
// after it, so the commit cannot be placed in order. Then the cache forgets
// every path the commit touched and its head, and the next read looks again:
// what it learns there is the remote's, in order.
func (gbs *GitBlobstore) takeCommit(epoch uint64, parent []git.TreeEntry, built builtCommit) {
	gbs.cacheMu.Lock()
	defer gbs.cacheMu.Unlock()
	if gbs.cacheEpoch != epoch {
		touched := slices.Clone(built.removed)
		for _, e := range built.written {
			touched = append(touched, e.Name)
		}
		gbs.evictCacheLocked(touched)
		gbs.setCacheHeadLocked("", time.Time{})
		return
	}
	gbs.mergeCacheEntriesLocked(parent, func(path string) bool { return path == gitblobstoreManifestKey })
	gbs.evictCacheLocked(built.removed)
	gbs.mergeCacheEntriesLocked(built.written, func(string) bool { return true })
	gbs.setCacheHeadLocked(built.commit, gbs.now())
}

// setCacheHeadLocked records that the cache holds |head|'s tree, as of
// |syncedAt|, as one more change to cacheHead.
func (gbs *GitBlobstore) setCacheHeadLocked(head git.OID, syncedAt time.Time) {
	gbs.cacheHead = head
	gbs.lastSyncedAt = syncedAt
	gbs.cacheEpoch++
}

// markSyncedIfHeadUnchanged refreshes the sync timestamp if the cache was
// already merged from |head|, and reports whether it was.
func (gbs *GitBlobstore) markSyncedIfHeadUnchanged(head git.OID) bool {
	gbs.cacheMu.Lock()
	defer gbs.cacheMu.Unlock()
	if gbs.cacheHead != head {
		return false
	}
	gbs.lastSyncedAt = gbs.now()
	return true
}

// syncedWithinTTL reports whether a sync completed recently enough that another
// one would not tell us anything new.
func (gbs *GitBlobstore) syncedWithinTTL() bool {
	ttl := gbs.syncForReadTTL
	if ttl <= 0 {
		return false
	}
	gbs.cacheMu.RLock()
	defer gbs.cacheMu.RUnlock()
	return !gbs.lastSyncedAt.IsZero() && gbs.now().Sub(gbs.lastSyncedAt) < ttl
}

// hasSyncedHead reports whether the cache has ever been merged from a commit.
func (gbs *GitBlobstore) hasSyncedHead() bool {
	gbs.cacheMu.RLock()
	defer gbs.cacheMu.RUnlock()
	return gbs.cacheHead != ""
}

func (gbs *GitBlobstore) Path() string {
	return fmt.Sprintf("%s@%s", gbs.gitDir, gbs.remoteRef)
}

func (gbs *GitBlobstore) validateRemoteManaged() error {
	if gbs.remoteName == "" || gbs.remoteRef == "" || gbs.remoteTrackingRef == "" || gbs.localRef == "" {
		return fmt.Errorf("gitblobstore: remote-managed mode misconfigured (remoteName=%q remoteRef=%q trackingRef=%q localRef=%q)", gbs.remoteName, gbs.remoteRef, gbs.remoteTrackingRef, gbs.localRef)
	}
	return nil
}

// CleanupOwnedLocalRef best-effort deletes this blobstore instance's UUID-owned local ref.
//
// This is an optional hygiene API: by default, UUID-owned local refs may accumulate in the
// repo over time. Callers that care about cleanup (e.g. tests) may invoke this explicitly.
func (gbs *GitBlobstore) CleanupOwnedLocalRef(ctx context.Context) error {
	gbs.writeMu.Lock()
	defer gbs.writeMu.Unlock()

	_, ok, err := gbs.api.TryResolveRefCommit(ctx, gbs.localRef)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	_, err = gbs.runner.Run(ctx, git.RunOptions{}, "update-ref", "-d", gbs.localRef)
	return err
}

// Teardown preserves one persistent fetch-negotiation anchor, deletes this
// instance's UUID-owned refs, and periodically repacks the cache repository.
//
// The anchor is what makes deleting the UUID refs affordable. Besides the info
// branch's refs/dolt/info/<branch>, a one-file commit that pins no table data,
// they are the only other refs this repository holds, so without a durable one the next
// instance negotiates its fetch with no haves and downloads the whole remote
// snapshot again, and git gc is free to prune every object the cache ever
// fetched.
//
// Its git runs with the opener's values (see closeCtx), so a gc that fails
// reaches the opener's GCFailure observer, and ends when |ctx| does.
func (gbs *GitBlobstore) Teardown(ctx context.Context) error {
	// The gc below repacks the object store a fetch writes into, and the ref
	// deletions remove the remote-tracking ref it writes, so no read-path fetch
	// may be in flight for the rest of this call.
	gbs.quiesceSyncs(errGitStoreTornDown)
	defer gbs.resumeSyncs()

	ctx, stop := gbs.withOpenerValues(ctx)
	defer stop()

	// Best-effort periodic GC to repack the cache repo. Runs outside the
	// write lock so a slow gc cannot serialize other writers. maybeRunGC
	// has its own file-based lock for cross-process coordination.
	gbs.maybeRunGC(ctx)

	gbs.writeMu.Lock()
	defer gbs.writeMu.Unlock()

	// Anchored before the deletes: cacheHead includes successful pushes as well
	// as fetches, so it may be a commit only this instance's own refs hold,
	// and the anchor must hold it before they let go of it.
	gbs.cacheMu.RLock()
	head := gbs.cacheHead
	gbs.cacheMu.RUnlock()
	var anchorErr error
	if head != "" {
		anchor := RemoteTrackingRef(gbs.remoteName, gbs.remoteRef, "last")
		if err := gbs.api.UpdateRefCAS(ctx, anchor, head, gbs.anchorVersion, "gitblobstore: retain fetch anchor"); err != nil {
			current, ok, resolveErr := gbs.api.TryResolveRefCommit(ctx, anchor)
			// If another session changed the anchor, leave that anchor untouched
			// and ignore the CAS failure. Otherwise report the failure, but still
			// clean up our private refs since teardown may never be retried.
			if resolveErr != nil || !ok || current == gbs.anchorVersion {
				anchorErr = errors.Join(err, resolveErr)
			}
		} else {
			gbs.anchorVersion = head
		}
	}

	deleteIfExists := func(ref string) error {
		if ref == "" {
			return nil
		}
		_, ok, err := gbs.api.TryResolveRefCommit(ctx, ref)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		_, err = gbs.runner.Run(ctx, git.RunOptions{}, "update-ref", "-d", ref)
		return err
	}

	return errors.Join(
		anchorErr,
		deleteIfExists(gbs.localRef),
		deleteIfExists(gbs.remoteTrackingRef),
		// [LAW:one-source-of-truth] exception: before the anchor above, this fork kept its
		// anchor at refs/dolt/last-known/<remote>/<ref>; a cache that one wrote still pins
		// an old snapshot through it. Delete this line once lit's caches have all been
		// torn down by a build that has it.
		deleteIfExists(fmt.Sprintf("refs/dolt/last-known/%s/%s", gbs.remoteName, trimRefsPrefix(gbs.remoteRef))),
	)
}

// withOpenerValues returns a context carrying the opener's values (closeCtx's)
// that ends when |ctx| does, and the func that releases it. [LAW:one-source-of-truth]
// The observers a store reports to are the opener's, whoever's call runs the git.
func (gbs *GitBlobstore) withOpenerValues(ctx context.Context) (context.Context, func()) {
	merged, cancel := context.WithCancelCause(gbs.closeCtx)
	stopAfter := context.AfterFunc(ctx, func() { cancel(context.Cause(ctx)) })
	return merged, func() {
		stopAfter()
		cancel(nil)
	}
}

func (gbs *GitBlobstore) Close() error {
	// Deliberately not paired with a resumeSyncs: a closed store never fetches
	// again, and answers reads from what it has already cached. The exception
	// is a table with no spool yet, which can no longer make one.
	gbs.quiesceSyncs(errGitStoreClosed)
	if gbs.spoolDir != nil {
		return gbs.spoolDir.Close()
	}
	return nil
}

const gcInterval = 24 * time.Hour

// maxParentedCommits is the number of consecutive parented commits before
// we create a parentless commit to sever the history chain. This bounds
// reachable history so git gc can prune old objects, while still giving
// git push enough parents for efficient incremental delta computation.
const maxParentedCommits = 64

// GCFailure is a gc Teardown ran that failed: Mirror is the git dir it ran in,
// ExitCode and Output are git's exit status and its captured output, capped
// as a CmdError prints it, and Err is why the run ended. A gc its timeout
// ended is one, which gitcmd also reports to its own observer as a cancel. A
// gc lock Teardown could not take for a reason other than its being held, and a
// gc marker it could not write, are each one with only Mirror and Err.
type GCFailure struct {
	Mirror   string
	ExitCode int
	Output   string
	Err      error
}

type gcFailureObserverKey struct{}

// WithGCFailureObserver returns ctx carrying observe, which a GitBlobstore
// opened under it hands each failed gc to, as nbs.WithJournalWarningObserver
// does for a journal's warnings. A context without one drops the failure.
func WithGCFailureObserver(ctx context.Context, observe func(GCFailure)) context.Context {
	return context.WithValue(ctx, gcFailureObserverKey{}, observe)
}

func reportGCFailure(ctx context.Context, mirror string, err error) {
	observe, ok := ctx.Value(gcFailureObserverKey{}).(func(GCFailure))
	if !ok {
		return
	}
	failure := GCFailure{Mirror: mirror, Err: err}
	var cmdErr *git.CmdError
	if errors.As(err, &cmdErr) {
		failure.ExitCode, failure.Output, failure.Err = cmdErr.ExitCode, cmdErr.OutputText(), cmdErr.Cause
	}
	observe(failure)
}

// gcRetryInterval is how long a gc that failed, other than by its timeout,
// waits before a Teardown tries it again. A gc its timeout ended waits the full
// gcInterval: each try costs a Teardown gcTimeout, and one that ran out of time
// once is no likelier to finish an hour later.
const gcRetryInterval = time.Hour

// gcDue reports whether gc is owed: .dolt-gc-last, whose mtime plus
// gcInterval is when the next gc is owed, is missing or that old.
func gcDue(gitDir string) bool {
	info, err := os.Stat(filepath.Join(gitDir, ".dolt-gc-last"))
	return err != nil || time.Since(info.ModTime()) >= gcInterval
}

// maybeRunGC runs git gc --prune=now on |ctx| when gcDue says it is owed,
// under a file lock so only one process GCs at a time, and sets .dolt-gc-last
// for when the next is owed: a day after a gc that completed or that its own
// gcTimeout ended, and gcRetryInterval after one that failed otherwise,
// including one |ctx| ended: the caller's cancel says nothing about how long
// the next gc would take. A failed gc, and a lock or marker it could not take or set, go to
// the GCFailure observer on |ctx| rather than to Teardown's error: gc is an
// optimization, not a correctness requirement, and the teardown it runs in
// has still done its work.
func (gbs *GitBlobstore) maybeRunGC(ctx context.Context) {
	if !gcDue(gbs.gitDir) {
		return
	}

	lockPath := filepath.Join(gbs.gitDir, ".dolt-gc.lock")
	lck, err := filelocks.New(lockPath)
	if err != nil {
		reportGCFailure(ctx, gbs.gitDir, fmt.Errorf("take gc lock: %w", err))
		return
	}
	// Close releases the lock and the lock file's handle.
	defer func() {
		if err := lck.Close(); err != nil {
			reportGCFailure(ctx, gbs.gitDir, fmt.Errorf("release gc lock: %w", err))
		}
	}()
	if err := lck.TryLock(); err != nil {
		if !errors.Is(err, filelocks.ErrLocked) {
			reportGCFailure(ctx, gbs.gitDir, fmt.Errorf("take gc lock: %w", err))
		}
		return // another process holds the lock, skip
	}

	// Re-check after acquiring lock — another instance may have GC'd.
	if !gcDue(gbs.gitDir) {
		return
	}

	gcCtx, cancel := context.WithTimeout(ctx, gbs.gcTimeout)
	defer cancel()
	next := time.Now()
	if _, err := gbs.runner.Run(gcCtx, git.RunOptions{}, "gc", "--prune=now"); err != nil {
		reportGCFailure(ctx, gbs.gitDir, err)
		ranOutOfTime := gcCtx.Err() != nil && ctx.Err() == nil
		if !ranOutOfTime {
			next = next.Add(gcRetryInterval - gcInterval)
		}
	}
	marker := filepath.Join(gbs.gitDir, ".dolt-gc-last")
	err = os.WriteFile(marker, nil, 0644)
	if err == nil {
		err = os.Chtimes(marker, next, next)
	}
	if err != nil {
		reportGCFailure(ctx, gbs.gitDir, fmt.Errorf("set gc marker: %w", err))
	}
}

// errGitSyncAbandoned cancels a read-path fetch that every waiting reader has
// given up on.
var errGitSyncAbandoned = errors.New("gitblobstore: read fetch abandoned, no readers waiting")

// errGitStoreClosed cancels a read-path fetch when the store is closed under it.
var errGitStoreClosed = errors.New("gitblobstore: store closed")

// errGitStoreTornDown cancels a read-path fetch when the store is torn down
// under it.
var errGitStoreTornDown = errors.New("gitblobstore: store torn down")

func (gbs *GitBlobstore) syncForRead(ctx context.Context) error {
	if err := gbs.validateRemoteManaged(); err != nil {
		return err
	}

	// Dedup guard: skip the fetch if we synced recently. The write path
	// (fetchParentForWrite) always does its own unconditional fetch,
	// so this only affects read-path callers (Get/Exists).
	if gbs.syncedWithinTTL() {
		return nil
	}

	// Concurrent fetches contend with an in-progress push on slow remotes.
	if gbs.writeInProgress.Load() {
		return nil
	}

	// Dedup concurrent readers.
	sync, ok, err := gbs.beginSync(ctx)
	if err != nil {
		return err
	}
	if !ok {
		// Fetching is off for now: the store is closed or being torn down.
		// Reads can still be served from the cache.
		return nil
	}
	defer gbs.doneWaiting(sync)

	select {
	case <-sync.done:
		return sync.err
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

// inFlightSync is a read-path fetch that readers wait on together.
//
// It runs on a context of its own rather than on the context of the waiter which
// spawned it. No single reader's deadline decides the fate of the fetch for the
// rest. It is canceled once no reader is waiting for it any more.
type inFlightSync struct {
	done chan struct{}
	// err is the result of the fetch, written before |done| is closed.
	err error
	// cancel cancels the fetch's own context.
	cancel context.CancelCauseFunc
	// waiters is the count of readers waiting on this result.
	// Guarded by GitBlobstore.syncMu.
	waiters int
}

// beginSync registers the caller as a waiter on a read-path fetch, starting one
// if none is running. It returns the fetch to wait on. It reports ok=false when
// no fetch may run at all, which leaves the caller to answer from the cache.
func (gbs *GitBlobstore) beginSync(ctx context.Context) (sync *inFlightSync, ok bool, err error) {
	for {
		gbs.syncMu.Lock()
		if gbs.syncsDisabled > 0 {
			gbs.syncMu.Unlock()
			return nil, false, nil
		}
		if gbs.inFlightSync != nil {
			// A fetch is already running. We add ourself as a waiter.
			sync = gbs.inFlightSync
			sync.waiters++
			gbs.syncMu.Unlock()
			return sync, true, nil
		}
		draining := gbs.drainingSync
		if draining == nil {
			// No fetch currently running and nothing to drain.
			// Start a new sync and return that as what we block on.
			sync = gbs.startSyncLocked()
			gbs.syncMu.Unlock()
			return sync, true, nil
		}
		gbs.syncMu.Unlock()

		// An abandoned fetch is still winding down.
		// Block on that canceled sync finishing before we start a new sync.
		select {
		case <-draining.done:
		case <-ctx.Done():
			return nil, false, context.Cause(ctx)
		}
	}
}

// startSyncLocked starts a fetch whose sole waiter is the caller. Called with
// syncMu held. The fetch runs with the opener's values (see closeCtx): it is
// no one reader's, and a cancelled git it runs is reported to the opener's
// observer.
func (gbs *GitBlobstore) startSyncLocked() *inFlightSync {
	ctx, cancel := context.WithCancelCause(gbs.closeCtx)
	sync := &inFlightSync{
		done:    make(chan struct{}),
		cancel:  cancel,
		waiters: 1,
	}
	gbs.inFlightSync = sync
	// The fetch gets a goroutine of its own because it outlives the reader that
	// started it whenever another reader is still waiting on it.
	go func() {
		defer cancel(nil)
		defer gbs.finishSync(sync)
		sync.err = gbs.fetchAndMergeForRead(ctx)
	}()
	return sync
}

// finishSync publishes the result of a finished fetch to its waiters and retires
// it, which lets the next fetch start.
func (gbs *GitBlobstore) finishSync(sync *inFlightSync) {
	gbs.syncMu.Lock()
	if gbs.inFlightSync == sync {
		gbs.inFlightSync = nil
	}
	if gbs.drainingSync == sync {
		gbs.drainingSync = nil
	}
	gbs.syncMu.Unlock()
	close(sync.done)
}

// doneWaiting takes the caller out of |sync|'s waiters and cancels the fetch if
// it was still inflight when the last waiter was removed.
//
// Cancellation is asynchronous: waiting for the git process to die is not
// work a canceled waiter needs to do. GitBlobstore tracks the draining fetch
// in |drainingSync| and whoever wants the next fetch has to wait for it before
// starting their own.
func (gbs *GitBlobstore) doneWaiting(sync *inFlightSync) {
	gbs.syncMu.Lock()
	sync.waiters--
	abandoned := sync.waiters == 0 && gbs.inFlightSync == sync
	if abandoned {
		gbs.inFlightSync = nil
		gbs.drainingSync = sync
	}
	gbs.syncMu.Unlock()

	if abandoned {
		sync.cancel(errGitSyncAbandoned)
	}
}

// quiesceSyncs keeps new read-path fetches from starting and waits out any fetch
// already running. Readers still waiting on a canceled fetch will get |cause|.
// Pair every call with resumeSyncs, except from Close.
func (gbs *GitBlobstore) quiesceSyncs(cause error) {
	gbs.syncMu.Lock()
	gbs.syncsDisabled++
	sync, draining := gbs.inFlightSync, gbs.drainingSync
	if sync != nil {
		gbs.inFlightSync = nil
		gbs.drainingSync = sync
	}
	gbs.syncMu.Unlock()

	if sync != nil {
		sync.cancel(cause)
		<-sync.done
	}
	if draining != nil {
		<-draining.done
	}
}

// resumeSyncs undoes one quiesceSyncs, letting read-path fetches start again.
func (gbs *GitBlobstore) resumeSyncs() {
	gbs.syncMu.Lock()
	gbs.syncsDisabled--
	gbs.syncMu.Unlock()
}

// fetchAndMergeForRead fetches the remote ref and brings the cache up to date
// with it. Only syncForRead may call it: it is what keeps one running at a time.
func (gbs *GitBlobstore) fetchAndMergeForRead(ctx context.Context) error {
	// A sync whose take another, possibly older, take beat looks again; the
	// next look starts after that take, so it applies unless yet another
	// lands while it looks.
	for {
		taken, err := gbs.syncOnce(ctx)
		if err != nil || taken {
			return err
		}
	}
}

// syncOnce fetches the remote head and takes its tree, and reports whether
// the cache now holds it.
func (gbs *GitBlobstore) syncOnce(ctx context.Context) (bool, error) {
	epoch := gbs.observeCache()
	head, err := gbs.fetchHead(ctx)
	if err != nil {
		return false, err
	}
	if head == "" {
		// An empty store, which the cache holds already: this is required
		// for NBS open (manifest ParseIfExists) against a freshly-initialized
		// remote.
		return true, nil
	}
	return gbs.mergeCacheFromHead(ctx, epoch, head)
}

// fetchHead fetches the remote head into the tracking ref and returns it, or
// "" when the remote ref does not exist: an empty store. A failed fetch is a
// gitblobstoreFetchRefError, which a write retries.
func (gbs *GitBlobstore) fetchHead(ctx context.Context) (git.OID, error) {
	if err := gbs.api.FetchRef(ctx, gbs.remoteName, gbs.remoteRef, gbs.remoteTrackingRef); err != nil {
		var rnf *git.RefNotFoundError
		if errors.As(err, &rnf) && rnf.Ref == gbs.remoteRef {
			return "", nil
		}
		return "", &gitblobstoreFetchRefError{err: err}
	}
	head, ok, err := gbs.api.TryResolveRefCommit(ctx, gbs.remoteTrackingRef)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", &git.RefNotFoundError{Ref: gbs.remoteTrackingRef}
	}
	return head, nil
}

type gitblobstoreFetchRefError struct {
	err error
}

func (e *gitblobstoreFetchRefError) Error() string { return e.err.Error() }
func (e *gitblobstoreFetchRefError) Unwrap() error { return e.err }

// parentCommit is the remote head a write commits on top of, and the
// recursive listing of its tree. An empty remote has no head (""), which is
// also the lease that says the remote ref must still be missing, and lists
// nothing.
type parentCommit struct {
	head git.OID
	tree []git.TreeEntry
}

// fetchParentForWrite fetches the remote head a write builds on, points the
// owned local ref at it, and lists its tree, once: the listing builds the
// commit, answers CheckAndPutManifest's version check, and is taken into the cache.
// [LAW:one-source-of-truth] A write's fetch is a sync like a read's, taken in
// the same order and looked at again when another head's take beats it, so a
// write that loses its race leaves the cache where its CheckAndPutError says
// the remote is.
func (gbs *GitBlobstore) fetchParentForWrite(ctx context.Context) (parentCommit, error) {
	for {
		parent, taken, err := gbs.fetchParentOnce(ctx)
		if err != nil || taken {
			return parent, err
		}
	}
}

// fetchParentOnce fetches and lists a write's parent and takes it into the
// cache, reporting whether the cache now holds it.
func (gbs *GitBlobstore) fetchParentOnce(ctx context.Context) (parentCommit, bool, error) {
	epoch := gbs.observeCache()
	head, err := gbs.fetchHead(ctx)
	if err != nil {
		return parentCommit{}, false, err
	}
	if head == "" {
		// An empty remote: bootstrap on write.
		return parentCommit{}, true, nil
	}

	// Force-set owned local ref to remote head (remote is source-of-truth).
	if err := gbs.api.UpdateRef(ctx, gbs.localRef, head, "gitblobstore: sync write"); err != nil {
		return parentCommit{}, false, err
	}

	tree, err := gbs.api.ListTreeRecursive(ctx, head)
	if err != nil {
		return parentCommit{}, false, fmt.Errorf("gitblobstore: listing parent tree: %w", err)
	}
	return parentCommit{head: head, tree: tree}, gbs.takeListing(epoch, head, tree), nil
}

const infoBranchFileName = "DOLT_REMOTE.md"

func formatDoltRemoteInfo(remoteRef string, headOID git.OID, ts time.Time) []byte {
	return []byte(fmt.Sprintf(
		"This repository is being used as a Dolt remote.\n\nref=%s\n\nhead=%s\n\ntimestamp=%s\n",
		remoteRef, headOID, ts.UTC().Format(time.RFC3339),
	))
}

// pushInfoBranch creates and force-pushes a visible branch containing a single
// DOLT_REMOTE.md file with metadata about the Dolt remote. This is best-effort:
// failures are silently ignored and never affect the data write path.
func (gbs *GitBlobstore) pushInfoBranch(ctx context.Context, headOID git.OID) {
	if gbs.infoBranch == "" {
		return
	}

	infoRef := "refs/heads/" + gbs.infoBranch
	localInfoRef := "refs/dolt/info/" + gbs.infoBranch

	content := formatDoltRemoteInfo(gbs.remoteRef, headOID, time.Now())

	blobOID, err := gbs.api.HashObject(ctx, bytes.NewReader(content))
	if err != nil {
		return
	}

	treeOID, err := gbs.api.WriteTree(ctx, []git.TreeEntry{blobWrite(infoBranchFileName, blobOID, int64(len(content)))})
	if err != nil {
		return
	}

	commitOID, err := gbs.api.CommitTree(ctx, treeOID, nil, "dolt remote info", gbs.identity)
	if err != nil && gbs.identity == nil && isMissingGitIdentityErr(err) {
		commitOID, err = gbs.api.CommitTree(ctx, treeOID, nil, "dolt remote info", defaultGitBlobstoreIdentity())
	}
	if err != nil {
		return
	}

	if err := gbs.api.UpdateRef(ctx, localInfoRef, commitOID, "dolt remote info"); err != nil {
		return
	}

	_ = gbs.api.ForcePushRef(ctx, gbs.remoteName, localInfoRef, infoRef)
}

func (gbs *GitBlobstore) remoteManagedWrite(ctx context.Context, msg string, build func(parent parentCommit) (builtCommit, error)) (string, error) {
	if err := gbs.validateRemoteManaged(); err != nil {
		return "", err
	}

	gbs.writeMu.Lock()
	gbs.writeInProgress.Store(true)
	defer func() {
		gbs.writeInProgress.Store(false)
		gbs.writeMu.Unlock()
	}()

	policy := gbs.casRetryPolicy(ctx)

	var ver string
	op := func() error {
		parent, err := gbs.fetchParentForWrite(ctx)
		if err != nil {
			var fe *gitblobstoreFetchRefError
			if errors.As(err, &fe) {
				return fe.err
			}
			return backoff.Permanent(err)
		}

		// Apply this operation's changes on top of the remote head (or empty store).
		built, err := build(parent)
		if err != nil {
			return backoff.Permanent(err)
		}

		if err := gbs.api.UpdateRef(ctx, gbs.localRef, built.commit, msg); err != nil {
			return backoff.Permanent(err)
		}

		// Push local ref to remote with lease, noting the cache's epoch first:
		// a take after this may have seen the remote after the push.
		epoch := gbs.observeCache()
		if err := gbs.api.PushRefWithLease(ctx, gbs.remoteName, gbs.localRef, gbs.remoteRef, parent.head); err != nil {
			return err
		}

		// [LAW:no-silent-failure] The push landed, so nothing after it can
		// fail: an error now would tell the caller a landed write failed, and
		// CheckAndPutManifest would queue its flushed writes again. The version was
		// known before the push and the cache update needs no git.
		gbs.takeCommit(epoch, parent.tree, built)
		ver = built.version

		// Best-effort: update the visible info branch with current remote metadata.
		gbs.pushInfoBranch(ctx, built.commit)
		return nil
	}

	if err := backoff.Retry(op, policy); err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", err
	}
	return ver, nil
}

func (gbs *GitBlobstore) putWithRemoteSync(ctx context.Context, key string, plan putPlan, msg string) (string, error) {
	return gbs.remoteManagedWrite(ctx, msg, func(parent parentCommit) (builtCommit, error) {
		return gbs.buildCommit(ctx, parent, pendingWrite{key: key, plan: plan}, nil, keepEveryPath, msg)
	})
}

func (gbs *GitBlobstore) checkAndPutWithRemoteSync(ctx context.Context, expectedVersion, key string, totalSize int64, reader io.Reader, msg string, flushed []pendingWrite, keep keepPath) (string, error) {
	var cachedPlan *putPlan
	return gbs.remoteManagedWrite(ctx, msg, func(parent parentCommit) (builtCommit, error) {
		// [LAW:one-source-of-truth] The version checked is the key's in the
		// very tree the push's lease protects, not the cache's, which a
		// concurrent read may have moved.
		if actual := versionAt(parent.tree, key); actual != expectedVersion {
			return builtCommit{}, CheckAndPutError{Key: key, ExpectedVersion: expectedVersion, ActualVersion: actual}
		}
		if cachedPlan == nil {
			plan, err := gbs.planPutWrites(ctx, key, totalSize, reader)
			if err != nil {
				return builtCommit{}, err
			}
			cachedPlan = &plan
		}
		return gbs.buildCommit(ctx, parent, pendingWrite{key: key, plan: *cachedPlan}, flushed, keep, msg)
	})
}

// versionAt is the version |key| has in |tree|, a recursive listing: the id
// of the object at |key|, or "" where the tree holds nothing there.
func versionAt(tree []git.TreeEntry, key string) string {
	for _, e := range tree {
		if e.Name == key {
			return e.OID.String()
		}
	}
	return ""
}

func (gbs *GitBlobstore) Exists(ctx context.Context, key string) (bool, error) {
	key, err := normalizeGitTreePath(key)
	if err != nil {
		return false, err
	}

	// For non-manifest content-addressed keys, check the cache first.
	// If found, skip the remote fetch (covers putDeferred and prior fetches).
	if key != gitblobstoreManifestKey {
		if _, ok := gbs.cacheGetObject(key); ok {
			return true, nil
		}
		if gbs.syncedAbsent(key) {
			return false, nil
		}
	}

	if err := gbs.syncForRead(ctx); err != nil {
		return false, err
	}
	_, ok := gbs.cacheGetObject(key)
	return ok, nil
}

func (gbs *GitBlobstore) Get(ctx context.Context, key string, br BlobRange) (io.ReadCloser, uint64, string, error) {
	key, err := normalizeGitTreePath(key)
	if err != nil {
		return nil, 0, "", err
	}

	// For non-manifest content-addressed keys, try the cache first (covers
	// keys written via putDeferred or already fetched). Only fetch from
	// remote if the key isn't cached yet.
	if key != gitblobstoreManifestKey {
		if _, ok := gbs.cacheGetObject(key); ok {
			return gbs.getFromCache(ctx, key, br)
		}
		if gbs.syncedAbsent(key) {
			return nil, 0, "", NotFound{Key: key}
		}
	}

	if err := gbs.syncForRead(ctx); err != nil {
		return nil, 0, "", err
	}
	return gbs.getFromCache(ctx, key, br)
}

// RangeReadsWholeBlob reports that a ranged Get streams the whole blob, because git
// cat-file has no server-side range and must read from byte zero.
func (gbs *GitBlobstore) RangeReadsWholeBlob() bool {
	return true
}

var _ interface{ RangeReadsWholeBlob() bool } = (*GitBlobstore)(nil)

// SpoolDir returns the directory holding local copies of this store's blobs.
func (gbs *GitBlobstore) SpoolDir() *tempfiles.LockedDir {
	return gbs.spoolDir
}

var _ interface{ SpoolDir() *tempfiles.LockedDir } = (*GitBlobstore)(nil)

// PinBlob returns a function which reads the whole of |key| as it is now. It keeps working
// after a manifest update removes |key|, because it reads the git objects directly and they
// outlive the key. Only a git gc which finds them unreachable can remove them.
func (gbs *GitBlobstore) PinBlob(key string) (func(context.Context) (io.ReadCloser, error), error) {
	key, err := normalizeGitTreePath(key)
	if err != nil {
		return nil, err
	}
	_, parts, totalSize, err := gbs.cachedParts(key)
	if err != nil {
		return nil, err
	}
	slices, err := sliceChunkParts(parts, 0, int64(totalSize))
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context) (io.ReadCloser, error) {
		return &multiPartReadCloser{ctx: ctx, api: gbs.api, slices: slices}, nil
	}, nil
}

// syncedAbsent reports that |key| does not exist, on the authority of the cache
// alone, so the caller can skip fetching to find that out.
//
// The cache holds the complete recursive listing of the commit it was merged
// from, plus this blobstore's own pending writes, so a key missing from it does
// not exist as of that commit. Answering from the cache puts an absent key on
// the same footing as a present one, which is already served as of that commit
// rather than re-checked against the remote.
//
// A non-manifest key is content-addressed, so the only thing a fetch could add
// is a key another writer has since pushed. Callers reach such a key by way of
// the manifest naming it, and the manifest always fetches because it is never
// served from the cache, so the sync that delivers a new manifest also delivers
// the keys it names.
func (gbs *GitBlobstore) syncedAbsent(key string) bool {
	if key == gitblobstoreManifestKey {
		return false
	}
	if !gbs.hasSyncedHead() {
		return false
	}
	_, ok := gbs.cacheGetObject(key)
	return !ok
}

func (gbs *GitBlobstore) getFromCache(ctx context.Context, key string, br BlobRange) (io.ReadCloser, uint64, string, error) {
	obj, parts, totalSize, err := gbs.cachedParts(key)
	if err != nil {
		return nil, 0, "", err
	}
	start, end, err := normalizeRange(int64(totalSize), br.offset, br.length)
	if err != nil {
		return nil, totalSize, "", err
	}
	slices, err := sliceChunkParts(parts, start, end)
	if err != nil {
		return nil, totalSize, "", err
	}
	// Per-key version: the object id at this key, a blob's or a tree's. A
	// ranged read streams each part it touches from byte zero
	// (RangeReadsWholeBlob), which is why NBS spools a git-backed table file
	// once rather than reading it range by range.
	return &multiPartReadCloser{ctx: ctx, api: gbs.api, slices: slices}, totalSize, obj.OID.String(), nil
}

// cachedParts returns the cached object at |key|, the blobs that hold its
// bytes in order, and their total size: an inline blob is its own one part, a
// chunked object a tree of numbered parts.
func (gbs *GitBlobstore) cachedParts(key string) (git.TreeEntry, []chunkPartRef, uint64, error) {
	obj, ok := gbs.cacheGetObject(key)
	if !ok {
		return obj, nil, 0, NotFound{Key: key}
	}
	switch obj.Type {
	case git.ObjectTypeBlob:
		return obj, []chunkPartRef{{oidHex: obj.OID.String(), size: uint64(obj.Size)}}, uint64(obj.Size), nil
	case git.ObjectTypeTree:
		entries, ok := gbs.cacheListChildren(key)
		if !ok {
			return obj, nil, 0, NotFound{Key: key}
		}
		parts, total, err := validateAndSizeChunkedParts(entries)
		return obj, parts, total, err
	default:
		return obj, nil, 0, fmt.Errorf("gitblobstore: unsupported object type %q for key %q", obj.Type, key)
	}
}

func validateAndSizeChunkedParts(entries []git.TreeEntry) ([]chunkPartRef, uint64, error) {
	if len(entries) == 0 {
		return nil, 0, fmt.Errorf("gitblobstore: chunked tree has no parts")
	}

	// GitBlobstore chunked trees use fixed-width 4-digit part names: 0001, 0002, ...
	if len(entries[0].Name) != gitblobstorePartNameWidth {
		return nil, 0, fmt.Errorf("gitblobstore: invalid part name %q (expected width %d)", entries[0].Name, gitblobstorePartNameWidth)
	}

	parts := make([]chunkPartRef, 0, len(entries))
	var total uint64
	for i, e := range entries {
		if e.Type != git.ObjectTypeBlob {
			return nil, 0, fmt.Errorf("gitblobstore: invalid part %q: expected blob, got %q", e.Name, e.Type)
		}
		if len(e.Name) != gitblobstorePartNameWidth {
			return nil, 0, fmt.Errorf("gitblobstore: invalid part name %q (expected width %d)", e.Name, gitblobstorePartNameWidth)
		}
		n, err := strconv.Atoi(e.Name)
		if err != nil {
			return nil, 0, fmt.Errorf("gitblobstore: invalid part name %q (expected digits): %w", e.Name, err)
		}
		if n != i+1 {
			want := fmt.Sprintf("%0*d", gitblobstorePartNameWidth, i+1)
			return nil, 0, fmt.Errorf("gitblobstore: invalid part name %q (expected %q)", e.Name, want)
		}
		if want := fmt.Sprintf("%0*d", gitblobstorePartNameWidth, n); want != e.Name {
			return nil, 0, fmt.Errorf("gitblobstore: invalid part name %q (expected %q)", e.Name, want)
		}

		sz := uint64(e.Size)
		if sz > math.MaxUint64-total {
			return nil, 0, fmt.Errorf("gitblobstore: total size overflow")
		}
		total += sz
		parts = append(parts, chunkPartRef{oidHex: e.OID.String(), size: sz})
	}
	return parts, total, nil
}

// deferrable reports whether a write to |key| may wait in the queue for the
// next manifest commit: a key of one path segment, which every tree can take,
// since a write replaces whatever its key held. A nested key commits at once,
// so a tree that cannot hold it, with a file at one of its parents, is
// refused to the write that asked, rather than to every later manifest
// commit the queued write would fail. The manifest always commits at once.
// [LAW:single-enforcer] WriteTree stays the one judge of what a tree can hold.
func deferrable(key string) bool {
	return key != gitblobstoreManifestKey && !strings.Contains(key, "/")
}

func (gbs *GitBlobstore) Put(ctx context.Context, key string, totalSize int64, reader io.Reader) (string, error) {
	key, err := normalizeGitTreePath(key)
	if err != nil {
		return "", err
	}

	// A deferrable key skips remote sync entirely: check cache, hash locally,
	// and defer the write to be flushed in the next CheckAndPutManifest.
	if deferrable(key) {
		if obj, ok := gbs.cacheGetObject(key); ok {
			return obj.OID.String(), nil
		}
		plan, err := gbs.planPutWrites(ctx, key, totalSize, reader)
		if err != nil {
			return "", err
		}
		return gbs.enqueuePendingWrite(key, plan), nil
	}

	// Any other key commits now.
	msg := fmt.Sprintf("gitblobstore: put %s", key)
	plan, err := gbs.planPutWrites(ctx, key, totalSize, reader)
	if err != nil {
		return "", err
	}
	return gbs.putWithRemoteSync(ctx, key, plan, msg)
}

// cacheUpdateForPlan updates the in-memory cache for a locally-hashed putPlan
// so that subsequent reads (e.g. Concatenate source resolution) can find the data.
func (gbs *GitBlobstore) cacheUpdateForPlan(plan putPlan) {
	gbs.cacheMu.Lock()
	defer gbs.cacheMu.Unlock()
	gbs.mergeCacheEntriesLocked(plan.entries(), func(string) bool { return false })
}

func (gbs *GitBlobstore) planPutWrites(ctx context.Context, key string, totalSize int64, reader io.Reader) (putPlan, error) {
	// Minimal policy: chunk only when explicitly enabled and |totalSize| exceeds MaxPartSize.
	if gbs.maxPartSize == 0 || totalSize <= 0 || uint64(totalSize) <= gbs.maxPartSize {
		counted := &countingReader{r: reader}
		blobOID, err := gbs.api.HashObject(ctx, counted)
		if err != nil {
			return putPlan{}, err
		}
		return putPlan{key: blobWrite(key, blobOID, counted.n)}, nil
	}

	parts, err := gbs.hashParts(ctx, reader)
	if err != nil {
		return putPlan{}, err
	}
	if len(parts) == 0 {
		return putPlan{}, fmt.Errorf("gitblobstore: chunked write for key %q produced no parts", key)
	}

	entries := make([]git.TreeEntry, len(parts))
	for i, p := range parts {
		entries[i] = blobWrite(fmt.Sprintf("%0*d", gitblobstorePartNameWidth, i+1), git.OID(p.oidHex), int64(p.size))
	}
	treeOID, err := git.TreeOID(entries)
	if err != nil {
		return putPlan{}, err
	}
	for i := range entries {
		entries[i].Name = key + "/" + entries[i].Name
	}
	return putPlan{key: git.TreeEntry{Mode: "040000", Type: git.ObjectTypeTree, OID: treeOID, Name: key}, parts: entries}, nil
}

func (gbs *GitBlobstore) hashParts(ctx context.Context, reader io.Reader) (parts []chunkPartRef, err error) {
	max := int64(gbs.maxPartSize)
	if max <= 0 {
		return nil, fmt.Errorf("gitblobstore: invalid maxPartSize %d", gbs.maxPartSize)
	}

	buf := make([]byte, max)
	for {
		n, rerr := io.ReadFull(reader, buf)
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				break
			}
			if !errors.Is(rerr, io.ErrUnexpectedEOF) {
				return nil, rerr
			}
			// ErrUnexpectedEOF: process final short chunk and stop.
		}
		if n == 0 {
			break
		}
		partBytes := append([]byte(nil), buf[:n]...)
		oid, err := gbs.api.HashObject(ctx, bytes.NewReader(partBytes))
		if err != nil {
			return nil, err
		}
		parts = append(parts, chunkPartRef{oidHex: oid.String(), size: uint64(n)})
		if errors.Is(rerr, io.ErrUnexpectedEOF) {
			break
		}
	}
	return parts, nil
}

// blobWrite is the tree entry for writing blob |oid| of |size| bytes at |path|.
func blobWrite(path string, oid git.OID, size int64) git.TreeEntry {
	return git.TreeEntry{Mode: "100644", Type: git.ObjectTypeBlob, OID: oid, Name: path, Size: size}
}

// countingReader counts the bytes read through it.
type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

func (gbs *GitBlobstore) casRetryPolicy(ctx context.Context) backoff.BackOff {
	const maxRetries = 31 // 32 total attempts (initial + retries)
	bo := backoff.NewExponentialBackOff()
	bo.InitialInterval = 5 * time.Millisecond
	bo.Multiplier = 2
	bo.MaxInterval = 320 * time.Millisecond
	bo.RandomizationFactor = 0 // deterministic; can add jitter later if needed
	bo.Reset()
	return backoff.WithContext(backoff.WithMaxRetries(bo, maxRetries), ctx)
}

// builtCommit is a commit a write built: the version it gives the key, every
// entry its writes placed, and the paths of its parent's tree it removed. Once
// the commit is pushed, the cache forgets |removed| and takes |written|.
type builtCommit struct {
	commit  git.OID
	version string
	written []git.TreeEntry
	removed []string
}

// buildCommit commits |write|, preceded by the |flushed| writes it carries,
// over |parent|, keeping the paths of the parent's tree |keep| keeps.
func (gbs *GitBlobstore) buildCommit(ctx context.Context, parent parentCommit, write pendingWrite, flushed []pendingWrite, keep keepPath, msg string) (builtCommit, error) {
	writes := append(slices.Clone(flushed), write)
	tree, pruned, replaced := commitTree(parent.tree, keep, writes)
	treeOID, err := gbs.api.WriteTree(ctx, tree)
	if err != nil {
		return builtCommit{}, err
	}

	// Use parent commit when available so git push can compute incremental deltas
	// instead of enumerating the full tree. Sever history at the configured
	// limit, or on pruning when enabled, so git gc can reclaim obsolete objects.
	parentPtr, err := gbs.historyParent(ctx, parent.head, len(pruned))
	if err != nil {
		return builtCommit{}, err
	}
	commitOID, err := gbs.api.CommitTree(ctx, treeOID, parentPtr, msg, gbs.identity)
	if err != nil && gbs.identity == nil && isMissingGitIdentityErr(err) {
		commitOID, err = gbs.api.CommitTree(ctx, treeOID, parentPtr, msg, defaultGitBlobstoreIdentity())
	}
	if err != nil {
		return builtCommit{}, err
	}
	var written []git.TreeEntry
	for _, w := range writes {
		written = append(written, w.plan.entries()...)
	}
	return builtCommit{commit: commitOID, version: write.plan.key.OID.String(), written: written, removed: append(pruned, replaced...)}, nil
}

// historyParent decides whether the next commit over |parent|, "" for an empty
// remote, retains the existing history.
func (gbs *GitBlobstore) historyParent(ctx context.Context, parent git.OID, prunedEntries int) (*git.OID, error) {
	if parent == "" {
		return nil, nil
	}
	if gbs.resetOnPrune && prunedEntries > 0 {
		return nil, nil
	}
	if gbs.maxHistoryCommits == 0 {
		return &parent, nil
	}
	depth, err := gbs.api.RevListCount(ctx, parent, gbs.maxHistoryCommits)
	if err != nil {
		return nil, fmt.Errorf("gitblobstore: counting history commits: %w", err)
	}
	if depth >= gbs.maxHistoryCommits {
		return nil, nil
	}
	return &parent, nil
}

// commitTree returns the listing of the tree a commit of |writes| over
// |parentTree| holds, sorted by path, with the paths |keep| prunes from the
// parent and the paths the writes replace. A write replaces everything at and
// under its key, so a chunked key's old parts never outlive it.
// [LAW:dataflow-not-control-flow] Every write takes the same steps, whatever
// shape its key had before; WriteTree refuses a write beneath a file.
func commitTree(parentTree []git.TreeEntry, keep keepPath, writes []pendingWrite) (tree []git.TreeEntry, pruned, replaced []string) {
	byPath := make(map[string]git.TreeEntry, len(parentTree))
	for _, e := range parentTree {
		if keep(e.Name) {
			byPath[e.Name] = e
		} else {
			pruned = append(pruned, e.Name)
		}
	}
	for _, w := range writes {
		for path := range byPath {
			if keyHoldsPath(w.key, path) {
				delete(byPath, path)
				replaced = append(replaced, path)
			}
		}
		for _, e := range w.plan.entries() {
			byPath[e.Name] = e
		}
	}
	for _, e := range byPath {
		if e.Type != git.ObjectTypeTree {
			tree = append(tree, e)
		}
	}
	slices.SortFunc(tree, func(a, b git.TreeEntry) int { return strings.Compare(a.Name, b.Name) })
	slices.Sort(replaced)
	return tree, pruned, replaced
}

// keyHoldsPath reports whether |path| is |key| or lies under it.
func keyHoldsPath(key, path string) bool {
	return path == key || strings.HasPrefix(path, key+"/")
}

// keepPath says whether a commit keeps a path its parent's tree holds.
type keepPath func(path string) bool

func keepEveryPath(string) bool { return true }

// keepManifestTables keeps the manifest and the table files |manifest| names,
// pruning every other path.
func keepManifestTables(manifest []byte) keepPath {
	names := parseManifestTableNames(manifest)
	if names == nil {
		// [LAW:no-silent-failure] exception: a manifest this parser cannot
		// read prunes nothing, as upstream does. Failing the write instead
		// would block every push of a manifest version newer than the parser.
		return keepEveryPath
	}
	allowed := make(map[string]bool, len(names))
	for _, n := range names {
		allowed[n] = true
	}
	return func(path string) bool { return isPathReferencedByManifest(path, allowed) }
}

func (gbs *GitBlobstore) CheckAndPutManifest(ctx context.Context, expectedVersion string, contents []byte) (string, error) {
	key := gitblobstoreManifestKey
	msg := fmt.Sprintf("gitblobstore: checkandput %s", key)

	// Writing the manifest flushes the pending writes it references in a single
	// commit+push, and prunes every other path. A pending write the manifest
	// does not reference stays queued: committed now, a later flush would prune
	// it while still live. A manifest the parser cannot read keeps every path,
	// so it flushes everything.
	keep := keepManifestTables(contents)

	gbs.pendingMu.Lock()
	pending := gbs.pendingWrites
	gbs.pendingWrites = nil
	gbs.pendingMu.Unlock()

	var toFlush, deferred []pendingWrite
	for _, pw := range pending {
		if keep(pw.key) {
			toFlush = append(toFlush, pw)
		} else {
			deferred = append(deferred, pw)
		}
	}

	ver, err := gbs.checkAndPutWithRemoteSync(ctx, expectedVersion, key, int64(len(contents)), bytes.NewReader(contents), msg, toFlush, keep)

	// On failure, re-queue everything we drained; on success, keep the
	// deferred (unreferenced) writes pending.
	requeue := deferred
	if err != nil {
		requeue = pending
	}
	gbs.pendingMu.Lock()
	gbs.pendingWrites = append(requeue, gbs.pendingWrites...)
	gbs.pendingMu.Unlock()
	return ver, err
}

func (gbs *GitBlobstore) Concatenate(ctx context.Context, key string, sources []string) (string, error) {
	var err error
	key, err = normalizeGitTreePath(key)
	if err != nil {
		return "", err
	}
	if len(sources) == 0 {
		return "", fmt.Errorf("gitblobstore: concatenate requires at least one source")
	}
	normSources := make([]string, 0, len(sources))
	for _, src := range sources {
		norm, err := normalizeGitTreePath(src)
		if err != nil {
			return "", err
		}
		normSources = append(normSources, norm)
	}
	sources = normSources

	if deferrable(key) {
		return gbs.concatenateDeferred(ctx, key, sources)
	}

	msg := fmt.Sprintf("gitblobstore: concatenate %s", key)
	return gbs.remoteManagedWrite(ctx, msg, func(parent parentCommit) (builtCommit, error) {
		if parent.head == "" {
			return builtCommit{}, NotFound{Key: key}
		}
		plan, err := gbs.planConcatenation(ctx, key, sources)
		if err != nil {
			return builtCommit{}, err
		}
		return gbs.buildCommit(ctx, parent, pendingWrite{key: key, plan: plan}, nil, keepEveryPath, msg)
	})
}

// concatenateDeferred handles Concatenate for non-manifest keys without remote sync.
// Sources are read from the local cache/git objects (populated by prior Puts).
func (gbs *GitBlobstore) concatenateDeferred(ctx context.Context, key string, sources []string) (string, error) {
	// Fast-succeed if key already in cache.
	if obj, ok := gbs.cacheGetObject(key); ok {
		return obj.OID.String(), nil
	}

	plan, err := gbs.planConcatenation(ctx, key, sources)
	if err != nil {
		return "", err
	}

	return gbs.enqueuePendingWrite(key, plan), nil
}

// planConcatenation computes the total size of sources, opens a concatenated
// reader, and returns a putPlan for the result key.
func (gbs *GitBlobstore) planConcatenation(ctx context.Context, key string, sources []string) (putPlan, error) {
	totalSz, err := gbs.totalSize(sources)
	if err != nil {
		return putPlan{}, err
	}
	rc := &concatReadCloser{
		ctx:  ctx,
		keys: sources,
		open: func(ctx context.Context, k string) (io.ReadCloser, error) {
			rc, _, _, err := gbs.getFromCache(ctx, k, AllRange)
			return rc, err
		},
	}
	defer rc.Close()
	return gbs.planPutWrites(ctx, key, totalSz, rc)
}

// enqueuePendingWrite appends a deferred write to pendingWrites, updates the
// cache optimistically, and returns the version the key will have once the
// write is pushed.
func (gbs *GitBlobstore) enqueuePendingWrite(key string, plan putPlan) string {
	gbs.pendingMu.Lock()
	gbs.pendingWrites = append(gbs.pendingWrites, pendingWrite{key: key, plan: plan})
	gbs.pendingMu.Unlock()
	gbs.cacheUpdateForPlan(plan)
	return plan.key.OID.String()
}

// totalSize sums the sizes of the cached objects at |sources| and returns the
// total as int64. Returns an error on overflow or if any source is missing.
func (gbs *GitBlobstore) totalSize(sources []string) (int64, error) {
	var total uint64
	for _, src := range sources {
		_, _, sz, err := gbs.cachedParts(src)
		if err != nil {
			return 0, err
		}
		if sz > math.MaxUint64-total {
			return 0, fmt.Errorf("gitblobstore: concatenated size overflow")
		}
		total += sz
	}
	if total > uint64(math.MaxInt64) {
		return 0, fmt.Errorf("gitblobstore: concatenated size %d overflows int64", total)
	}
	return int64(total), nil
}

func skipN(r io.Reader, n int64) error {
	if n <= 0 {
		return nil
	}
	_, err := io.CopyN(io.Discard, r, n)
	return err
}

func normalizeRange(total int64, offset int64, length int64) (start, end int64, err error) {
	if total < 0 {
		return 0, 0, fmt.Errorf("invalid total size %d", total)
	}
	if length < 0 {
		return 0, 0, fmt.Errorf("invalid length %d", length)
	}
	start = offset
	if start < 0 {
		start = max(total+start, 0)
	}
	if start > total {
		return 0, 0, fmt.Errorf("invalid offset %d for total size %d", offset, total)
	}
	if length == 0 {
		end = total
	} else {
		end = start + length
		if end < start {
			return 0, 0, fmt.Errorf("range overflow")
		}
		if end > total {
			end = total
		}
	}
	return start, end, nil
}

func sliceChunkParts(parts []chunkPartRef, start, end int64) ([]chunkPartSlice, error) {
	if start < 0 || end < 0 || end < start {
		return nil, fmt.Errorf("invalid start/end: %d/%d", start, end)
	}
	if start == end {
		return nil, nil
	}

	var (
		out []chunkPartSlice
		pos int64
	)

	for _, p := range parts {
		if p.size == 0 {
			return nil, fmt.Errorf("invalid part size 0")
		}
		partStart := pos
		partEnd := pos + int64(p.size)
		if partEnd < partStart {
			return nil, fmt.Errorf("part size overflow")
		}

		if end <= partStart {
			break
		}
		if start >= partEnd {
			pos = partEnd
			continue
		}

		s := start
		if s < partStart {
			s = partStart
		}
		e := end
		if e > partEnd {
			e = partEnd
		}
		if e > s {
			out = append(out, chunkPartSlice{
				oidHex: p.oidHex,
				offset: s - partStart,
				length: e - s,
			})
		}
		pos = partEnd
	}

	if len(out) == 0 {
		return nil, fmt.Errorf("range [%d,%d) not covered by parts", start, end)
	}
	var covered int64
	for _, s := range out {
		covered += s.length
	}
	if covered != (end - start) {
		return nil, fmt.Errorf("range [%d,%d) not fully covered by parts", start, end)
	}
	return out, nil
}

func defaultGitBlobstoreIdentity() *git.Identity {
	// Deterministic fallback identity for environments without git identity configured.
	return &git.Identity{Name: "dolt gitblobstore", Email: "gitblobstore@dolt.invalid"}
}

func isMissingGitIdentityErr(err error) bool {
	var ce *git.CmdError
	if !errors.As(err, &ce) {
		return false
	}
	msg := strings.ToLower(string(ce.Output))
	// Common git messages:
	// - "Author identity unknown"
	// - "fatal: unable to auto-detect email address"
	// - "fatal: empty ident name"
	return strings.Contains(msg, "author identity unknown") ||
		strings.Contains(msg, "unable to auto-detect email address") ||
		strings.Contains(msg, "empty ident name")
}

// normalizeGitTreePath normalizes and validates a blobstore key for use as a git tree path.
//
// Rules:
// - convert Windows-style separators: "\" -> "/"
// - disallow absolute paths (leading "/")
// - disallow empty segments and trailing "/"
// - disallow "." and ".." segments
// - disallow NUL bytes
func normalizeGitTreePath(key string) (string, error) {
	if strings.ContainsRune(key, '\x00') {
		return "", fmt.Errorf("invalid git blobstore key (NUL byte): %q", key)
	}
	key = strings.ReplaceAll(key, "\\", "/")
	if key == "" {
		return "", fmt.Errorf("invalid git blobstore key (empty)")
	}
	if strings.HasPrefix(key, "/") {
		return "", fmt.Errorf("invalid git blobstore key (absolute path): %q", key)
	}

	parts := strings.Split(key, "/")
	for _, p := range parts {
		if p == "" {
			return "", fmt.Errorf("invalid git blobstore key (empty path segment): %q", key)
		}
		if p == "." || p == ".." {
			return "", fmt.Errorf("invalid git blobstore key (path traversal): %q", key)
		}
		if strings.ContainsRune(p, '\x00') {
			return "", fmt.Errorf("invalid git blobstore key (NUL byte): %q", key)
		}
	}
	return key, nil
}
