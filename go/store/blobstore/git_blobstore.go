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
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/google/uuid"
	fslock "github.com/promptctl/primitives/filelock"

	git "github.com/dolthub/dolt/go/store/blobstore/internal/git"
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
	// written by git ahead of the commit, so the key's version is known before
	// any commit holds it.
	key git.TreeEntry
	// parts are a chunked key's numbered part blobs, key/0001 onward, and
	// nothing for a key held inline.
	parts []git.TreeEntry
}

func (p putPlan) entries() []git.TreeEntry {
	return append([]git.TreeEntry{p.key}, p.parts...)
}

// pendingWrite holds a deferred non-manifest write that will be flushed
// in a single commit+push when CheckAndPut("manifest") is called.
type pendingWrite struct {
	key  string
	plan putPlan
}

type multiPartReadCloser struct {
	ctx  context.Context
	open openSlice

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
	rc, err := m.open(m.ctx, s)
	if err != nil {
		return err
	}
	m.curRC = rc
	m.rem = s.length
	return nil
}

// openSlice returns a reader positioned at a part slice's offset.
type openSlice func(ctx context.Context, s chunkPartSlice) (io.ReadCloser, error)

// streamSlice opens a slice by streaming its part through git and discarding
// the bytes before the slice's offset: right for one sequential pass.
func streamSlice(api git.GitAPI) openSlice {
	return func(ctx context.Context, s chunkPartSlice) (io.ReadCloser, error) {
		rc, err := api.BlobReader(ctx, git.OID(s.oidHex))
		if err != nil {
			return nil, err
		}
		if err := skipN(rc, s.offset); err != nil {
			return nil, errors.Join(err, rc.Close())
		}
		return rc, nil
	}
}

// openMaterializedSlice opens a slice from its part's materialized copy, so
// the many ranged reads of one part stream it through git once and each
// reaches its offset with a seek.
func (gbs *GitBlobstore) openMaterializedSlice(ctx context.Context, s chunkPartSlice) (io.ReadCloser, error) {
	f, err := gbs.openMaterialized(ctx, git.OID(s.oidHex))
	if err != nil {
		return nil, err
	}
	if _, err := f.Seek(s.offset, io.SeekStart); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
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
	// closeCtx is the opener's context without its cancellation. Close has
	// none of its own, and runs its git on this one: the opener's values,
	// such as the observer a cancelled git is reported to, reach Close's git,
	// and a cancel that ended the opener's work does not stop Close's.
	closeCtx context.Context
	// gcTimeout bounds the periodic gc Close runs.
	gcTimeout         time.Duration
	gitDir            string
	remoteRef         string
	localRef          string
	runner            *git.Runner
	api               git.GitAPI
	remoteName        string
	remoteTrackingRef string
	// lastKnownRef is the one ref this instance leaves behind when it closes:
	// the remote state it last knew, shared by every instance on this remote.
	lastKnownRef string
	// writeMu serializes operations that mutate shared git refs and/or perform
	// remote-managed write workflows (commit + push + cache update). Reads
	// never take it: a read does not wait for a push.
	writeMu sync.Mutex
	// pendingMu guards pendingWrites, which may be appended to by non-manifest Put/Concatenate
	// while being flushed by CheckAndPut("manifest").
	pendingMu sync.Mutex
	// identity, when non-nil, is used as the author/committer identity for new commits.
	// When nil, we prefer whatever identity git derives from env/config, falling back
	// to a deterministic default only if git reports the identity is missing.
	identity *git.Identity
	// maxPartSize, when non-zero, enables the chunked-object representation for objects
	// written by Put/CheckAndPut/Concatenate. When enabled, no single part blob created
	// by this blobstore should exceed maxPartSize bytes.
	//
	// A zero value means "disabled" (store values inline as a single git blob).
	maxPartSize uint64

	// pendingWrites accumulates non-manifest writes that will be flushed in a single
	// commit+push when CheckAndPut("manifest") is called. This avoids per-key
	// fetch/commit/push cycles for content-addressed (immutable) table file blobs.
	// Guarded by gbs.pendingMu.
	pendingWrites []pendingWrite

	// fetching holds one read's fetch into remoteTrackingRef, from the fetch
	// until the read of the head it wrote. A write fetches into localRef,
	// under writeMu.
	fetching chan struct{}

	// writerHold is this instance's shared hold on the cache repository's
	// writers lock (writersLockPath).
	writerHold writerHold

	// cacheMu guards all cache fields below.
	cacheMu sync.RWMutex
	// cacheHead is the remote head whose tree the cache last took, fetched or
	// pushed by this instance. Empty until the first sync, and after a pushed
	// commit the cache could not take in order.
	cacheHead git.OID
	// lastKnownHead is the newest remote commit this instance took or pushed,
	// which Close publishes. It is cacheHead, except after a pushed commit the
	// cache could not take in order: the cache then holds no head, and the
	// head of the take that beat it, this commit or a later one, is still one
	// this repository has.
	lastKnownHead git.OID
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

	// materializeMu guards materializeDir and materializedBlobs.
	materializeMu sync.Mutex
	// materializeDir is the temp directory holding the local copies of git
	// blobs materialized for ranged reads: "" until the first copy makes it.
	// Close removes it.
	materializeDir string
	// materializedBlobs maps an immutable blob OID to its local materialized copy.
	// Git blobs are content-addressed, so the mapping never goes stale: a partial
	// (ranged) read streams the whole blob to a seekable file exactly once, and
	// every subsequent range is served from that file instead of re-streaming —
	// and re-inflating — the entire blob from byte 0. Close sets it to nil:
	// there is then nowhere a copy could go that anything would remove.
	materializedBlobs map[git.OID]*materializedBlob
	// dirUses counts the uses of materializeDir in flight — a copy into it, a
	// wait for that copy, an open of a file in it — which Close waits for
	// before it removes the directory.
	dirUses sync.WaitGroup
	// closing ends when Close begins, and with it every copy in flight, so
	// Close's wait for dirUses is bounded by git stopping, not by a reader.
	closing    context.Context
	stopCopies context.CancelFunc
}

// materializedBlob is a git blob copied once to a local seekable file so that
// repeated ranged reads (e.g. NBS table-file footer/index/chunk reads) serve
// from the file rather than re-streaming the blob through `git cat-file`. ready
// is closed once path/err are populated; concurrent readers of the same OID
// wait on it so the blob is streamed only once.
type materializedBlob struct {
	ready chan struct{}
	path  string
	err   error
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
	// Identity, when non-nil, forces the author/committer identity for commits created by write paths.
	Identity *git.Identity
	// MaxPartSize enables chunked-object writes when non-zero.
	// Read paths always support chunked objects if encountered.
	MaxPartSize uint64
	// RemoteName is the git remote name to use for remote-managed mode (e.g. "origin").
	// If empty, it defaults to "origin".
	RemoteName string
}

// NewGitBlobstoreWithOptions creates a GitBlobstore rooted at |gitDir| and |ref|.
// defaultSyncForReadTTL is the default dedup window for syncForRead. Back-to-back
// reads within this window reuse the cached state instead of re-fetching from remote.
// The write path (fetchAlignAndMergeForWrite) always does its own unconditional fetch,
// so this only affects read-path callers (Get/Exists).
const defaultSyncForReadTTL = 1 * time.Second

func NewGitBlobstoreWithOptions(ctx context.Context, gitDir, ref string, opts GitBlobstoreOptions) (*GitBlobstore, error) {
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

	closing, stopCopies := context.WithCancel(context.Background())
	return &GitBlobstore{
		closeCtx:          context.WithoutCancel(ctx),
		closing:           closing,
		stopCopies:        stopCopies,
		fetching:          make(chan struct{}, 1),
		gcTimeout:         5 * time.Minute,
		gitDir:            gitDir,
		remoteRef:         remoteRef,
		localRef:          localRef,
		runner:            r,
		api:               git.NewGitAPIImpl(r),
		remoteName:        remoteName,
		remoteTrackingRef: remoteTrackingRef,
		lastKnownRef:      LastKnownRemoteRef(remoteName, remoteRef),
		identity:          opts.Identity,
		maxPartSize:       opts.MaxPartSize,
		cacheObjects:      make(map[string]git.TreeEntry),
		cacheChildren:     make(map[string][]git.TreeEntry),
		syncForReadTTL:    defaultSyncForReadTTL,
		materializedBlobs: make(map[git.OID]*materializedBlob),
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
	gbs.cacheMu.RLock()
	taken := gbs.cacheHead == head
	gbs.cacheMu.RUnlock()
	if taken {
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
	if gbs.cacheEpoch != epoch {
		return gbs.cacheHead == head
	}
	gbs.mergeCacheEntriesLocked(entries, func(path string) bool { return path == gitblobstoreManifestKey })
	gbs.setCacheHeadLocked(head, head, time.Now())
	return true
}

// takeCommit brings the cache to |built|, a commit this instance pushed,
// noting |epoch| before the push: it forgets what the commit removed from its
// parent and takes the commit's own entries for everything it wrote. This
// needs no git, and it happens under one lock, so no reader sees the cache
// between forgetting a key and learning it again.
//
// The cache holds the parent already: the write's fetch took it, and the
// push's lease held the remote at the parent until the push landed, so a take
// of anything else did not happen before the push. A take of the parent
// changes nothing, so a take that applied since |epoch| took this commit or
// one pushed after it: the remote state this instance knows, newer than its
// own commit. Its listing only added to the cache, so the cache forgets every
// path the commit touched and its head, and the next read lists the remote
// again.
// [LAW:no-ambient-temporal-coupling] The epoch, not the order the takes
// happen to land in, decides which one the cache keeps.
func (gbs *GitBlobstore) takeCommit(epoch uint64, built builtCommit) {
	gbs.cacheMu.Lock()
	defer gbs.cacheMu.Unlock()
	if gbs.cacheEpoch != epoch {
		touched := slices.Clone(built.removed)
		for _, e := range built.written {
			touched = append(touched, e.Name)
		}
		gbs.evictCacheLocked(touched)
		gbs.setCacheHeadLocked("", gbs.cacheHead, time.Time{})
		return
	}
	gbs.evictCacheLocked(built.removed)
	gbs.mergeCacheEntriesLocked(built.written, func(string) bool { return true })
	gbs.setCacheHeadLocked(built.commit, built.commit, time.Now())
}

// setCacheHeadLocked records that the cache holds |head|'s tree, as of
// |syncedAt|, as one more change to cacheHead, and that |known| is the remote
// commit this instance last saw.
func (gbs *GitBlobstore) setCacheHeadLocked(head, known git.OID, syncedAt time.Time) {
	gbs.cacheHead = head
	gbs.lastKnownHead = known
	gbs.lastSyncedAt = syncedAt
	gbs.cacheEpoch++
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

// Close publishes the remote state this instance last knew to the shared
// last-known ref, best-effort deletes this instance's UUID-owned refs, and
// periodically runs git gc to repack the cache repository.
//
// The publish is what makes deleting the UUID refs affordable. They are the
// only refs this repository holds, so without a durable one the next instance
// negotiates its fetch with no haves and downloads the whole remote snapshot
// again, and git gc is free to prune every object the cache ever fetched. With
// it, the cache keeps exactly one snapshot per remote: the one the last instance
// to close saw (LastKnownRemoteRef says what that costs).
func (gbs *GitBlobstore) Close() error {
	ctx := gbs.closeCtx

	// [LAW:no-ambient-temporal-coupling] A write in flight finishes first:
	// until it commits, what it hashed is unreachable, and only this
	// instance's hold on the writers lock keeps a gc from pruning it.
	gbs.writeMu.Lock()
	defer gbs.writeMu.Unlock()

	// Released before the gc, which would otherwise keep every unreachable
	// object; any later write is refused.
	holdErr := gbs.releaseWriterHold()

	// Best-effort periodic GC to repack the cache repo. maybeRunGC has its
	// own file-based lock for cross-process coordination.
	gbs.maybeRunGC()

	materializeErr := gbs.removeMaterializeDir()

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

	// Published before the deletes: lastKnownHead may be a commit only this
	// instance's own refs hold, and the published ref must hold it before
	// they let go of it.
	publishErr := gbs.publishLastKnownLocked(ctx)
	return errors.Join(
		holdErr,
		materializeErr,
		publishErr,
		deleteIfExists(gbs.localRef),
		deleteIfExists(gbs.remoteTrackingRef),
	)
}

// publishLastKnownLocked points the shared last-known ref at lastKnownHead,
// the remote state this instance last knew: what it last fetched, or what it
// last pushed. An instance that never synced has nothing to publish, so the
// last-known ref keeps whatever an earlier instance left. The caller holds
// writeMu.
func (gbs *GitBlobstore) publishLastKnownLocked(ctx context.Context) error {
	gbs.cacheMu.RLock()
	head := gbs.lastKnownHead
	gbs.cacheMu.RUnlock()
	if head == "" {
		return nil
	}
	return gbs.api.UpdateRef(ctx, gbs.lastKnownRef, head, "gitblobstore: publish last-known remote state")
}

const gcInterval = 24 * time.Hour

// maxParentedCommits is the number of consecutive parented commits before
// we create a parentless commit to sever the history chain. This bounds
// reachable history so git gc can prune old objects, while still giving
// git push enough parents for efficient incremental delta computation.
const maxParentedCommits = 64

// GCFailure is a gc Close ran that failed: Mirror is the git dir it ran in,
// ExitCode and Output are git's exit status and its captured output, capped
// as a CmdError prints it, and Err is why the run ended. A gc its timeout
// ended is one, which gitcmd also reports to its own observer as a cancel. A
// gc lock Close could not take for a reason other than its being held, and a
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
// waits before a Close tries it again. A gc its timeout ended waits the full
// gcInterval: each try costs a Close gcTimeout, and one that ran out of time
// once is no likelier to finish an hour later.
const gcRetryInterval = time.Hour

// gcDue reports whether gc is owed: .dolt-gc-last, whose mtime plus
// gcInterval is when the next gc is owed, is missing or that old.
func gcDue(gitDir string) bool {
	info, err := os.Stat(filepath.Join(gitDir, ".dolt-gc-last"))
	return err != nil || time.Since(info.ModTime()) >= gcInterval
}

// maybeRunGC runs git gc when gcDue says it is owed, under a file lock so only
// one process GCs at a time, and sets .dolt-gc-last for when the next is owed:
// a day after a gc that completed or that its timeout ended (closeCtx carries
// no cancellation, so only gcTimeout ends it early), and gcRetryInterval after
// one that failed otherwise. The gc repacks always, and prunes only when no
// writer anywhere holds the writers lock (holdForWrite). A failed
// gc, and a lock or marker it could not take or set, go to the opener's
// GCFailure observer rather than to Close's error: gc is an optimization, not
// a correctness requirement, and the close it runs in has still done its work.
func (gbs *GitBlobstore) maybeRunGC() {
	if !gcDue(gbs.gitDir) {
		return
	}

	lockPath := filepath.Join(gbs.gitDir, ".dolt-gc.lock")
	lck := fslock.New(lockPath)
	if err := lck.TryLock(); err != nil {
		if !errors.Is(err, fslock.ErrLocked) {
			reportGCFailure(gbs.closeCtx, gbs.gitDir, fmt.Errorf("take gc lock: %w", err))
		}
		return // another process holds the lock, skip
	}
	defer lck.Unlock()

	// Re-check after acquiring lock — another instance may have GC'd.
	if !gcDue(gbs.gitDir) {
		return
	}

	// [LAW:no-ambient-temporal-coupling] Which unreachable objects a write
	// still needs is the writers lock's to say, not an object's age: a writer
	// holds it shared from before its first hash until it closes, so taking it
	// exclusively proves no writer holds an object hashed before the probe, and
	// a writer that comes after hashes only objects newer than it.
	// git prunes an object whose mtime is at or before the date, in whole
	// seconds: one second before the probe keeps everything from its second
	// on. With a writer holding the lock, the gc repacks and prunes nothing.
	probe := time.Now()
	releaseProbe, noWriters, err := fslock.Acquire(gbs.closeCtx, gbs.writersLockPath(), true, 1, 0)
	if err != nil {
		reportGCFailure(gbs.closeCtx, gbs.gitDir, fmt.Errorf("probe writers lock: %w", err))
		return
	}
	prune := "--prune=never"
	if noWriters {
		if err := releaseProbe(); err != nil {
			reportGCFailure(gbs.closeCtx, gbs.gitDir, fmt.Errorf("release writers lock: %w", err))
			return
		}
		prune = fmt.Sprintf("--prune=@%d", probe.Unix()-1)
	}

	ctx, cancel := context.WithTimeout(gbs.closeCtx, gbs.gcTimeout)
	defer cancel()
	next := time.Now()
	if _, err := gbs.runner.Run(ctx, git.RunOptions{}, "gc", prune); err != nil {
		reportGCFailure(gbs.closeCtx, gbs.gitDir, err)
		if ctx.Err() == nil {
			next = next.Add(gcRetryInterval - gcInterval)
		}
	}
	marker := filepath.Join(gbs.gitDir, ".dolt-gc-last")
	err = os.WriteFile(marker, nil, 0644)
	if err == nil {
		err = os.Chtimes(marker, next, next)
	}
	if err != nil {
		reportGCFailure(gbs.closeCtx, gbs.gitDir, fmt.Errorf("set gc marker: %w", err))
	}
}

// writersLockPath is the cache repository's writers lock: shared by every
// instance that may hold objects it hashed that no ref reaches yet, and taken
// exclusively, for a moment, by a gc deciding whether it may prune.
func (gbs *GitBlobstore) writersLockPath() string {
	return filepath.Join(gbs.gitDir, ".dolt-writers.lock")
}

// writerHoldAttempts and writerHoldDelay bound a writer's wait for its shared
// hold, which only a gc's momentary exclusive probe can make it wait for.
const (
	writerHoldAttempts = 100
	writerHoldDelay    = 10 * time.Millisecond
)

// writerHold is an instance's shared hold on the writers lock: none until
// its first write, released at Close, and refused after it.
type writerHold struct {
	mu      sync.Mutex
	release func() error
	closed  bool
}

// holdForWrite takes this instance's shared hold on the writers lock, if it
// does not hold it yet, before a write hashes anything: from the first hash
// to the commit that reaches it, an object is unreachable, and a pending
// write may wait for its commit as long as its instance stays open.
func (gbs *GitBlobstore) holdForWrite(ctx context.Context) error {
	h := &gbs.writerHold
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return fmt.Errorf("gitblobstore: writing after Close")
	}
	if h.release != nil {
		return nil
	}
	release, held, err := fslock.Acquire(ctx, gbs.writersLockPath(), false, writerHoldAttempts, writerHoldDelay)
	if err != nil {
		return fmt.Errorf("gitblobstore: taking the writers lock: %w", err)
	}
	if !held {
		return fmt.Errorf("gitblobstore: the writers lock %s stayed held exclusively", gbs.writersLockPath())
	}
	h.release = release
	return nil
}

// releaseWriterHold gives up this instance's hold on the writers lock, if it
// took one, and refuses any later write: a write still pending at Close is
// never committed, so nothing needs what it hashed.
func (gbs *GitBlobstore) releaseWriterHold() error {
	h := &gbs.writerHold
	h.mu.Lock()
	defer h.mu.Unlock()
	release := h.release
	h.release, h.closed = nil, true
	if release == nil {
		return nil // never wrote: no hold to give up
	}
	return release()
}

func (gbs *GitBlobstore) syncForRead(ctx context.Context) error {
	if err := gbs.validateRemoteManaged(); err != nil {
		return err
	}

	// Dedup guard: skip the fetch if we synced recently. The write path
	// (fetchParentForWrite) always does its own unconditional fetch,
	// so this only affects read-path callers (Get/Exists).
	if ttl := gbs.syncForReadTTL; ttl > 0 {
		gbs.cacheMu.RLock()
		sinceLast := time.Since(gbs.lastSyncedAt)
		gbs.cacheMu.RUnlock()
		if sinceLast < ttl {
			return nil
		}
	}

	// A sync whose take another, possibly older, take beat looks again; the
	// next look starts after that take, so it applies unless yet another
	// lands while it looks.
	// [LAW:no-ambient-temporal-coupling] Every pass that does not end the loop
	// is another take that applied while this one looked, so the loop waits
	// on the remote changing, not on a schedule: once it holds still, the next
	// look finds the head the cache took, and ends.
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
	head, err := gbs.fetchForRead(ctx)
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

// fetchForRead fetches the remote head into the tracking ref and returns it.
func (gbs *GitBlobstore) fetchForRead(ctx context.Context) (git.OID, error) {
	// [LAW:no-ambient-temporal-coupling] Every read of this instance fetches
	// into the one tracking ref, so a fetch and the read of the head it wrote
	// are one step. Otherwise a slower fetch could overwrite the ref between
	// them, and this sync would take a head older than the remote it fetched,
	// older even than one the cache took: the epoch order holds only while
	// each sync sees the remote no older than when it noted the epoch.
	select {
	case gbs.fetching <- struct{}{}:
	case <-ctx.Done():
		return "", ctx.Err()
	}
	defer func() { <-gbs.fetching }()
	return gbs.fetchHead(ctx, gbs.remoteTrackingRef)
}

// fetchHead fetches the remote head into |dst|, a ref only its caller writes
// for as long as this call runs, and returns it, or "" when the remote ref
// does not exist: an empty store. A failed fetch is a
// gitblobstoreFetchRefError, which a write retries.
func (gbs *GitBlobstore) fetchHead(ctx context.Context, dst string) (git.OID, error) {
	if err := gbs.api.FetchRef(ctx, gbs.remoteName, gbs.remoteRef, dst); err != nil {
		var rnf *git.RefNotFoundError
		if errors.As(err, &rnf) && rnf.Ref == gbs.remoteRef {
			return "", nil
		}
		return "", &gitblobstoreFetchRefError{err: err}
	}
	head, ok, err := gbs.api.TryResolveRefCommit(ctx, dst)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", &git.RefNotFoundError{Ref: dst}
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
// commit, answers CheckAndPut's version check, and is taken into the cache.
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
	// [LAW:no-ambient-temporal-coupling] A write fetches straight into the
	// owned local ref its push sends, which only writes, serialized by
	// writeMu, ever write: no read's fetch can overwrite it, so a write never
	// waits on one.
	head, err := gbs.fetchHead(ctx, gbs.localRef)
	if err != nil {
		return parentCommit{}, false, err
	}
	if head == "" {
		// An empty remote: bootstrap on write.
		return parentCommit{}, true, nil
	}

	tree, err := gbs.api.ListTreeRecursive(ctx, head)
	if err != nil {
		return parentCommit{}, false, fmt.Errorf("gitblobstore: listing parent tree: %w", err)
	}
	return parentCommit{head: head, tree: tree}, gbs.takeListing(epoch, head, tree), nil
}

func (gbs *GitBlobstore) remoteManagedWrite(ctx context.Context, msg string, build func(parent parentCommit) (builtCommit, error)) (string, error) {
	if err := gbs.validateRemoteManaged(); err != nil {
		return "", err
	}

	gbs.writeMu.Lock()
	defer gbs.writeMu.Unlock()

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
		// CheckAndPut would queue its flushed writes again. The version was
		// known before the push and the cache update needs no git.
		gbs.takeCommit(epoch, built)
		ver = built.version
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
	}

	if err := gbs.syncForRead(ctx); err != nil {
		return nil, 0, "", err
	}
	return gbs.getFromCache(ctx, key, br)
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
	// [LAW:single-enforcer] The one choice of how a read reaches its bytes,
	// for an inline blob and a chunked object alike. A full read is a single
	// sequential pass, so it streams each part once. A ranged read is the NBS
	// footer/index/chunk access pattern that hits the same blob many times;
	// streaming the part and discarding the prefix for each is
	// O(reads * blobsize), so ranges are served from a materialized copy.
	open := streamSlice(gbs.api)
	if !br.isAllRange() {
		open = gbs.openMaterializedSlice
	}
	// Per-key version: the object id at this key, a blob's or a tree's.
	return &multiPartReadCloser{ctx: ctx, open: open, slices: slices}, totalSize, obj.OID.String(), nil
}

// cachedParts returns the cached object at |key|, the blobs that hold its
// bytes in order, and their total size: an inline blob is its own one part, a
// chunked object a tree of numbered parts.
func (gbs *GitBlobstore) cachedParts(key string) (git.TreeEntry, []chunkPartRef, uint64, error) {
	obj, ok := gbs.cacheGetObject(key)
	if !ok {
		return obj, nil, 0, NotFound{Key: key}
	}
	parts, err := gbs.cachedPartsOf(key, obj)
	if err != nil {
		return obj, nil, 0, err
	}
	var total uint64
	for _, p := range parts {
		if total, err = addSize(total, p.size); err != nil {
			return obj, nil, 0, err
		}
	}
	return obj, parts, total, nil
}

// cachedPartsOf returns the blobs that hold the bytes of |obj|, cached at
// |key|, in order.
func (gbs *GitBlobstore) cachedPartsOf(key string, obj git.TreeEntry) ([]chunkPartRef, error) {
	switch obj.Type {
	case git.ObjectTypeBlob:
		return []chunkPartRef{{oidHex: obj.OID.String(), size: obj.Size}}, nil
	case git.ObjectTypeTree:
		entries, ok := gbs.cacheListChildren(key)
		if !ok {
			return nil, NotFound{Key: key}
		}
		return validateChunkedParts(entries)
	default:
		return nil, fmt.Errorf("gitblobstore: unsupported object type %q for key %q", obj.Type, key)
	}
}

func validateChunkedParts(entries []git.TreeEntry) ([]chunkPartRef, error) {
	if len(entries) == 0 {
		return nil, fmt.Errorf("gitblobstore: chunked tree has no parts")
	}

	// GitBlobstore chunked trees use fixed-width 4-digit part names: 0001, 0002, ...
	if len(entries[0].Name) != gitblobstorePartNameWidth {
		return nil, fmt.Errorf("gitblobstore: invalid part name %q (expected width %d)", entries[0].Name, gitblobstorePartNameWidth)
	}

	parts := make([]chunkPartRef, 0, len(entries))
	for i, e := range entries {
		if e.Type != git.ObjectTypeBlob {
			return nil, fmt.Errorf("gitblobstore: invalid part %q: expected blob, got %q", e.Name, e.Type)
		}
		if len(e.Name) != gitblobstorePartNameWidth {
			return nil, fmt.Errorf("gitblobstore: invalid part name %q (expected width %d)", e.Name, gitblobstorePartNameWidth)
		}
		n, err := strconv.Atoi(e.Name)
		if err != nil {
			return nil, fmt.Errorf("gitblobstore: invalid part name %q (expected digits): %w", e.Name, err)
		}
		if n != i+1 {
			want := fmt.Sprintf("%0*d", gitblobstorePartNameWidth, i+1)
			return nil, fmt.Errorf("gitblobstore: invalid part name %q (expected %q)", e.Name, want)
		}
		if want := fmt.Sprintf("%0*d", gitblobstorePartNameWidth, n); want != e.Name {
			return nil, fmt.Errorf("gitblobstore: invalid part name %q (expected %q)", e.Name, want)
		}

		parts = append(parts, chunkPartRef{oidHex: e.OID.String(), size: e.Size})
	}
	return parts, nil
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
	// and defer the write to be flushed in the next CheckAndPut("manifest").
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

// planPutWrites hashes the blobs, and for a chunked key the parts tree, that
// a write of |key| commits.
// [LAW:single-enforcer] Every write plans here before anything it commits is
// hashed, so this is the one place a write takes the writer hold.
func (gbs *GitBlobstore) planPutWrites(ctx context.Context, key string, totalSize int64, reader io.Reader) (putPlan, error) {
	if err := gbs.holdForWrite(ctx); err != nil {
		return putPlan{}, err
	}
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
		entries[i] = blobWrite(fmt.Sprintf("%0*d", gitblobstorePartNameWidth, i+1), git.OID(p.oidHex), p.size)
	}
	// [LAW:one-source-of-truth] git writes the tree of the parts alone, the
	// same tree the commit will hold at |key|, so the key's version is git's
	// id for it before any commit holds it.
	treeOID, err := gbs.api.WriteTree(ctx, entries)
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
// [LAW:one-source-of-truth] |size| is the count of the bytes hash-object
// stored, which is the blob's size by construction, not a second measure of it.
func blobWrite(path string, oid git.OID, size uint64) git.TreeEntry {
	return git.TreeEntry{Mode: "100644", Type: git.ObjectTypeBlob, OID: oid, Name: path, Size: size}
}

// countingReader counts the bytes read through it.
type countingReader struct {
	r io.Reader
	n uint64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += uint64(n)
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
	// instead of enumerating the full tree. After maxParentedCommits in the
	// existing chain, create a parentless commit to sever history so git gc can
	// prune old objects. Also force an orphan commit when entries were pruned so
	// the old bloated tree becomes immediately unreachable from the new tip.
	var parentPtr *git.OID
	if parent.head != "" && len(pruned) == 0 {
		depth, err := gbs.api.RevListCount(ctx, parent.head, maxParentedCommits+1)
		if err != nil {
			return builtCommit{}, err
		}
		if depth < maxParentedCommits {
			parentPtr = &parent.head
		}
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

func (gbs *GitBlobstore) CheckAndPut(ctx context.Context, expectedVersion, key string, totalSize int64, reader io.Reader) (string, error) {
	key, err := normalizeGitTreePath(key)
	if err != nil {
		return "", err
	}

	msg := fmt.Sprintf("gitblobstore: checkandput %s", key)

	// For the manifest key, flush all pending writes in a single commit+push.
	if key == gitblobstoreManifestKey {
		// Buffer manifest content so we can parse table names for pruning
		// and still pass the data to HashObject via a bytes.Reader.
		manifestData, err := io.ReadAll(reader)
		if err != nil {
			return "", fmt.Errorf("gitblobstore: reading manifest content: %w", err)
		}
		keep := keepManifestTables(manifestData)
		bufferedReader := bytes.NewReader(manifestData)

		gbs.pendingMu.Lock()
		pending := gbs.pendingWrites
		gbs.pendingWrites = nil
		gbs.pendingMu.Unlock()
		ver, err := gbs.checkAndPutWithRemoteSync(ctx, expectedVersion, key, int64(len(manifestData)), bufferedReader, msg, pending, keep)
		if err != nil && len(pending) > 0 {
			gbs.pendingMu.Lock()
			gbs.pendingWrites = append(pending, gbs.pendingWrites...)
			gbs.pendingMu.Unlock()
		}
		return ver, err
	}

	return gbs.checkAndPutWithRemoteSync(ctx, expectedVersion, key, totalSize, reader, msg, nil, keepEveryPath)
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
		if total, err = addSize(total, sz); err != nil {
			return 0, err
		}
	}
	return int64(total), nil
}

// addSize returns |total| + |sz|, the size of an object made of parts of
// those sizes.
// [LAW:single-enforcer] The one bound on an object's size: a range is cut
// from it in int64, so no object, chunked or concatenated, may be larger.
func addSize(total, sz uint64) (uint64, error) {
	if sz > math.MaxInt64-total {
		return 0, fmt.Errorf("gitblobstore: object size %d + %d exceeds %d", total, sz, int64(math.MaxInt64))
	}
	return total + sz, nil
}

// openMaterialized opens the local materialized copy of |oid|, streaming the
// blob to a temp file on first request and caching the result by OID. Blobs are
// content-addressed, so a cached copy is always valid. The streaming I/O runs
// outside materializeMu so reads of distinct blobs are not serialized; a single
// in-flight entry per OID guarantees the blob is streamed only once.
func (gbs *GitBlobstore) openMaterialized(ctx context.Context, oid git.OID) (*os.File, error) {
	for {
		mb, dir, starter, err := gbs.registerUse(oid)
		if err != nil {
			return nil, err
		}
		f, err := gbs.openCopy(ctx, oid, dir, mb, starter)
		gbs.dirUses.Done()
		// [LAW:no-ambient-temporal-coupling] A copy whose context ended
		// belongs to whichever reader still wants it: that reader makes it
		// again on its own context, or, once Close has begun, is refused.
		// Any other outcome is the blob's.
		if !errors.As(err, new(abandonedCopy)) {
			return f, err
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
}

// registerUse counts a use of the materialize directory and returns the copy
// of |oid| in flight or made, or registers a new one, made in the returned
// directory, for the caller to start. The caller ends the use with
// dirUses.Done.
// [LAW:single-enforcer] Every use is registered here, under the lock Close
// takes, so this is the one place that refuses a use after Close, before any
// git starts or any file opens.
func (gbs *GitBlobstore) registerUse(oid git.OID) (mb *materializedBlob, dir string, starter bool, err error) {
	gbs.materializeMu.Lock()
	defer gbs.materializeMu.Unlock()
	if gbs.materializedBlobs == nil {
		return nil, "", false, fmt.Errorf("gitblobstore: materializing %s after Close", oid)
	}
	mb, ok := gbs.materializedBlobs[oid]
	if !ok {
		if gbs.materializeDir == "" {
			dir, err := os.MkdirTemp("", "dolt-gitblobstore-materialized-")
			if err != nil {
				return nil, "", false, err
			}
			gbs.materializeDir = dir
		}
		mb = &materializedBlob{ready: make(chan struct{})}
		gbs.materializedBlobs[oid] = mb
	}
	gbs.dirUses.Add(1)
	return mb, gbs.materializeDir, !ok, nil
}

// openCopy makes |mb| in |dir| if the caller is its |starter|, waits for it
// otherwise, and opens it.
func (gbs *GitBlobstore) openCopy(ctx context.Context, oid git.OID, dir string, mb *materializedBlob, starter bool) (*os.File, error) {
	if starter {
		gbs.copyBlob(ctx, oid, dir, mb)
	}
	// A copy already made is the answer, whatever the context: only a wait
	// for one still in flight gives way to the context ending.
	select {
	case <-mb.ready:
	default:
		select {
		case <-mb.ready:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if mb.err != nil {
		return nil, mb.err
	}
	return os.Open(mb.path)
}

// abandonedCopy is the error of a copy that failed because its context ended:
// the reader that started it gave up, or Close began.
type abandonedCopy struct{ err error }

func (e abandonedCopy) Error() string { return e.err.Error() }
func (e abandonedCopy) Unwrap() error { return e.err }

// copyBlob materializes |oid| into |mb|, in |dir|, and releases its waiters.
// The copy runs until |ctx| ends or Close begins, whichever is first.
func (gbs *GitBlobstore) copyBlob(ctx context.Context, oid git.OID, dir string, mb *materializedBlob) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(gbs.closing, cancel)()
	mb.path, mb.err = gbs.writeBlobToTempFile(ctx, dir, oid)
	if mb.err != nil {
		if ctx.Err() != nil {
			mb.err = abandonedCopy{err: mb.err}
		}
		// Drop the failed entry so a later read can retry rather than caching the error.
		gbs.materializeMu.Lock()
		delete(gbs.materializedBlobs, oid)
		gbs.materializeMu.Unlock()
	}
	close(mb.ready)
}

// writeBlobToTempFile streams |oid| to a new file in |dir| and returns its
// path.
func (gbs *GitBlobstore) writeBlobToTempFile(ctx context.Context, dir string, oid git.OID) (string, error) {
	rc, err := gbs.api.BlobReader(ctx, oid)
	if err != nil {
		return "", err
	}
	f, err := os.CreateTemp(dir, oid.String()+"-")
	if err != nil {
		return "", errors.Join(err, rc.Close())
	}
	_, err = io.Copy(f, rc)
	// [LAW:no-silent-failure] A git that failed reads as an empty blob; its
	// exit status arrives with Close.
	err = errors.Join(err, rc.Close(), f.Close())
	if err != nil {
		return "", errors.Join(err, os.Remove(f.Name()))
	}
	return f.Name(), nil
}

// removeMaterializeDir refuses any later use of the materialize directory,
// stops the copies in flight, waits for every use in flight, then deletes the
// directory and the copies in it. A blobstore that never made a copy has no
// directory: RemoveAll of "" removes nothing.
// [LAW:no-ambient-temporal-coupling] Nothing is left writing into the
// directory or opening a file in it as it goes: no use registers after the
// map is gone, and the ones registered before are waited for — each a copy
// Close has stopped, a wait for one, or an open.
func (gbs *GitBlobstore) removeMaterializeDir() error {
	gbs.materializeMu.Lock()
	dir := gbs.materializeDir
	gbs.materializedBlobs = nil
	gbs.materializeMu.Unlock()
	gbs.stopCopies()
	gbs.dirUses.Wait()
	return os.RemoveAll(dir)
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
		start = total + start
	}
	if start < 0 || start > total {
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
