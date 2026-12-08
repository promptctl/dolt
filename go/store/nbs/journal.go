// Copyright 2022 Dolthub, Inc.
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

package nbs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"time"

	filelocks "github.com/dolthub/file-locks"
	"github.com/sirupsen/logrus"

	"github.com/dolthub/dolt/go/libraries/doltcore/dconfig"
	dherrors "github.com/dolthub/dolt/go/libraries/utils/errors"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/hash"
)

const (
	chunkJournalName = chunkJournalAddr // todo
)

// ErrDatabaseLocked indicates the database is currently locked by another Dolt process.
// This is returned when callers opt into fail-fast lock behavior for embedded usage.
var ErrDatabaseLocked = errors.New("the database is locked by another dolt process")

// reflogDisabled indicates whether access to the reflog has been disabled and if so, no chunk journal root references
// should be kept in memory. This is controlled by the DOLT_DISABLE_REFLOG env var and this var is ONLY written to
// during initialization. All access after initialization is read-only, so no additional locking is needed.
var reflogDisabled = false

// defaultReflogBufferSize controls how many of the most recent root references for root updates are kept in-memory.
// This default can be overridden by setting the DOLT_REFLOG_RECORD_LIMIT before Dolt starts.
const defaultReflogBufferSize = 5_000

func init() {
	if os.Getenv(dconfig.EnvDisableReflog) != "" {
		reflogDisabled = true
	}
}

// ChunkJournal is a persistence abstraction for a NomsBlockStore.
// It implements both manifest and tablePersister, durably writing
// both memTable persists and manifest updates to a single file.
type ChunkJournal struct {
	wr        *journalWriter
	backing   *journalManifest
	persister *fsTablePersister
	// reflogRingBuffer holds the most recent roots written to the chunk journal so that they can be
	// quickly loaded for reflog queries without having to re-read the journal file from disk.
	reflogRingBuffer *reflogRingBuffer
	path             string
	contents         manifestContents
	// warningsCb is the callback the journal was constructed with, and every
	// bootstrap of it reports through it, the eager one at construction and a
	// lazy one at the first Persist or Open alike.
	warningsCb func(error)
}

var _ tablePersister = &ChunkJournal{}
var _ tableFilePersister = &ChunkJournal{}
var _ manifestGCGenUpdater = &ChunkJournal{}
var _ io.Closer = &ChunkJournal{}
var _ manifest = journalManifestWrapper{}

// |behavior| controls how fatal errors encountered during bootstrapping are handled; the
// NomsBlockStore is not yet constructed at this point, so callers pass FatalBehaviorError to
// fail store creation rather than crash the process.
func newChunkJournal(ctx context.Context, nbfVers, dir string, m *journalManifest, p *fsTablePersister, behavior dherrors.FatalBehavior, warningsCb func(error)) (*ChunkJournal, error) {
	PanicIfLoadingTableFilesDisabled()
	path, err := filepath.Abs(filepath.Join(dir, chunkJournalName))
	if err != nil {
		return nil, err
	}

	j := &ChunkJournal{path: path, backing: m, persister: p, warningsCb: warningsCb}
	j.contents.nbfVers = nbfVers
	j.reflogRingBuffer = newReflogRingBuffer(reflogBufferSize())

	ok, err := fileExists(path)
	if err != nil {
		return nil, err
	} else if ok {
		// only bootstrap journalWriter if the journal file exists,
		// otherwise we wait to open in case we're cloning
		if err = j.bootstrapJournalWriter(ctx, behavior); err != nil {
			return nil, err
		}
	}
	return j, nil
}

func JournalParserLoggingWarningsCb(err error) {
	logrus.Error(err.Error())
}

type journalWarningObserverKey struct{}

// JournalWarning is one recoverable problem a journaling store's journal
// reported, and the store it belongs to: its directory on this filesystem.
type JournalWarning struct {
	Store string
	Err   error
}

// WithJournalWarningObserver returns ctx carrying observe, which a journaling
// store opened under it reports its recoverable journal problems to instead
// of logging them: a journal tail it could not parse, or an index it passed
// over to read the whole journal. An embedder that records each unit of work
// as one event installs observe once, on the context its work runs under, as
// it does gitcmd.WithObserver.
func WithJournalWarningObserver(ctx context.Context, observe func(JournalWarning)) context.Context {
	return context.WithValue(ctx, journalWarningObserverKey{}, observe)
}

// JournalWarningsCb is the warnings callback for the store at store, opened
// under ctx: one that hands each warning to the observer ctx carries, or
// JournalParserLoggingWarningsCb when it carries none. A store keeps the
// callback it was opened with for its lifetime, so a store shared through
// dbfactory's singleton cache reports to the observer of whichever context
// first opened it.
func JournalWarningsCb(ctx context.Context, store string) func(error) {
	observe, ok := ctx.Value(journalWarningObserverKey{}).(func(JournalWarning))
	if !ok {
		return JournalParserLoggingWarningsCb
	}
	return func(err error) { observe(JournalWarning{Store: store, Err: err}) }
}

// reflogBufferSize returns the size of the ring buffer to allocate to store in-memory roots references when
// new roots are written to a chunk journal. If reflog queries have been disabled, this function will return 0.
// If the default buffer size has been overridden via DOLT_REFLOG_RECORD_LIMIT, that value will be returned if
// it can be successfully parsed. Otherwise, the default buffer size will be returned.
func reflogBufferSize() int {
	if reflogDisabled {
		return 0
	}

	reflogBufferSize := defaultReflogBufferSize
	if limit := os.Getenv(dconfig.EnvReflogRecordLimit); limit != "" {
		i, err := strconv.Atoi(limit)
		if err != nil {
			logrus.Warnf("unable to parse integer value for %s from %s: %s",
				dconfig.EnvReflogRecordLimit, limit, err.Error())
		} else {
			if i <= 0 {
				reflogDisabled = true
			} else {
				reflogBufferSize = i
			}
		}
	}

	return reflogBufferSize
}

// bootstrapJournalWriter initializes the journalWriter, which manages access to the
// journal file for this ChunkJournal. The bootstrapping process differs depending
// on whether a journal file exists at startup time.
//
// If a journal file does not exist, we create one and commit a root hash record
// containing the root hash we read from the manifest file.
//
// If a journal file does exist, we process its records to build up an index of its
// resident chunks. Processing journal records is potentially accelerated by an index
// file (see indexRec). The journal file is the source of truth for latest root hash.
// As we process journal records, we keep track of the latest root hash record we see
// and serve that root; the manifest file's root may stand behind it.
//
// |behavior| controls how fatal errors encountered while writing to the journal or manifest are
// handled (returned as an error vs. crashing the process); see dherrors.FatalBehavior.
//
// |j.warningsCb| is a callback function invoked if a recoverable parse error is encountered. Usually used
// for printing an error message to the user, but also used for fsck to report the error and exit with an error.
func (j *ChunkJournal) bootstrapJournalWriter(ctx context.Context, behavior dherrors.FatalBehavior) (err error) {
	var ok bool
	ok, err = fileExists(j.path)
	if err != nil {
		return err
	}

	canCreate := !j.backing.readOnly()

	// If we fail the bootstrap, rollback to an uninitialized state
	// so that future accesses can try again.
	var created bool
	defer func() {
		if err == nil {
			return
		}
		err = errors.Join(err, j.abortBootstrap(ctx, created))
	}()

	if canCreate && !ok { // create new journal file
		// Creating a journal is bounded work and its best to succeed if
		// we can once we start. Detach from the caller's context so its
		// cancelation doesn't cause us to fail half way through.
		ctx := context.WithoutCancel(ctx)

		if err = j.createProtectedJournalWriter(ctx); err != nil {
			return err
		}
		created = true

		_, err = j.wr.bootstrapJournal(ctx, canCreate, j.reflogRingBuffer, j.warningsCb)
		if err != nil {
			return err
		}

		var contents manifestContents
		ok, contents, err = j.backing.ParseIfExists(ctx, &Stats{}, nil)
		if err != nil {
			return err
		}
		if ok {
			// The root is recorded only once the store is known to hold it: a
			// journal created under a manifest whose journal was lost would
			// otherwise record a root no file holds, and every open after it
			// would fail on that root without naming the loss.
			// [LAW:single-enforcer]
			if err = j.requireManifestRootHeld(ctx, contents); err != nil {
				return err
			}
			// write the current root hash to the journal file
			if err = j.wr.commitRootHash(ctx, behavior, contents.root); err != nil {
				return
			}
			j.contents = contents
		}
		return
	}

	// The manifest is read before the journal. A writer syncs a root's chunk
	// records before any manifest names the root (flushToBackingManifest), so
	// the journal parsed after this read holds the chunks of the root it names.
	// [LAW:no-ambient-temporal-coupling]
	var manifested bool
	var manifest manifestContents
	manifested, manifest, err = j.backing.ParseIfExists(ctx, &Stats{}, nil)
	if err != nil {
		return err
	}

	// A journal that holds the manifest lock opens the file to write; one that
	// does not only reads it.
	open := openJournalWriter
	if !canCreate {
		open = openReadOnlyJournal
	}
	ok, err = j.openProtectedJournalWriter(ctx, open)
	if err != nil {
		return err
	} else if !ok {
		// A read-only open cannot create the journal. Under a manifest that
		// names it, the root may have lived only in the missing file, and the
		// open refuses that store as a writable open's creation branch does:
		// one check, whatever the open mode. [LAW:single-enforcer]
		if manifested {
			if err = j.requireManifestRootHeld(ctx, manifest); err != nil {
				return err
			}
		}
		return errors.New("missing chunk journal " + j.path)
	}

	// parse existing journal file
	root, err := j.wr.bootstrapJournal(ctx, canCreate, j.reflogRingBuffer, j.warningsCb)
	if err != nil {
		return err
	}

	if root.IsEmpty() {
		// The journal file exists but contains no root hash record: a process
		// died before the journal's first root record reached the file. The
		// journal is not yet a source of truth for the root, so the store
		// opens at its manifest's root, which a manifest naming no root, or no
		// manifest at all, leaves empty.
		if !manifested || manifest.root.IsEmpty() {
			return
		}
		if err = j.requireManifestRootHeld(ctx, manifest); err != nil {
			return err
		}
		// A writable open holds the manifest lock, so no live writer is
		// mid-commit: it records the root, and the journal answers for it at
		// every open after, and it reports the crash it recovered from. A
		// read-only open can meet a live writer's first commit in this same
		// shape, which is no crash, so it reports nothing. [LAW:nothing-unseen]
		if canCreate {
			if err = j.wr.commitRootHash(ctx, behavior, manifest.root); err != nil {
				return err
			}
			if j.warningsCb != nil {
				j.warningsCb(fmt.Errorf("chunk journal %s holds no root record: the store opens at its manifest's root %s and records it in the journal", j.path, manifest.root))
			}
		}
		j.contents = manifest
		return
	}

	mc, err := trueUpBackingManifest(ctx, root, j.backing)
	if err != nil {
		return err
	}
	j.contents = mc
	return
}

// ErrManifestRootNotHeld refuses a store whose manifest names the journal and a
// root the store holds no chunk for. Dolt's own writes never leave that shape:
// flushToBackingManifest syncs the journal's chunk records before the manifest
// names their root. So the store is damaged, and serving any root would hide it.
// It is exported so an embedder can tell this refusal from a failure a retry
// clears. [LAW:no-silent-failure]
var ErrManifestRootNotHeld = errors.New("the store holds no chunk for its manifest's root")

// requireManifestRootHeld is the one check every open makes before it serves a
// manifest's root for a journal that holds no root record. [LAW:single-enforcer]
// A manifest naming no journal keeps its root in the table files it names, or
// in an older generation's after newgen-to-oldgen, so the root does not depend
// on this journal. A manifest naming the journal may keep its root in the
// journal's chunk records or in the table files it names; a journal whose file
// is missing, which a read-only open cannot create, has no writer and holds no
// chunk. An empty root names no chunk. It must run outside
// create/openProtectedJournalWriter, which hold |pruneMu| that persister.Open
// takes again.
func (j *ChunkJournal) requireManifestRootHeld(ctx context.Context, mc manifestContents) error {
	if mc.root.IsEmpty() || !containsJournalSpec(mc.specs) || (j.wr != nil && j.wr.hasAddr(mc.root)) {
		return nil
	}
	for _, spec := range mc.specs {
		if isJournalAddr(spec.name) {
			continue
		}
		src, err := j.persister.Open(ctx, spec.name, spec.chunkCount, openOpts{}, &Stats{})
		if err != nil {
			return err
		}
		// An open source stays protected from pruning until it is closed.
		has, _, err := src.has(mc.root, nil)
		if err = errors.Join(err, src.close()); err != nil || has {
			return err
		}
	}
	return fmt.Errorf("chunk journal %s holds no root record and %w %s", j.path, ErrManifestRootNotHeld, mc.root)
}

// createProtectedJournalWriter creates the journal file and registers it in the
// persister's protected set.
func (j *ChunkJournal) createProtectedJournalWriter(ctx context.Context) error {
	j.persister.pruneMu.RLock()
	defer j.persister.pruneMu.RUnlock()
	wr, err := createJournalWriter(ctx, j.path)
	if err != nil {
		return err
	}
	j.wr = wr
	j.persister.addProtected(journalAddr)
	return nil
}

// openProtectedJournalWriter opens the existing journal file and registers it in
// the persister's protected set. It returns false if the journal file does not
// exist.
func (j *ChunkJournal) openProtectedJournalWriter(ctx context.Context, open func(context.Context, string) (*journalWriter, bool, error)) (bool, error) {
	j.persister.pruneMu.RLock()
	defer j.persister.pruneMu.RUnlock()
	wr, ok, err := open(ctx, j.path)
	if err != nil {
		return false, err
	} else if !ok {
		return false, nil
	}
	j.wr = wr
	j.persister.addProtected(journalAddr)
	return true, nil
}

// the journal file is the source of truth for the root hash, true-up persisted manifest
func trueUpBackingManifest(ctx context.Context, root hash.Hash, backing *journalManifest) (manifestContents, error) {
	ok, mc, err := backing.ParseIfExists(ctx, &Stats{}, nil)
	if err != nil {
		return manifestContents{}, err
	} else if !ok {
		// If there is no backing manifest yet, we simply
		// return without any manifest contents. We can open a
		// newly created (cloned) journal file before the
		// manifest corresponding to its existence has been
		// created. |*ChunkJournal.ParseIfExists| forwards
		// to the backing store in the case that the loaded
		// manifest is currently empty, so eventually the
		// manifest will be created.
		return manifestContents{}, nil
	}

	// set our in-memory root to match the journal
	mc.root = root
	if backing.readOnly() {
		return mc, nil
	}

	// A journal that holds a root answers for it at every open, so the
	// manifest file need not follow it: the in-memory contents take the
	// journal's root and the lock naming it, and the file is left as it is.
	// Update's and UpdateGCGen's manifest writes still record the root before
	// conjoin or GC delete anything.
	mc.lock = generateLockHash(mc.root, mc.specs, mc.appendix, nil)
	return mc, nil
}

// IterateRoots iterates over the in-memory roots tracked by the ChunkJournal, from oldest root to newest root,
// and passes the root and associated timestamp to a callback function, |f|. If |f| returns an error, iteration
// is stopped and the error is returned.
func (j *ChunkJournal) IterateRoots(f func(root string, timestamp *time.Time) error) error {
	return j.reflogRingBuffer.Iterate(func(entry reflogRootHashEntry) error {
		// If we're reading a chunk journal written with an older version of Dolt, the root hash journal record may
		// not have a timestamp value, so we'll have a time.Time instance in its zero value. If we see this, pass
		// nil instead to signal to callers that there is no valid timestamp available.
		var pTimestamp *time.Time = nil
		if time.Time.IsZero(entry.timestamp) == false {
			pTimestamp = &entry.timestamp
		}

		return f(entry.root, pTimestamp)
	})
}

// Persist implements tablePersister.
func (j *ChunkJournal) Persist(ctx context.Context, behavior dherrors.FatalBehavior, mt *memTable, haver chunkReader, keeper keeperF, stats *Stats) (chunkSource, gcBehavior, error) {
	if j.backing.readOnly() {
		return nil, gcBehavior_Continue, errReadOnlyManifest
	} else if err := j.maybeInit(ctx, behavior); err != nil {
		return nil, gcBehavior_Continue, err
	}

	if haver != nil {
		sort.Sort(hasRecordByPrefix(mt.order)) // hasMany() requires addresses to be sorted.
		if _, gcb, err := haver.hasMany(mt.order, keeper); err != nil {
			return nil, gcBehavior_Continue, err
		} else if gcb != gcBehavior_Continue {
			return nil, gcb, nil
		}
		sort.Sort(hasRecordByOrder(mt.order)) // restore "insertion" order for write
	}

	for _, record := range mt.order {
		if record.has {
			continue
		}
		c := chunks.NewChunkWithHash(*record.a, mt.chunks[*record.a])
		err := j.wr.writeCompressedChunk(ctx, behavior, ChunkToCompressedChunk(c))
		if err != nil {
			return nil, gcBehavior_Continue, err
		}
	}
	return journalChunkSource{journal: j.wr}, gcBehavior_Continue, nil
}

// ConjoinAll implements tablePersister.
func (j *ChunkJournal) ConjoinAll(ctx context.Context, behavior dherrors.FatalBehavior, sources chunkSources, stats *Stats) (chunkSource, cleanupFunc, error) {
	if j.backing.readOnly() {
		return nil, nil, errReadOnlyManifest
	}
	return j.persister.ConjoinAll(ctx, behavior, sources, stats)
}

// Open implements tablePersister.
func (j *ChunkJournal) Open(ctx context.Context, name hash.Hash, chunkCount uint32, opts openOpts, stats *Stats) (chunkSource, error) {
	if name == journalAddr {
		// Open is a tablePersister method with no FatalBehavior parameter; if it has to
		// bootstrap the journal, fail with an error rather than crashing the process.
		if err := j.maybeInit(ctx, dherrors.FatalBehaviorError); err != nil {
			return nil, err
		}
		return journalChunkSource{journal: j.wr}, nil
	}
	return j.persister.Open(ctx, name, chunkCount, opts, stats)
}

// Exists implements tablePersister.
func (j *ChunkJournal) Exists(ctx context.Context, name string, chunkCount uint32, stats *Stats) (bool, io.Closer, error) {
	return j.persister.Exists(ctx, name, chunkCount, stats)
}

// PruneTableFiles implements tablePersister.
func (j *ChunkJournal) PruneTableFiles(ctx context.Context) error {
	if j.backing.readOnly() {
		return errReadOnlyManifest
	}
	return j.persister.PruneTableFiles(ctx)
}

func (j *ChunkJournal) Path() string {
	return filepath.Dir(j.path)
}

func (j *ChunkJournal) CopyTableFile(ctx context.Context, r io.Reader, fileId string, _ uint64, _ uint64) (io.Closer, error) {
	if j.backing.readOnly() {
		return nil, errReadOnlyManifest
	}
	// we are always using an fsTablePersister, and know that implementation ignores the fileSz and splitOffset.
	// Should this ever change in the future, those parameters should be passed through.
	return j.persister.CopyTableFile(ctx, r, fileId, 0, 0)
}

// Name implements manifest.
func (j *ChunkJournal) Name() string {
	return j.path
}

// Update implements manifest.
func (j *ChunkJournal) Update(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, next manifestContents, stats *Stats, writeHook func() error) (manifestContents, error) {
	if j.backing.readOnly() {
		return j.contents, errReadOnlyManifest
	}

	if j.wr == nil {
		// pass the update to |j.backing| if the journal is not initialized
		return j.backing.Update(ctx, behavior, lastLock, next, stats, writeHook)
	}

	if j.contents.gcGen != next.gcGen {
		return manifestContents{}, errors.New("use UpdateGCGen to update GC generation")
	} else if j.contents.lock != lastLock {
		return j.contents, nil // |next| is stale
	}

	if writeHook != nil {
		if err := writeHook(); err != nil {
			return manifestContents{}, err
		}
	}

	// if |next| has a different table file set, flush to |j.backing|
	if !equalSpecs(j.contents.specs, next.specs) {
		if err := j.flushToBackingManifest(ctx, behavior, next, stats); err != nil {
			return manifestContents{}, err
		}
	}

	if err := j.wr.commitRootHash(ctx, behavior, next.root); err != nil {
		return manifestContents{}, err
	}
	j.contents = next

	// Update the in-memory structures so that the ChunkJournal can be queried for reflog data
	if !reflogDisabled {
		j.reflogRingBuffer.Push(reflogRootHashEntry{
			root:      next.root.String(),
			timestamp: time.Now(),
		})
	}

	return j.contents, nil
}

// UpdateGCGen implements manifestGCGenUpdater.
func (j *ChunkJournal) UpdateGCGen(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, next manifestContents, stats *Stats, writeHook func() error) (manifestContents, error) {
	if j.backing.readOnly() {
		return j.contents, errReadOnlyManifest
	} else if j.wr == nil {
		// pass the update to |j.backing| if the journal is not initialized
		return j.backing.UpdateGCGen(ctx, behavior, lastLock, next, stats, writeHook)
	} else if j.contents.lock != lastLock {
		return j.contents, nil // |next| is stale
	}

	// UpdateGCGen below cannot update the root hash, only the GC generation
	// flush |j.contents| with the latest root hash here
	if err := j.flushToBackingManifest(ctx, behavior, j.contents, stats); err != nil {
		return manifestContents{}, err
	}

	latest, err := j.backing.UpdateGCGen(ctx, behavior, j.contents.lock, next, stats, writeHook)
	if err != nil {
		return manifestContents{}, err
	} else if latest.root == next.root {
		j.contents = next // success
	}

	// if we're landing a new manifest without the chunk journal
	// then physically delete the journal here and cleanup |j.wr|
	if !containsJournalSpec(latest.specs) {
		if err = j.dropJournalWriter(ctx); err != nil {
			return manifestContents{}, dherrors.Fatalf(behavior, "%w: error dropping journal writer during UpdateGCGen", err)
		}
	}

	// Truncate the in-memory root and root timestamp metadata
	if !reflogDisabled {
		j.reflogRingBuffer.Truncate()
	}

	return latest, nil
}

// flushToBackingManifest attempts to update the backing file manifest with |next|. This is necessary
// when making manifest updates other than root hash updates (adding new table files, updating GC gen, etc).
func (j *ChunkJournal) flushToBackingManifest(ctx context.Context, behavior dherrors.FatalBehavior, next manifestContents, stats *Stats) error {
	// The manifest names a root only once the journal's chunk records are on
	// disk: a process killed after this write leaves a root the store holds.
	// Every manifest write that can name a root whose chunks the journal holds
	// comes through here: Update's table-set change, closeBackingManifest, and
	// UpdateGCGen's write of the current contents before it lands the GC's
	// manifest, which names the same root. A write that passes to |j.backing|
	// with no journal writer has no journal records to sync.
	// [LAW:no-ambient-temporal-coupling] [LAW:single-enforcer]
	if err := j.wr.syncChunks(ctx, behavior); err != nil {
		return err
	}
	_, prev, err := j.backing.ParseIfExists(ctx, stats, nil)
	if err != nil {
		return err
	}
	var mc manifestContents
	mc, err = j.backing.Update(ctx, behavior, prev.lock, next, stats, nil)
	if err != nil {
		return err
	} else if mc.lock != next.lock {
		return errOptimisticLockFailedTables
	}
	return nil
}

// closeBackingManifest leaves the backing manifest as it is when it already
// names this journal's table set: the root it would otherwise take is in the
// journal, which every open reads.
func (j *ChunkJournal) closeBackingManifest(ctx context.Context) error {
	ok, prev, err := j.backing.ParseIfExists(ctx, &Stats{}, nil)
	if err != nil {
		return err
	}
	if ok && equalSpecs(prev.specs, j.contents.specs) {
		return nil
	}
	return j.flushToBackingManifest(ctx, dherrors.FatalBehaviorError, j.contents, &Stats{})
}

// abortBootstrap returns the ChunkJournal to its uninitialized state
// after a failed bootstrapJournalWriter. A later call will be
// responsible for boostraping. |created| says whether the failed call
// made the journal file, in which case we should delete it as part of
// cleanup.
func (j *ChunkJournal) abortBootstrap(ctx context.Context, created bool) error {
	if j.wr == nil {
		return nil
	}
	if created {
		return j.dropJournalWriter(ctx)
	}

	curr := j.wr
	j.wr = nil
	// A retry replays the journal from the beginning, so drop the roots this
	// attempt collected rather than recording them twice.
	if !reflogDisabled {
		j.reflogRingBuffer.Truncate()
	}
	j.persister.pruneMu.RLock()
	defer j.persister.pruneMu.RUnlock()
	defer j.persister.removeProtected(journalAddr)
	return curr.Close()
}

func (j *ChunkJournal) dropJournalWriter(ctx context.Context) error {
	curr := j.wr
	if curr == nil {
		return nil
	}
	j.wr = nil
	// Dropping the journal also removes it from the persister's protected set.
	j.persister.pruneMu.RLock()
	defer j.persister.pruneMu.RUnlock()
	defer j.persister.removeProtected(journalAddr)
	if err := curr.Close(); err != nil {
		return err
	}
	return deleteJournalAndIndexFiles(ctx, curr.path)
}

// ParseIfExists implements manifest.
func (j *ChunkJournal) ParseIfExists(ctx context.Context, stats *Stats, readHook func() error) (ok bool, mc manifestContents, err error) {
	if j.wr == nil || j.contents.root.IsEmpty() {
		// parse contents from |j.backing| if the journal is not initialized
		return j.backing.ParseIfExists(ctx, stats, readHook)
	}
	if readHook != nil {
		if err = readHook(); err != nil {
			return false, manifestContents{}, err
		}
	}
	ok, mc = true, j.contents
	return
}

func (j *ChunkJournal) maybeInit(ctx context.Context, behavior dherrors.FatalBehavior) (err error) {
	if j.wr == nil {
		err = j.bootstrapJournalWriter(ctx, behavior)
	}
	return
}

// Close implements io.Closer. It closes the journal writer and flushes the
// latest root to the backing manifest. It does not release the backing
// manifest's file lock; that is done by journalManifestWrapper.Close, which a
// NomsBlockStore invokes through the manifest interface. When a ChunkJournal is
// constructed and closed directly (e.g. in tests), callers must also close
// |j.backing| to release the lock.
func (j *ChunkJournal) Close() (err error) {
	if j.wr != nil {
		// Flush the latest root to the backing manifest, while the writer is
		// open: the manifest write syncs the journal's chunk records first
		// (flushToBackingManifest), which a closed writer cannot do.
		// [LAW:no-ambient-temporal-coupling]
		//
		// If j.contents is empty --- its lock is the zero
		// value --- then there is nothing to flush; there is
		// no root and there are no other table files. This
		// happens if we bootstrapped the journal in a store
		// with no manifest but then never successfully landed
		// a root update before we got to this Close call. In
		// that case, it's fine to write no manifest at
		// all. Attempting to write a manifest with no root
		// value and no referenced table files (or a 0 chunk
		// vvvv file) is not clearly better behavior.
		if !j.backing.readOnly() && !j.contents.lock.IsEmpty() {
			// Let caller implement FatalBehavior.
			err = j.closeBackingManifest(context.Background())
		}
		err = errors.Join(err, j.wr.Close())
	}
	return err
}

func (j *ChunkJournal) Teardown(ctx context.Context) error {
	return nil
}

// journalManifestWrapper adapts a *ChunkJournal to the manifest interface so a
// NomsBlockStore can hold the journal as its manifest separately from holding
// it as its tablePersister. The journal writer is closed and the latest root is
// flushed to the backing manifest through the tablePersister path
// (ChunkJournal.Close); this wrapper's Close releases the backing manifest,
// which holds the exclusive database file lock.
type journalManifestWrapper struct {
	journal *ChunkJournal
}

// Name implements manifest.
func (w journalManifestWrapper) Name() string {
	return w.journal.Name()
}

// ParseIfExists implements manifest.
func (w journalManifestWrapper) ParseIfExists(ctx context.Context, stats *Stats, readHook func() error) (bool, manifestContents, error) {
	return w.journal.ParseIfExists(ctx, stats, readHook)
}

// Update implements manifest.
func (w journalManifestWrapper) Update(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, next manifestContents, stats *Stats, writeHook func() error) (manifestContents, error) {
	return w.journal.Update(ctx, behavior, lastLock, next, stats, writeHook)
}

// UpdateGCGen implements manifest.
func (w journalManifestWrapper) UpdateGCGen(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, next manifestContents, stats *Stats, writeHook func() error) (manifestContents, error) {
	return w.journal.UpdateGCGen(ctx, behavior, lastLock, next, stats, writeHook)
}

// Close implements manifest. It releases the backing manifest, which holds the
// exclusive database file lock for a journaling store. Closing the journal
// writer and flushing the latest root happen in ChunkJournal.Close, via the
// tablePersister path.
func (w journalManifestWrapper) Close() error {
	return w.journal.backing.Close()
}

func (j *ChunkJournal) AccessMode() chunks.ExclusiveAccessMode {
	if j.backing.readOnly() {
		return chunks.ExclusiveAccessMode_ReadOnly
	}
	return chunks.ExclusiveAccessMode_Exclusive
}

func (j *ChunkJournal) Size() int64 {
	if j.wr != nil {
		return j.wr.size()
	} else {
		return 0
	}
}

type journalConjoiner struct {
	child conjoinStrategy
}

func (c journalConjoiner) conjoinRequired(ts *tableSet) bool {
	return c.child.conjoinRequired(ts)
}

func (c journalConjoiner) chooseConjoinees(upstream []tableSpec) (conjoinees []tableSpec, err error) {
	pruned := make([]tableSpec, 0, len(upstream))
	for _, ts := range upstream {
		if !isJournalAddr(ts.name) {
			pruned = append(pruned, ts)
		}
	}
	return c.child.chooseConjoinees(pruned)
}

// JournalLock is how a journaling store treats the file lock that makes it
// the one store on its directory that may write.
type JournalLock int

const (
	// JournalLockOrReadOnly tries the lock and opens read-only when another
	// store holds it.
	JournalLockOrReadOnly JournalLock = iota
	// JournalLockOrFail tries the lock and fails with ErrDatabaseLocked when
	// another store holds it.
	JournalLockOrFail
	// JournalReadOnly opens read-only without trying the lock, so the store
	// neither waits on a writer nor keeps one out.
	JournalReadOnly
)

// JournalLockObserver is told when a journaling store takes its directory's
// file lock and when it lets the lock go: Taken right after the lock is held,
// Released right after it is let go, on Close and on every failure of the
// store's open that releases it. A store that never takes the lock (read-only,
// or one that lost the race) tells it nothing. An embedder that reports on the
// lock's holder installs one on the context it opens the store under, as it
// does WithJournalWarningObserver.
type JournalLockObserver struct {
	Taken    func()
	Released func()
}

type journalLockObserverKey struct{}

// WithJournalLockObserver returns ctx carrying observer, which a journaling
// store opened under it tells about its file lock. Both funcs must be set.
func WithJournalLockObserver(ctx context.Context, observer JournalLockObserver) context.Context {
	return context.WithValue(ctx, journalLockObserverKey{}, observer)
}

// journalLockObserverFrom is the observer ctx carries, or one that does
// nothing when it carries none.
func journalLockObserverFrom(ctx context.Context) JournalLockObserver {
	if observer, ok := ctx.Value(journalLockObserverKey{}).(JournalLockObserver); ok {
		return observer
	}
	return JournalLockObserver{Taken: func() {}, Released: func() {}}
}

// journalFileLock is a held journal file lock and the observer told when it
// is let go. release is the one place a journaling store lets its lock go.
type journalFileLock struct {
	lock     *filelocks.Lock
	observer JournalLockObserver
}

// release unlocks and closes the lock, then tells the observer.
func (l *journalFileLock) release() error {
	err := l.lock.Unlock()
	if cerr := l.lock.Close(); err == nil {
		err = cerr // keep first error
	}
	l.observer.Released()
	return err
}

// newJournalLock takes the lock in |dir| as |policy| says, waiting up to
// |timeout| for it (0 tries once). It returns the held lock, or nil for a
// read-only store. A held lock is held until the journalManifest closes, or
// until the store's open fails.
func newJournalLock(ctx context.Context, dir string, policy JournalLock, timeout time.Duration) (*journalFileLock, chunks.ExclusiveAccessMode, error) {
	switch policy {
	case JournalReadOnly:
		return nil, chunks.ExclusiveAccessMode_ReadOnly, nil
	case JournalLockOrReadOnly, JournalLockOrFail:
	default:
		return nil, chunks.ExclusiveAccessMode_ReadOnly, fmt.Errorf("unknown journal lock policy %d", policy)
	}
	lock, err := filelocks.New(filepath.Join(dir, lockFileName))
	if err != nil {
		return nil, chunks.ExclusiveAccessMode_ReadOnly, err
	}
	// try to take the file lock. if we fail, make the manifest read-only.
	// if we succeed, hold the file lock until we close the journalManifest
	if timeout == 0 {
		err = lock.TryLock()
		if errors.Is(err, filelocks.ErrLocked) {
			err = filelocks.ErrTimeout
		}
	} else {
		err = lock.LockWithTimeout(timeout)
	}
	if errors.Is(err, filelocks.ErrTimeout) {
		// We didn't acquire the lock; close the *Lock instance and
		// either fail or fall back to read-only mode.
		_ = lock.Close()
		if policy == JournalLockOrFail {
			return nil, chunks.ExclusiveAccessMode_ReadOnly, ErrDatabaseLocked
		}
		return nil, chunks.ExclusiveAccessMode_ReadOnly, nil
	} else if err != nil {
		_ = lock.Close()
		return nil, chunks.ExclusiveAccessMode_ReadOnly, err
	}
	held := &journalFileLock{lock: lock, observer: journalLockObserverFrom(ctx)}
	held.observer.Taken()
	return held, chunks.ExclusiveAccessMode_Exclusive, nil
}

// newJournalManifest makes a new file manifest over |lock|, the held journal
// file lock, or nil for a read-only manifest. It owns the lock once it
// returns without error; on error the caller still does.
func newJournalManifest(ctx context.Context, dir string, lock *journalFileLock) (m *journalManifest, err error) {
	m = &journalManifest{dir: dir, lock: lock}

	var f *os.File
	f, err = openIfExists(filepath.Join(dir, manifestFileName))
	if err != nil {
		return nil, err
	} else if f == nil {
		return m, nil
	}
	defer func() {
		if cerr := f.Close(); err == nil {
			err = cerr // keep first error
		}
	}()

	var ok bool
	ok, _, err = m.ParseIfExists(ctx, &Stats{}, nil)
	if err != nil {
		return nil, err
	} else if !ok {
		err = ErrUnreadableManifest
		return nil, err
	}
	return
}

type journalManifest struct {
	lock *journalFileLock
	dir  string
}

func (jm *journalManifest) readOnly() bool {
	return jm.lock == nil
}

// Name implements manifest.
func (jm *journalManifest) Name() string {
	return jm.dir
}

// ParseIfExists implements manifest.
func (jm *journalManifest) ParseIfExists(ctx context.Context, stats *Stats, readHook func() error) (exists bool, contents manifestContents, err error) {
	t1 := time.Now()
	defer func() { stats.ReadManifestLatency.SampleTimeSince(t1) }()
	return parseIfExists(ctx, jm.dir, readHook)
}

// Update implements manifest.
func (jm *journalManifest) Update(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, newContents manifestContents, stats *Stats, writeHook func() error) (mc manifestContents, err error) {
	if jm.readOnly() {
		_, mc, err = jm.ParseIfExists(ctx, stats, nil)
		if err != nil {
			return manifestContents{}, err
		}
		// return current contents and sentinel error
		return mc, errReadOnlyManifest
	}

	t1 := time.Now()
	defer func() { stats.WriteManifestLatency.SampleTimeSince(t1) }()
	checker := func(upstream, contents manifestContents) error {
		if contents.gcGen != upstream.gcGen {
			return chunks.ErrGCGenerationExpired
		}
		return nil
	}
	return updateWithChecker(ctx, behavior, jm.dir, checker, lastLock, newContents, writeHook)
}

// UpdateGCGen implements manifest.
func (jm *journalManifest) UpdateGCGen(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, newContents manifestContents, stats *Stats, writeHook func() error) (mc manifestContents, err error) {
	if jm.readOnly() {
		_, mc, err = jm.ParseIfExists(ctx, stats, nil)
		if err != nil {
			return manifestContents{}, err
		}
		// return current contents and sentinel error
		return mc, errReadOnlyManifest
	}

	t1 := time.Now()
	defer func() { stats.WriteManifestLatency.SampleTimeSince(t1) }()
	return updateWithChecker(ctx, behavior, jm.dir, updateGCGenManifestCheck, lastLock, newContents, writeHook)
}

func updateGCGenManifestCheck(upstream, contents manifestContents) error {
	if contents.root != upstream.root {
		return errors.New("UpdateGCGen() cannot update the root. The attempt to do this is a bug in Dolt. Please report at https://github.com/dolthub/dolt/issues.")
	} else if contents.gcGen == upstream.gcGen {
		// Allow a no-op update.  These can happen
		// when we went through a GC cycle because the
		// store had novelty (novel upstreams,
		// memtables), but the end state was still the
		// same as what was in the manifest.
		return nil
	}
	return nil
}

func (jm *journalManifest) Close() (err error) {
	if jm.lock != nil {
		err = jm.lock.release()
		jm.lock = nil
	}
	return
}

func containsJournalSpec(specs []tableSpec) (ok bool) {
	for _, spec := range specs {
		if isJournalAddr(spec.name) {
			ok = true
			break
		}
	}
	return
}
