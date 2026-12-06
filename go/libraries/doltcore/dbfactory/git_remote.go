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

package dbfactory

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	filelocks "github.com/dolthub/file-locks"

	"github.com/dolthub/dolt/go/libraries/doltcore/memlimit"
	"github.com/dolthub/dolt/go/libraries/utils/config"
	"github.com/dolthub/dolt/go/libraries/utils/gitauth"
	"github.com/dolthub/dolt/go/libraries/utils/gitcmd"
	"github.com/dolthub/dolt/go/store/blobstore"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/nbs"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/util/tempfiles"
)

const (
	// GitCacheRootParam is the directory that holds the per-remote local cache
	// repositories, used as given: <git_cache_root>/<hash>/repo.git. Callers choose
	// the layout: the Dolt CLI passes <repoRoot>/.dolt/git-remote-cache (see
	// GitRemoteCacheDirName), while other embedders can pass any directory.
	GitCacheRootParam = "git_cache_root"
	// GitRemoteCacheDirName is the conventional directory, under a Dolt repository's
	// `.dolt/`, that the Dolt CLI uses for git remote caches.
	GitRemoteCacheDirName = "git-remote-cache"
	// GitRemoteSpoolDirName is the directory under the git cache root for the local
	// table file copies of the git remotes under that root.
	GitRemoteSpoolDirName = "spools"
	// DisableGitRemoteInfoBranchParam, when present, opens a git remote whose store never pushes the
	// visible info branch (blobstore.DefaultInfoBranch), whatever DOLT_REMOTE_INFO_BRANCH says. An
	// embedder whose remote is its users' own repository sets it so no branch appears there.
	DisableGitRemoteInfoBranchParam = "disable_git_remote_info_branch"
	GitRefParam                     = "git_ref"
	GitRemoteNameParam              = "git_remote_name"
	defaultGitRef                   = "refs/dolt/data"
	defaultGitRemoteName            = "origin"
)

var ErrGitRemoteHasNoBranches = errors.New("git remote has no branches")

// ErrNotGitRemote is the error GitRemoteCacheKey and the git remote factory return for a URL whose scheme is
// not a git+ scheme: the remote is not git-backed, so it has no cache repository.
var ErrNotGitRemote = errors.New("not a git remote")

// GitCacheBaseProvider provides the directory a repo's git remote caches live in, when the
// embedder keeps them outside the repo; it is passed as GitCacheRootParam in place of
// <repo root>/.dolt/git-remote-cache. Implementations should return ok=false to keep the
// caches under the repo root.
type GitCacheBaseProvider interface {
	GitCacheBase() (string, bool)
}

// GitRemoteInfoBranchDisabler reports, for the git remotes a dialer opens, whether their stores
// push no info branch (see DisableGitRemoteInfoBranchParam).
type GitRemoteInfoBranchDisabler interface {
	GitRemoteInfoBranchDisabled() bool
}

// GitCacheRootProvider provides the local Dolt repo root for per-repo git remote caches.
// Implementations should return ok=false when no repo root is available.
type GitCacheRootProvider interface {
	GitCacheRoot() (string, bool)
}

// GitRemoteFactory opens a Dolt database backed by a Git remote, using a local bare
// repository as an object cache and remote configuration store.
//
// Supported schemes (registered in factory.go):
// - git+file
// - git+http
// - git+https
// - git+ssh
type GitRemoteFactory struct{}

var _ DBFactory = GitRemoteFactory{}

func (fact GitRemoteFactory) PrepareDB(ctx context.Context, nbf *types.NomsBinFormat, urlObj *url.URL, params map[string]interface{}) error {
	switch strings.ToLower(urlObj.Scheme) {
	case GitFileScheme:
		remoteURL, _, err := parseGitRemoteFactoryURL(urlObj, params)
		if err != nil {
			return err
		}
		if remoteURL.Scheme != "file" {
			return fmt.Errorf("git+file: expected underlying file URL, got %q", remoteURL.Scheme)
		}
		p := filepath.Join(remoteURL.Host, filepath.FromSlash(remoteURL.Path))
		if p == "" {
			return fmt.Errorf("git+file: empty remote path")
		}
		if _, err := os.Stat(p); err == nil {
			return nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return runGitInitBare(ctx, p)
	default:
		return fmt.Errorf("prepare not supported for scheme %q", urlObj.Scheme)
	}
}

// gitRemoteStore is the one store CreateDB builds for a cache repository, shared by every open of that
// repository in the process, and the number of holds open on it.
type gitRemoteStore struct {
	key   string
	nbs   *nbs.NomsBlockStore
	holds int // guarded by gitRemoteCacheMu
}

// [LAW:no-shared-mutable-globals] gitRemoteCache is owned by this file: acquireCachedGitRemote,
// cacheGitRemote, releaseGitRemote and CloseGitRemotesUnderRoot are its only writers. Invariant: a store is
// in the map from the open that built it until the release of its last hold, or until its root is removed,
// and while it is there holds counts the holds open on it.
var (
	gitRemoteCacheMu sync.Mutex
	gitRemoteCache   = map[string]*gitRemoteStore{}
)

// gitRemoteHold is one open of a cached store: each database CreateDB returns for a git remote reads and
// writes through a hold of its own. Closing the hold, or tearing it down, releases it. The release that
// leaves the store with no holds tears the store down (gc, the last-known anchor, deleting the instance's
// own refs) and closes it, and returns what failed; any other release has nothing to report.
type gitRemoteHold struct {
	*nbs.NomsBlockStore
	store   *gitRemoteStore
	release sync.Once
}

func (h *gitRemoteHold) Close() error { return h.Teardown(context.Background()) }

// Teardown releases the hold; a second release of the same hold does nothing.
func (h *gitRemoteHold) Teardown(ctx context.Context) error {
	var err error
	h.release.Do(func() { err = releaseGitRemote(ctx, h.store) })
	return err
}

// acquireCachedGitRemote takes a hold on the cached store for |key|, reporting false when there is none.
func acquireCachedGitRemote(key string) (*gitRemoteHold, bool) {
	gitRemoteCacheMu.Lock()
	defer gitRemoteCacheMu.Unlock()
	s, ok := gitRemoteCache[key]
	if !ok {
		return nil, false
	}
	s.holds++
	return &gitRemoteHold{NomsBlockStore: s.nbs, store: s}, true
}

// cacheGitRemote caches |cs|, which the caller built for |key|, and returns the first hold on it.
func cacheGitRemote(key string, cs *nbs.NomsBlockStore) *gitRemoteHold {
	s := &gitRemoteStore{key: key, nbs: cs, holds: 1}
	gitRemoteCacheMu.Lock()
	gitRemoteCache[key] = s
	gitRemoteCacheMu.Unlock()
	return &gitRemoteHold{NomsBlockStore: s.nbs, store: s}
}

// releaseGitRemote gives up one hold on |s|. The release that leaves |s| with none, while |s| is still the
// cached store for its key, forgets it, tears it down and closes it. A store CloseGitRemotesUnderRoot
// already closed is no longer cached, so releasing its holds closes nothing twice.
//
// The teardown runs holding the cache repository's init.lock, the lock every build of a store over that
// repository takes, so no new store fetches into the repository while the teardown's gc prunes it. An open
// that takes a hold while the release waits for the lock keeps the store: the release finds it held again
// and leaves it.
func releaseGitRemote(ctx context.Context, s *gitRemoteStore) error {
	if !s.release() {
		return nil
	}
	// [LAW:single-enforcer] init.lock orders a store's teardown against every build over its repository.
	return withInitLock(filepath.Dir(s.key), func() error {
		if !s.forgetIfUnheld() {
			return nil
		}
		return errors.Join(s.nbs.Teardown(ctx), s.nbs.Close())
	})
}

// release gives up one hold on |s| and reports whether it left |s| unheld while still cached.
func (s *gitRemoteStore) release() bool {
	gitRemoteCacheMu.Lock()
	defer gitRemoteCacheMu.Unlock()
	s.holds--
	return s.holds == 0 && gitRemoteCache[s.key] == s
}

// forgetIfUnheld removes |s| from the cache if it is still cached and has no holds, and reports whether it did.
func (s *gitRemoteStore) forgetIfUnheld() bool {
	gitRemoteCacheMu.Lock()
	defer gitRemoteCacheMu.Unlock()
	if s.holds != 0 || gitRemoteCache[s.key] != s {
		return false
	}
	delete(gitRemoteCache, s.key)
	return true
}

// withInitLock runs |f| holding <hashDir>/init.lock, which serializes building, and tearing down, the store
// over the cache repository in |hashDir|, across goroutines and processes.
func withInitLock(hashDir string, f func() error) (err error) {
	lock, err := filelocks.New(filepath.Join(hashDir, "init.lock"))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, lock.Close()) }()
	if err := lock.Lock(); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, lock.Unlock()) }()
	return f()
}

// CloseGitRemotesUnderRoot closes and forgets every cached git remote store whose cache repository lives
// under |root|, the directory that holds a database's `.dolt` directory. Callers use it before deleting
// |root|: the cached store holds files inside the cache repository open, and an entry left behind would hand
// the next open of that remote a store backed by files that are no longer on disk.
//
// Only a database that is being removed may be passed here: unlike releasing a hold, this really does close a
// store that other holders of the same remote are still sharing. It does not tear the store down first:
// tearing down repacks and prunes refs in the cache repository, which is about to be deleted along with the
// rest of |root|.
func CloseGitRemotesUnderRoot(root string) error {
	if strings.TrimSpace(root) == "" {
		return nil
	}
	underRoot, err := GitRemoteCachesUnderRoot(root)
	if err != nil {
		return err
	}

	var closing []*gitRemoteStore
	gitRemoteCacheMu.Lock()
	for cacheRepo, s := range gitRemoteCache {
		if underRoot(cacheRepo) {
			closing = append(closing, s)
			delete(gitRemoteCache, cacheRepo)
		}
	}
	gitRemoteCacheMu.Unlock()

	var errs []error
	for _, s := range closing {
		errs = append(errs, s.nbs.Close())
	}
	return errors.Join(errs...)
}

// GitRemoteCachesUnderRoot returns the predicate that says whether a cache repository (a key
// GitRemoteCacheKey returns) lives under |root|, the directory that holds a database's `.dolt` directory:
// that is, whether removing |root| removes the cache repository with it.
func GitRemoteCachesUnderRoot(root string) (func(cacheRepo string) bool, error) {
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	prefix := filepath.Join(abs, DoltDir, GitRemoteCacheDirName) + string(filepath.Separator)
	return func(cacheRepo string) bool { return strings.HasPrefix(cacheRepo, prefix) }, nil
}

// databaseOver returns the database that reads and writes through |h|.
func databaseOver(h *gitRemoteHold) (datas.Database, types.ValueReadWriter, tree.NodeStore) {
	vrw := types.NewValueStore(h)
	ns := tree.NewNodeStore(h)
	return datas.NewTypesDatabase(vrw, ns), vrw, ns
}

// rebasedDatabaseOver returns the database over |h|, a hold on a store some earlier open built, as if the
// store had been newly opened: the store can be holding a root read before another holder pushed to the
// remote, so the rebase reads the manifest again, which fetches from the git remote.
func rebasedDatabaseOver(ctx context.Context, h *gitRemoteHold) (datas.Database, types.ValueReadWriter, tree.NodeStore, error) {
	if err := h.Rebase(ctx); err != nil {
		return nil, nil, nil, errors.Join(err, h.Close())
	}
	db, vrw, ns := databaseOver(h)
	return db, vrw, ns, nil
}

// afterGitRemoteCacheMiss runs when an open finds no cached store and goes to build one. Tests set it to
// line opens up at that step.
var afterGitRemoteCacheMiss = func() {}

var gitBlobstoreSyncForReadTTLOverride time.Duration

// gitBlobstoreClockOverride is the clock a test gives the stores CreateDB opens; nil means time.Now.
var gitBlobstoreClockOverride func() time.Time

func (fact GitRemoteFactory) CreateDB(ctx context.Context, nbf *types.NomsBinFormat, urlObj *url.URL, params map[string]interface{}) (datas.Database, types.ValueReadWriter, tree.NodeStore, error) {
	bsOpts, err := gitRemoteOptions(params)
	if err != nil {
		return nil, nil, nil, err
	}
	remoteURL, ref, err := parseGitRemoteFactoryURL(urlObj, params)
	if err != nil {
		return nil, nil, nil, err
	}

	cacheRepo, err := GitRemoteCacheKey(urlObj, params)
	if err != nil {
		return nil, nil, nil, err
	}

	if h, ok := acquireCachedGitRemote(cacheRepo); ok {
		return rebasedDatabaseOver(ctx, h)
	}
	afterGitRemoteCacheMiss()

	hashDir := filepath.Dir(cacheRepo)
	if err := os.MkdirAll(hashDir, 0o755); err != nil {
		return nil, nil, nil, err
	}
	var h *gitRemoteHold
	built := false
	// [LAW:single-enforcer] init.lock serializes every build of a store over this cache repository, and every
	// teardown of one, across goroutines and processes. An open that waited here finds the store the open
	// ahead of it built, so no store is ever built for a key that already has one. The locked section only
	// looks the store up or builds it: a rebase of a cached store fetches, and runs after the lock is released.
	err = withInitLock(hashDir, func() error {
		if cached, ok := acquireCachedGitRemote(cacheRepo); ok {
			h = cached
			return nil
		}
		cs, err := buildGitRemoteStore(ctx, nbf, cacheRepo, remoteURL, ref, resolveGitRemoteName(params), bsOpts)
		if err != nil {
			return err
		}
		h, built = cacheGitRemote(cacheRepo, cs), true
		return nil
	})
	if err != nil {
		if h != nil {
			err = errors.Join(err, h.Close())
		}
		return nil, nil, nil, err
	}
	if built {
		db, vrw, ns := databaseOver(h)
		return db, vrw, ns, nil
	}
	return rebasedDatabaseOver(ctx, h)
}

// buildGitRemoteStore sets up the cache repository |cacheRepo| for |remoteURL| and builds a store over it.
// The caller holds the repository's init.lock.
func buildGitRemoteStore(ctx context.Context, nbf *types.NomsBinFormat, cacheRepo string, remoteURL *url.URL, ref, remoteName string, bsOpts blobstore.GitBlobstoreOptions) (*nbs.NomsBlockStore, error) {
	gitURL := gitRemoteURLString(remoteURL)
	initFlags, err := remoteInitFlags(ctx, cacheRepo, gitURL)
	if err != nil {
		return nil, err
	}
	// The cache repo must use the remote's object format. Git refuses to push
	// between repositories with different hash algorithms.
	if err := ensureBareRepo(ctx, cacheRepo, initFlags...); err != nil {
		return nil, err
	}

	// Ensure the configured git remote exists and points to the underlying git remote URL.
	if err := ensureGitRemoteURL(ctx, cacheRepo, remoteName, gitURL); err != nil {
		return nil, err
	}

	q := nbs.NewUnlimitedMemQuotaProvider()
	bsOpts.RemoteName = remoteName
	bsOpts.SyncForReadTTL = gitBlobstoreSyncForReadTTLOverride
	bsOpts.Now = gitBlobstoreClockOverride
	// Remove the spools of processes which died holding them before making this one's, so a
	// process that is killed does not leave them for good. A failure only leaves them for the
	// next process to try.
	spoolParent := filepath.Join(filepath.Dir(filepath.Dir(cacheRepo)), GitRemoteSpoolDirName)
	_ = tempfiles.CleanDir(spoolParent)
	bsOpts.SpoolDir, err = tempfiles.NewLockedDir(spoolParent)
	if err != nil {
		return nil, err
	}
	nbsCS, err := nbs.NewGitStore(ctx, nbf.VersionString(), cacheRepo, ref, bsOpts, memlimit.MemtableSize(), q)
	if err != nil {
		return nil, errors.Join(err, bsOpts.SpoolDir.Close())
	}
	return nbsCS, nil
}

// gitRemoteOptions reads a git remote store's options from |params|. For the history settings the
// environment overrides repository/global configuration supplied by the caller. The info branch is
// the embedder's to turn off: with DisableGitRemoteInfoBranchParam present the store pushes none,
// whatever the environment says; otherwise DOLT_REMOTE_INFO_BRANCH may rename or disable the default.
func gitRemoteOptions(params map[string]interface{}) (blobstore.GitBlobstoreOptions, error) {
	var opts blobstore.GitBlobstoreOptions
	// [LAW:single-enforcer] the factory is the one place that decides a store's info branch.
	if _, disabled := params[DisableGitRemoteInfoBranchParam]; !disabled {
		opts.InfoBranch = blobstore.ResolveInfoBranch(blobstore.DefaultInfoBranch)
	}
	for _, setting := range []struct{ key, env string }{
		{config.GitRemoteMaxHistoryCommits, "DOLT_GIT_REMOTE_MAX_HISTORY_COMMITS"},
		{config.GitRemoteResetOnPrune, "DOLT_GIT_REMOTE_RESET_HISTORY_ON_PRUNE"},
	} {
		value, present := os.LookupEnv(setting.env)
		if !present {
			if raw, ok := params[setting.key]; ok {
				value, present = raw.(string)
				if !present {
					return opts, fmt.Errorf("%s must be a string", setting.key)
				}
			}
		}
		if !present {
			continue
		}
		switch setting.key {
		case config.GitRemoteMaxHistoryCommits:
			n, parseErr := strconv.Atoi(value)
			if parseErr != nil {
				return opts, fmt.Errorf("%s must be a non-negative integer (0 means unlimited), got %q: %w", setting.key, value, parseErr)
			}
			if n < 0 {
				return opts, fmt.Errorf("%s must be a non-negative integer (0 means unlimited), got %q", setting.key, value)
			}
			opts.MaxHistoryCommits = &n
		case config.GitRemoteResetOnPrune:
			var resetOnPrune bool
			switch value {
			case "true":
				resetOnPrune = true
			case "false":
				resetOnPrune = false
			default:
				return opts, fmt.Errorf("%s must be true or false, got %q", setting.key, value)
			}
			opts.ResetHistoryOnPrune = &resetOnPrune
		}
	}
	return opts, nil
}

// remoteInitFlags returns the git init flags that match the object format of
// the remote at |remoteURL|, read from the length of a branch oid. A SHA-1
// remote needs none, and git older than 2.29 rejects --object-format. git
// ls-remote runs with |gitDir|, which need not exist, so the config of the
// repository dolt runs in does not apply. It returns ErrGitRemoteHasNoBranches
// when the remote has no branch.
func remoteInitFlags(ctx context.Context, gitDir string, remoteURL string) ([]string, error) {
	// The error omits |remoteURL|, which can hold credentials.
	cmd, err := gitCmd(ctx, "--git-dir", gitDir, "ls-remote", "--heads", "--", remoteURL)
	if err != nil {
		return nil, err
	}
	// Only stdout holds oids. stderr can carry ssh or GIT_TRACE lines.
	out, err := cmd.Output()
	if err != nil {
		var stderr []byte
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			stderr = exitErr.Stderr
		}
		base := fmt.Errorf("git ls-remote --heads failed: %w\noutput:\n%s", err, strings.TrimSpace(string(stderr)))
		return nil, gitauth.NormalizeError(ctx, base, stderr)
	}
	fields := strings.Fields(string(out))
	if len(fields) == 0 {
		return nil, fmt.Errorf("%w: cannot push to %q; initialize the repository with an initial branch/commit first", ErrGitRemoteHasNoBranches, remoteURL)
	}
	if len(fields[0]) == 64 {
		return []string{"--object-format=sha256"}, nil
	}
	return nil, nil
}

// IsGitRemoteScheme reports whether a remote URL with |scheme| is git-backed: a git+ scheme, which the git
// remote factory opens.
func IsGitRemoteScheme(scheme string) bool {
	return strings.HasPrefix(strings.ToLower(scheme), "git+")
}

func parseGitRemoteFactoryURL(urlObj *url.URL, params map[string]interface{}) (remoteURL *url.URL, ref string, err error) {
	if urlObj == nil {
		return nil, "", fmt.Errorf("nil url")
	}
	scheme := strings.ToLower(urlObj.Scheme)
	if !IsGitRemoteScheme(scheme) {
		return nil, "", fmt.Errorf("%w: expected git+ scheme, got %q", ErrNotGitRemote, urlObj.Scheme)
	}
	underlyingScheme := strings.TrimPrefix(scheme, "git+")
	if underlyingScheme == "" {
		return nil, "", fmt.Errorf("invalid git+ scheme %q", urlObj.Scheme)
	}

	ref = resolveGitRemoteRef(params)

	cp := *urlObj
	cp.Scheme = underlyingScheme
	cp.RawQuery = ""
	cp.Fragment = ""
	return &cp, ref, nil
}

// gitRemoteURLString converts a parsed remote URL back to a string suitable for
// passing to git commands. If the URL has an ssh scheme and the path starts with
// "/./", it was originally an SCP-style relative path (e.g. git@host:path.git).
// We reconstruct SCP-style format so git treats the path as relative to the SSH
// user's home directory.
func gitRemoteURLString(u *url.URL) string {
	if strings.ToLower(u.Scheme) == "ssh" && strings.HasPrefix(u.Path, "/./") {
		// Reconstruct SCP-style: [user@]host:relativePath
		host := u.Host
		if u.User != nil {
			host = u.User.String() + "@" + u.Host
		}
		return host + ":" + strings.TrimPrefix(u.Path, "/./")
	}
	return u.String()
}

func resolveGitRemoteRef(params map[string]interface{}) string {
	// Prefer an explicit remote parameter (e.g. from `--ref`).
	if params != nil {
		if v, ok := params[GitRefParam]; ok && v != nil {
			s, ok := v.(string)
			if ok {
				if s = strings.TrimSpace(s); s != "" {
					return s
				}
			}
		}
	}
	return defaultGitRef
}

func resolveGitRemoteName(params map[string]interface{}) string {
	if params != nil {
		if v, ok := params[GitRemoteNameParam]; ok && v != nil {
			s, ok := v.(string)
			if ok {
				if s = strings.TrimSpace(s); s != "" {
					return s
				}
			}
		}
	}
	return defaultGitRemoteName
}

// resolveGitCacheRoot parses and validates GitCacheRootParam.
// It returns ok=false when the param is not present.
func resolveGitCacheRoot(params map[string]interface{}) (root string, ok bool, err error) {
	if params == nil {
		return "", false, nil
	}
	v, ok := params[GitCacheRootParam]
	if !ok || v == nil {
		return "", false, nil
	}
	s, ok := v.(string)
	if !ok {
		return "", false, fmt.Errorf("%s must be a string", GitCacheRootParam)
	}
	if strings.TrimSpace(s) == "" {
		return "", false, fmt.Errorf("%s cannot be empty", GitCacheRootParam)
	}
	return s, true, nil
}

// GitRemoteCacheKey returns the local bare repository path used as the cache key
// by both GitRemoteFactory and the SQL database provider. It identifies a remote
// by its local database cache root, underlying URL, and effective Git ref.
// URL paths and refs retain their case; omitted or blank refs use the default.
// A URL that is not git-backed has no cache repository: its error wraps
// [ErrNotGitRemote], which callers tell apart from a malformed URL with errors.Is.
func GitRemoteCacheKey(urlObj *url.URL, params map[string]interface{}) (string, error) {
	remoteURL, ref, err := parseGitRemoteFactoryURL(urlObj, params)
	if err != nil {
		return "", err
	}
	cacheRoot, ok, err := resolveGitCacheRoot(params)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", fmt.Errorf("%s is required for git remotes", GitCacheRootParam)
	}
	return cacheRepoPath(cacheRoot, remoteURL.String(), ref)
}

func cacheRepoPath(cacheBase, remoteURL, ref string) (string, error) {
	if strings.TrimSpace(cacheBase) == "" {
		return "", fmt.Errorf("empty git cache base")
	}
	return filepath.Join(cacheBase, gitCacheKey(remoteURL, ref), "repo.git"), nil
}

func gitCacheKey(remoteURL, ref string) string {
	sum := sha256.Sum256([]byte(remoteURL + "|" + ref))
	return hex.EncodeToString(sum[:])
}

func ensureBareRepo(ctx context.Context, gitDir string, initFlags ...string) error {
	if gitDir == "" {
		return fmt.Errorf("empty gitDir")
	}
	if st, err := os.Stat(gitDir); err == nil {
		if !st.IsDir() {
			return fmt.Errorf("git cache repo path is not a directory: %s", gitDir)
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return runGitInitBare(ctx, gitDir, initFlags...)
}

func ensureGitRemoteURL(ctx context.Context, gitDir string, remoteName string, remoteURL string) error {
	if strings.TrimSpace(remoteName) == "" {
		return fmt.Errorf("empty remote name")
	}
	if strings.TrimSpace(remoteURL) == "" {
		return fmt.Errorf("empty remote url")
	}

	// Prefer `remote add` as the first attempt for concurrency safety.
	// Insert `--` so remoteName can't be interpreted as a flag.
	err := runGitInDirNoOutput(ctx, gitDir, "remote", "add", "--", remoteName, remoteURL)
	if err == nil {
		return nil
	}

	// If another concurrent call added the remote first, treat that as success by setting the URL.
	if isGitRemoteAlreadyExistsError(err, remoteName) {
		return runGitInDirNoOutput(ctx, gitDir, "remote", "set-url", "--", remoteName, remoteURL)
	}
	return err
}

func isGitRemoteAlreadyExistsError(err error, remoteName string) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	// Examples from git:
	// - "error: remote origin already exists."
	// - "fatal: remote origin already exists."
	return strings.Contains(s, "remote "+strings.ToLower(remoteName)+" already exists")
}

// gitCmd builds a git invocation through gitcmd, the one way lit and Dolt
// start git, with LC_ALL=C so that error-message parsing works regardless of
// the user's locale.
func gitCmd(ctx context.Context, args ...string) (*gitcmd.Cmd, error) {
	if _, err := exec.LookPath("git"); err != nil {
		return nil, fmt.Errorf("git not found on PATH: %w", err)
	}
	return gitcmd.Command(ctx, gitcmd.Spec{Env: append(os.Environ(), "LC_ALL=C")}, args...), nil
}

func runGitInitBare(ctx context.Context, dir string, initFlags ...string) error {
	if strings.TrimSpace(dir) == "" {
		return fmt.Errorf("empty dir")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	// Use `--git-dir` to make init idempotent if the directory already exists.
	return runGitInDirNoOutput(ctx, dir, append([]string{"init", "--bare"}, initFlags...)...)
}

func runGitInDir(ctx context.Context, gitDir string, args ...string) (string, error) {
	all := append([]string{"--git-dir", gitDir}, args...)
	cmd, err := gitCmd(ctx, all...)
	if err != nil {
		return "", err
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		base := fmt.Errorf("git %s failed: %w\noutput:\n%s", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
		return "", gitauth.NormalizeError(ctx, base, out)
	}
	return string(out), nil
}

func runGitInDirNoOutput(ctx context.Context, gitDir string, args ...string) error {
	_, err := runGitInDir(ctx, gitDir, args...)
	return err
}
