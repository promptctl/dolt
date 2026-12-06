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

package dprocedures

import (
	"fmt"

	"github.com/dolthub/go-mysql-server/sql"

	"github.com/dolthub/dolt/go/cmd/dolt/cli"
	"github.com/dolthub/dolt/go/libraries/doltcore/branch_control"
	"github.com/dolthub/dolt/go/libraries/doltcore/dbfactory"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/env"
	"github.com/dolthub/dolt/go/libraries/doltcore/env/actions"
	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dsess"
	"github.com/dolthub/dolt/go/libraries/utils/argparser"
	"github.com/dolthub/dolt/go/store/datas/pull"
)

// doltFetch is the stored procedure version for the CLI command `dolt fetch`.
func doltFetch(ctx *sql.Context, args ...string) (sql.RowIter, error) {
	res, err := doDoltFetch(ctx, args)
	if err != nil {
		return nil, err
	}
	return rowToIter(int64(res)), nil
}

func doDoltFetch(ctx *sql.Context, args []string) (int, error) {
	dbName := ctx.GetCurrentDatabase()

	if len(dbName) == 0 {
		return cmdFailure, fmt.Errorf("empty database name")
	}
	if err := branch_control.CheckAccess(ctx, branch_control.Permissions_Write); err != nil {
		return cmdFailure, err
	}

	sess := dsess.DSessFromSess(ctx.Session)
	dbData, ok := sess.GetDbData(ctx, dbName)
	if !ok {
		return cmdFailure, fmt.Errorf("Could not load database %s", dbName)
	}

	apr, err := cli.CreateFetchArgParser().Parse(args)
	if err != nil {
		return cmdFailure, err
	}

	remote, refSpecArgs, err := env.RemoteForFetchArgs(apr.Args, dbData.Rsr)
	if err != nil {
		return cmdFailure, err
	}

	validationErr := validateFetchArgs(apr, refSpecArgs)
	if validationErr != nil {
		return cmdFailure, validationErr
	}

	refSpecs, defaultRefSpec, err := env.ParseRefSpecs(refSpecArgs, dbData.Rsr, remote)
	if err != nil {
		return cmdFailure, err
	}

	if user, hasUser := apr.GetValue(cli.UserFlag); hasUser {
		remote = remote.WithParams(map[string]string{
			dbfactory.GRPCUsernameAuthParam: user,
		})
	}

	srcDB, err := sess.Provider().GetRemoteDB(ctx, dbData.Ddb.ValueReadWriter().Format(), remote)
	if err != nil {
		return 1, err
	}
	defer CloseRemoteDB(ctx, srcDB)

	err = srcDB.Rebase(ctx)
	if err != nil {
		return 1, fmt.Errorf("failed to read latest version of remote db: %w", err)
	}

	prune := apr.Contains(cli.PruneFlag)
	mode := ref.UpdateMode{Force: true, Prune: prune}
	pull.WithDiscardingStatsCh(func(statsCh chan pull.Stats) {
		err = actions.FetchRefSpecs(ctx, dbData, srcDB, refSpecs, defaultRefSpec, &remote, mode, statsCh)
	})
	if err != nil {
		return cmdFailure, fmt.Errorf("fetch failed: %w", err)
	}
	return cmdSuccess, nil
}

// CloseRemoteDB closes a remote database GetRemoteDB opened, which is the
// caller's job. For a git-backed remote it releases the caller's hold on the
// process's store for that remote: the engine's own hold keeps the store open,
// and the release that leaves it with no holds tears it down, deleting the
// instance's UUID-owned refs. A hold never released keeps the store, and those
// refs, until the process exits.
//
// A failure is logged rather than returned: by the time it runs the procedure's
// work has landed, and what a failed close leaves behind is an orphaned ref,
// not a wrong result.
func CloseRemoteDB(ctx *sql.Context, db *doltdb.DoltDB) {
	if err := db.Close(); err != nil {
		ctx.GetLogger().Warnf("closing remote database: %s", err.Error())
	}
}

// validateFetchArgs returns an error if the arguments provided aren't valid.
func validateFetchArgs(apr *argparser.ArgParseResults, refSpecArgs []string) error {
	if len(refSpecArgs) > 0 && apr.Contains(cli.PruneFlag) {
		// The current prune implementation assumes that we're processing branch specs, which
		return fmt.Errorf("--prune option cannot be provided with a ref spec")
	}

	return nil
}
