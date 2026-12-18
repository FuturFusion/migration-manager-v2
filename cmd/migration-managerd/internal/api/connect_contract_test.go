package api

import (
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// connectSite is a Connect call of this package: the function that holds it and the name of the connected value.
type connectSite struct {
	fn   string
	recv string
}

// These constants describe how each site releases or transfers its connection.
const (
	releaseDeferred  = "a deferred disconnectSource after the connection guard"
	releaseInLoop    = "a disconnectSource in the same loop iteration"
	releaseCollected = "an append to connected, released by a deferred loop of the function"
	releaseOwnDefer  = "a deferred function that calls Disconnect"
	releaseOwned     = "a hand-over to reader.client"
	notVMwareSource  = "not a VMware source"
)

// TestSourceConnectionsAreReleased checks every Connect call of the package. A VMware source that is connected must be
// released, or vCenter keeps its session until the idle timeout, or for ever while the keepalive succeeds. A new Connect
// call fails this test until it is classified below.
func TestSourceConnectionsAreReleased(t *testing.T) {
	sites := map[connectSite]string{
		{"instanceDumpPost", "s"}:                   releaseDeferred,
		{"withSource", "is"}:                        releaseDeferred,
		{"instanceMonitoringGet", "client"}:         notVMwareSource,
		{"cleanupCanceled", "it"}:                   notVMwareSource,
		{"fetchNSXSourceProperties", "nsxSource"}:   notVMwareSource,
		{"sourceDumpPost", "s"}:                     releaseDeferred,
		{"sourcePowerState", "s"}:                   releaseDeferred,
		{"withRecoverySource", "s"}:                 releaseDeferred,
		{"querySourcePrivileges", "is"}:             releaseOwnDefer,
		{"readSourceHostsFrom", "client"}:           releaseOwned,
		{"syncOneSource", "vmwareSrc"}:              releaseDeferred,
		{"fetchNSXSourceData", "s"}:                 notVMwareSource,
		{"fetchVMWareSourceData", "s"}:              releaseDeferred,
		{"collectVROpsMonitoring", "client"}:        notVMwareSource,
		{"reassessBlockedInstances", "is"}:          releaseInLoop,
		{"fetchTargetDetails", "it"}:                notVMwareSource,
		{"ensureISOImagesExistInStoragePool", "it"}: notVMwareSource,
		{"createTargetVM", "it"}:                    notVMwareSource,
		{"resetQueueEntry", "is"}:                   releaseDeferred,
		{"resetQueueEntry", "it"}:                   notVMwareSource,
		{"finalSourceAndTargetChecks", "s"}:         releaseCollected,
		{"inspectRenamedTarget", "it"}:              notVMwareSource,
		{"configureMigratedInstances", "is"}:        releaseDeferred,
		{"configureMigratedInstances", "it"}:        notVMwareSource,
		{"cleanupStrandedCreation", "it"}:           notVMwareSource,
		{"workerVM", "it"}:                          notVMwareSource,
		{"readTargetPoolSpaces", "it"}:              notVMwareSource,
		{"readTargetMemory", "it"}:                  notVMwareSource,
	}

	// Sites with more than one Connect of the same value in the same function.
	counts := map[connectSite]int{
		{"createTargetVM", "it"}: 2,
	}

	entries, err := os.ReadDir(".")
	require.NoError(t, err)

	found := map[connectSite]int{}
	fset := token.NewFileSet()
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}

		file, err := parser.ParseFile(fset, name, nil, 0)
		require.NoError(t, err)

		var stack []ast.Node
		ast.Inspect(file, func(n ast.Node) bool {
			if n == nil {
				stack = stack[:len(stack)-1]
				return true
			}

			stack = append(stack, n)
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}

			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok || sel.Sel.Name != "Connect" {
				return true
			}

			where := fset.Position(call.Pos()).String()
			var fn *ast.FuncDecl
			for _, parent := range stack {
				decl, isDecl := parent.(*ast.FuncDecl)
				if isDecl {
					fn = decl
				}
			}

			if fn == nil {
				t.Errorf("%s: Connect outside a function declaration", where)
				return true
			}

			recv, ok := sel.X.(*ast.Ident)
			if !ok {
				t.Errorf("%s: Connect on an expression that this test cannot classify", where)
				return true
			}

			site := connectSite{fn: fn.Name.Name, recv: recv.Name}
			kind, ok := sites[site]
			if !ok {
				t.Errorf("%s: new Connect of %q in %s: classify how its connection is released", where, recv.Name, fn.Name.Name)
				return true
			}

			found[site]++
			vmware := assignedFromNewVMSource(fn, recv.Name)
			if kind == notVMwareSource {
				if vmware {
					t.Errorf("%s: %q comes from source.NewVMSource but is classified as %q", where, recv.Name, kind)
				}

				return true
			}

			if !vmware {
				t.Errorf("%s: %q is classified as a VMware source but does not come from source.NewVMSource", where, recv.Name)
			}

			if !released(file, fn, stack, recv.Name, kind) {
				t.Errorf("%s: %q in %s is not released by %s", where, recv.Name, fn.Name.Name, kind)
			}

			return true
		})
	}

	for site := range sites {
		want := counts[site]
		if want == 0 {
			want = 1
		}

		if found[site] != want {
			t.Errorf("%d Connect calls of %q in %s, want %d: classify the new site or remove the stale entry", found[site], site.recv, site.fn, want)
		}
	}
}

// assignedFromNewVMSource reports whether the function assigns name from a call of source.NewVMSource.
func assignedFromNewVMSource(fn *ast.FuncDecl, name string) bool {
	result := false
	ast.Inspect(fn, func(n ast.Node) bool {
		var lhs []ast.Expr
		var rhs []ast.Expr
		switch stmt := n.(type) {
		case *ast.AssignStmt:
			lhs, rhs = stmt.Lhs, stmt.Rhs
		case *ast.ValueSpec:
			for _, ident := range stmt.Names {
				lhs = append(lhs, ident)
			}

			rhs = stmt.Values
		default:
			return true
		}

		if len(rhs) != 1 || len(lhs) == 0 {
			return true
		}

		ident, ok := lhs[0].(*ast.Ident)
		if ok && ident.Name == name && isCall(rhs[0], "source", "NewVMSource") {
			result = true
		}

		return true
	})

	return result
}

// isCall reports whether expr is a call of pkg.name, or of name when pkg is empty.
func isCall(expr ast.Expr, pkg string, name string) bool {
	call, ok := expr.(*ast.CallExpr)
	if !ok {
		return false
	}

	switch fun := call.Fun.(type) {
	case *ast.Ident:
		return pkg == "" && fun.Name == name
	case *ast.SelectorExpr:
		x, ok := fun.X.(*ast.Ident)
		return ok && x.Name == pkg && fun.Sel.Name == name
	}

	return false
}

// releasesArg reports whether expr is a call of disconnectSource with name as its source.
func releasesArg(expr ast.Expr, name string) bool {
	if !isCall(expr, "", "disconnectSource") {
		return false
	}

	call, ok := expr.(*ast.CallExpr)
	if !ok || len(call.Args) != 3 {
		return false
	}

	arg, ok := call.Args[1].(*ast.Ident)
	return ok && arg.Name == name
}

// exits reports whether stmt can leave the block: a return, a break, a continue or a goto outside a function literal.
func exits(stmt ast.Stmt) bool {
	result := false
	ast.Inspect(stmt, func(n ast.Node) bool {
		switch n.(type) {
		case *ast.FuncLit:
			return false
		case *ast.ReturnStmt, *ast.BranchStmt:
			result = true
		}

		return true
	})

	return result
}

// afterGuard returns the statements of the block that follow the error guard of the Connect statement.
func afterGuard(stack []ast.Node) []ast.Stmt {
	for i := len(stack) - 1; i >= 0; i-- {
		block, ok := stack[i].(*ast.BlockStmt)
		if !ok || i+1 >= len(stack) {
			continue
		}

		for j, stmt := range block.List {
			if stmt != stack[i+1] {
				continue
			}

			if j+1 >= len(block.List) {
				return nil
			}

			// The guard handles only the failed Connect: if err != nil { ... }.
			guard, isGuard := block.List[j+1].(*ast.IfStmt)
			if !isGuard || guard.Init != nil || guard.Else != nil || types.ExprString(guard.Cond) != "err != nil" {
				return nil
			}

			return block.List[j+2:]
		}

		return nil
	}

	return nil
}

// firstSibling returns the first statement after the guard that matches, if no statement before it can leave the
// block.
func firstSibling(stack []ast.Node, match func(ast.Stmt) bool) ast.Stmt {
	for _, stmt := range afterGuard(stack) {
		if match(stmt) {
			return stmt
		}

		if exits(stmt) {
			return nil
		}
	}

	return nil
}

// inLoop reports whether a loop holds the Connect inside its innermost function.
func inLoop(stack []ast.Node) (ast.Node, bool) {
	for i := len(stack) - 1; i >= 0; i-- {
		switch n := stack[i].(type) {
		case *ast.FuncLit, *ast.FuncDecl:
			return nil, false
		case *ast.ForStmt, *ast.RangeStmt:
			return n, true
		}
	}

	return nil, false
}

// released reports whether the Connect call at the end of stack is released as kind requires.
func released(file *ast.File, fn *ast.FuncDecl, stack []ast.Node, name string, kind string) bool {
	switch kind {
	case releaseDeferred:
		return firstSibling(stack, func(stmt ast.Stmt) bool {
			d, ok := stmt.(*ast.DeferStmt)
			return ok && releasesArg(d.Call, name)
		}) != nil

	case releaseInLoop:
		_, ok := inLoop(stack)
		return ok && firstSibling(stack, func(stmt ast.Stmt) bool {
			e, isExpr := stmt.(*ast.ExprStmt)
			return isExpr && releasesArg(e.X, name)
		}) != nil

	case releaseCollected:
		loop, ok := inLoop(stack)
		if !ok {
			return false
		}

		appended := firstSibling(stack, func(stmt ast.Stmt) bool {
			assign, isAssign := stmt.(*ast.AssignStmt)
			if !isAssign || assign.Tok != token.ASSIGN || len(assign.Lhs) != 1 || len(assign.Rhs) != 1 || types.ExprString(assign.Lhs[0]) != "connected" {
				return false
			}

			return types.ExprString(assign.Rhs[0]) == "append(connected, "+name+")"
		}) != nil

		// A deferred loop of the function, registered before the loop that connects, releases every collected source.
		for _, stmt := range fn.Body.List {
			d, isDefer := stmt.(*ast.DeferStmt)
			if !isDefer || d.Pos() > loop.Pos() {
				continue
			}

			// A function literal without parameters, so that it reads the variable and not a copy made at the defer.
			lit, isLit := d.Call.Fun.(*ast.FuncLit)
			if !isLit || len(lit.Type.Params.List) != 0 {
				continue
			}

			for _, inner := range lit.Body.List {
				rng, isRange := inner.(*ast.RangeStmt)
				if !isRange || types.ExprString(rng.X) != "connected" || rng.Value == nil {
					continue
				}

				// Every collected source is released: nothing in the loop body may leave it early.
				releases := false
				for _, s := range rng.Body.List {
					if exits(s) {
						return false
					}

					e, isExpr := s.(*ast.ExprStmt)
					if isExpr && releasesArg(e.X, types.ExprString(rng.Value)) {
						releases = true
					}
				}

				if releases {
					return appended
				}
			}
		}

		return false

	case releaseOwnDefer:
		return firstSibling(stack, func(stmt ast.Stmt) bool {
			d, ok := stmt.(*ast.DeferStmt)
			if !ok {
				return false
			}

			lit, isLit := d.Call.Fun.(*ast.FuncLit)
			if !isLit {
				return false
			}

			calls := false
			ast.Inspect(lit.Body, func(n ast.Node) bool {
				call, isCallExpr := n.(*ast.CallExpr)
				if isCallExpr && types.ExprString(call.Fun) == name+".Disconnect" {
					calls = true
				}

				return true
			})

			return calls
		}) != nil

	case releaseOwned:
		handedOver := firstSibling(stack, func(stmt ast.Stmt) bool {
			assign, ok := stmt.(*ast.AssignStmt)
			return ok && len(assign.Lhs) == 1 && len(assign.Rhs) == 1 &&
				types.ExprString(assign.Lhs[0]) == "reader.client" && types.ExprString(assign.Rhs[0]) == name
		}) != nil

		// The reader releases its client.
		disconnects := false
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if ok && types.ExprString(call.Fun) == "reader.client.Disconnect" {
				disconnects = true
			}

			return true
		})

		return handedOver && disconnects
	}

	return false
}
