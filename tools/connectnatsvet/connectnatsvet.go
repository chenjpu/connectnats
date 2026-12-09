// Copyright 2026 chenjpu
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package connectnatsvet holds the checks that this module cannot express at
// runtime: a stream that is never closed, a unary call that cannot time out,
// and a handler that ignores its context.
//
// The checks are deliberately conservative. A false positive makes people turn
// the analyzer off, so every rule reports only shapes it can prove: a stream
// variable that is neither closed nor allowed to escape, a context built from
// Background/TODO with no deadline added, and a handler literal that never
// mentions its context parameter. Run them with
//
//	go vet -vettool=$(which connectnats-vet) ./...
//
// A line carrying //connectnats:allow suppresses the diagnostics reported on
// that line.
package connectnatsvet

import (
	"errors"
	"go/ast"
	"go/token"
	"go/types"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// Package paths the rules recognize.
const (
	connectPkg     = "connectrpc.com/connect/v2"
	connectnatsPkg = "github.com/chenjpu/connectnats"
	contextPkg     = "context"
)

// allowComment is the marker that silences a diagnostic on its own line.
const allowComment = "connectnats:allow"

// Analyzers lists every check in this package, in the order the command
// registers them.
var Analyzers = []*analysis.Analyzer{
	HandlerContext,
	StreamClose,
	UnaryContext,
}

// HandlerContext reports a handler registered with connect that never uses its
// context. Such a handler keeps running after the caller cancels or its
// deadline passes, because nothing in the body can observe either.
var HandlerContext = &analysis.Analyzer{
	Name:     "connectnatshandlerctx",
	Doc:      "report connect handlers that ignore their context",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      runHandlerContext,
}

// StreamClose reports a client stream that is created in a function and never
// closed there. The stream keeps a concurrency slot and a route until the
// transport closes, which is invisible until calls start failing with
// ResourceExhausted.
var StreamClose = &analysis.Analyzer{
	Name:     "connectnatsstreamclose",
	Doc:      "report client streams that are never closed",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      runStreamClose,
}

// UnaryContext reports a call whose context cannot time out. Both forms of
// call are covered: a unary RPC (generated or direct) and a framed stream
// opened on a Transport.
var UnaryContext = &analysis.Analyzer{
	Name:     "connectnatsunaryctx",
	Doc:      "report connectnats calls whose context has no deadline",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      runUnaryContext,
}

// handlerConstructors are the connect functions that take a handler.
var handlerConstructors = map[string]bool{
	"NewUnaryHandler":        true,
	"NewServerStreamHandler": true,
	"NewClientStreamHandler": true,
	"NewBidiStreamHandler":   true,
}

// inspectorOf returns the inspector the rules share. A rule runs only with the
// inspect prerequisite, so a missing result is a wiring bug rather than a
// finding about the code under analysis.
func inspectorOf(pass *analysis.Pass) (*inspector.Inspector, error) {
	insp, ok := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	if !ok {
		return nil, errors.New("connectnatsvet: inspect analyzer result is missing")
	}
	return insp, nil
}

func runHandlerContext(pass *analysis.Pass) (any, error) {
	insp, err := inspectorOf(pass)
	if err != nil {
		return nil, err
	}
	insp.Preorder([]ast.Node{(*ast.CallExpr)(nil)}, func(n ast.Node) {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return
		}
		fn := calleeFunc(pass, call)
		if fn == nil || fn.Pkg() == nil || fn.Pkg().Path() != connectPkg || !handlerConstructors[fn.Name()] {
			return
		}
		if len(call.Args) < 2 {
			return
		}
		lit, ok := ast.Unparen(call.Args[1]).(*ast.FuncLit)
		if !ok || lit.Body == nil || allowed(pass, lit.Pos()) || skips(pass, lit.Pos()) {
			return
		}
		name, obj := contextParam(pass, lit)
		if name == nil {
			return
		}
		if name.Name == "_" {
			pass.Reportf(name.Pos(), "handler discards its context; cancellation and deadlines cannot stop it")
			return
		}
		if obj != nil && identUsed(pass, lit.Body, obj) {
			return
		}
		pass.Reportf(name.Pos(), "handler ignores its context; cancellation and deadlines cannot stop it")
	})
	return nil, nil
}

func runStreamClose(pass *analysis.Pass) (any, error) {
	insp, err := inspectorOf(pass)
	if err != nil {
		return nil, err
	}
	insp.Preorder([]ast.Node{(*ast.FuncDecl)(nil), (*ast.FuncLit)(nil)}, func(n ast.Node) {
		var body *ast.BlockStmt
		switch f := n.(type) {
		case *ast.FuncDecl:
			body = f.Body
		case *ast.FuncLit:
			body = f.Body
		}
		if body == nil {
			return
		}
		parents := parentMap(body)
		closures := closureIdents(body)
		ast.Inspect(body, func(inner ast.Node) bool {
			assign, ok := inner.(*ast.AssignStmt)
			if !ok || len(assign.Lhs) == 0 || len(assign.Rhs) != 1 {
				return true
			}
			call, ok := ast.Unparen(assign.Rhs[0]).(*ast.CallExpr)
			if !ok || !returnsClientStream(pass, call) {
				return true
			}
			lhs, ok := assign.Lhs[0].(*ast.Ident)
			if !ok || lhs.Name == "_" {
				return true
			}
			obj := objectOf(pass, lhs)
			if obj == nil || allowed(pass, lhs.Pos()) || skips(pass, lhs.Pos()) {
				return true
			}
			if streamIsReleased(pass, body, parents, closures, obj) {
				return true
			}
			pass.Reportf(lhs.Pos(), "stream is never closed; Close releases its concurrency slot and route")
			return true
		})
	})
	return nil, nil
}

func runUnaryContext(pass *analysis.Pass) (any, error) {
	defs := definingExprs(pass)
	insp, err := inspectorOf(pass)
	if err != nil {
		return nil, err
	}
	insp.Preorder([]ast.Node{(*ast.CallExpr)(nil)}, func(n ast.Node) {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return
		}
		if len(call.Args) == 0 {
			return
		}
		fn := calleeFunc(pass, call)
		if fn == nil || !isRPCShape(fn) {
			return
		}
		if !deadlineLess(pass, defs, call.Args[0], 0) {
			return
		}
		if allowed(pass, call.Pos()) || skips(pass, call.Pos()) {
			return
		}
		pass.Reportf(call.Pos(), "call uses a context without a deadline; it can wait forever for a peer that never answers")
	})
	return nil, nil
}

// isRPCShape reports whether fn takes a context and then either a connect
// request (every unary RPC method, generated or direct) or nothing this rule
// needs to inspect (Transport.NewClientStream).
func isRPCShape(fn *types.Func) bool {
	sig, ok := fn.Type().(*types.Signature)
	if !ok || sig.Params().Len() < 1 {
		return false
	}
	if !isNamed(sig.Params().At(0).Type(), contextPkg, "Context") {
		return false
	}
	if fn.Pkg() != nil && fn.Pkg().Path() == connectnatsPkg && fn.Name() == "NewClientStream" {
		return true
	}
	if sig.Params().Len() < 2 {
		return false
	}
	param := sig.Params().At(1).Type()
	if ptr, ok := types.Unalias(param).(*types.Pointer); ok {
		param = ptr.Elem()
	}
	return isNamed(param, connectPkg, "Request")
}

// returnsClientStream reports whether the first result of call is
// connect.ClientStream.
func returnsClientStream(pass *analysis.Pass, call *ast.CallExpr) bool {
	tuple, ok := pass.TypesInfo.TypeOf(call).(*types.Tuple)
	if !ok || tuple.Len() == 0 {
		return false
	}
	return isNamed(tuple.At(0).Type(), connectPkg, "ClientStream")
}

// deadlineLess reports whether expr is a context rooted at Background or TODO
// with no deadline added on the way. A local variable is followed back to the
// expression that defined it, a few hops at most.
func deadlineLess(pass *analysis.Pass, defs map[types.Object]ast.Expr, expr ast.Expr, depth int) bool {
	if depth > 4 {
		return false
	}
	switch e := ast.Unparen(expr).(type) {
	case *ast.Ident:
		obj := pass.TypesInfo.Uses[e]
		if obj == nil {
			obj = pass.TypesInfo.Defs[e]
		}
		def, ok := defs[obj]
		if !ok {
			return false
		}
		return deadlineLess(pass, defs, def, depth+1)
	case *ast.CallExpr:
		fn := calleeFunc(pass, e)
		if fn == nil || fn.Pkg() == nil || fn.Pkg().Path() != contextPkg {
			return false
		}
		switch fn.Name() {
		case "Background", "TODO":
			return true
		case "WithValue", "WithoutCancel":
			return len(e.Args) > 0 && deadlineLess(pass, defs, e.Args[0], depth+1)
		}
	}
	return false
}

// definingExprs maps each variable to the expression that defined it.
func definingExprs(pass *analysis.Pass) map[types.Object]ast.Expr {
	defs := make(map[types.Object]ast.Expr)
	for _, file := range pass.Files {
		ast.Inspect(file, func(n ast.Node) bool {
			switch s := n.(type) {
			case *ast.AssignStmt:
				if len(s.Lhs) != len(s.Rhs) {
					return true
				}
				for i, lhs := range s.Lhs {
					id, ok := lhs.(*ast.Ident)
					if !ok {
						continue
					}
					if obj := objectOf(pass, id); obj != nil {
						defs[obj] = s.Rhs[i]
					}
				}
			case *ast.ValueSpec:
				if len(s.Names) != len(s.Values) {
					return true
				}
				for i, name := range s.Names {
					if obj := pass.TypesInfo.Defs[name]; obj != nil {
						defs[obj] = s.Values[i]
					}
				}
			}
			return true
		})
	}
	return defs
}

// contextParam returns the name of the context parameter of lit and the object
// it defines. A named "_" parameter has no object.
func contextParam(pass *analysis.Pass, lit *ast.FuncLit) (*ast.Ident, types.Object) {
	if lit.Type == nil || lit.Type.Params == nil {
		return nil, nil
	}
	for _, field := range lit.Type.Params.List {
		if !isNamed(pass.TypesInfo.TypeOf(field.Type), contextPkg, "Context") || len(field.Names) == 0 {
			continue
		}
		name := field.Names[0]
		return name, pass.TypesInfo.Defs[name]
	}
	return nil, nil
}

// identUsed reports whether obj appears anywhere in body.
func identUsed(pass *analysis.Pass, body *ast.BlockStmt, obj types.Object) bool {
	used := false
	ast.Inspect(body, func(n ast.Node) bool {
		if used {
			return false
		}
		if id, ok := n.(*ast.Ident); ok && pass.TypesInfo.Uses[id] == obj {
			used = true
			return false
		}
		return true
	})
	return used
}

// streamIsReleased reports whether obj is closed, or handed to code this rule
// cannot follow. Anything it cannot prove is treated as released, which is what
// keeps the rule free of false positives.
func streamIsReleased(pass *analysis.Pass, body *ast.BlockStmt, parents map[ast.Node]ast.Node, closures map[*ast.Ident]bool, obj types.Object) bool {
	released := false
	ast.Inspect(body, func(n ast.Node) bool {
		if released {
			return false
		}
		id, ok := n.(*ast.Ident)
		if !ok || pass.TypesInfo.Uses[id] != obj {
			return true
		}
		if closures[id] {
			released = true
			return false
		}
		switch parent := parents[id].(type) {
		case *ast.SelectorExpr:
			// A method call on the stream. Close releases it; any other method
			// (Send, Receive) keeps it in this function's hands.
			if parent.Sel != nil && parent.Sel.Name == "Close" {
				released = true
			}
		case *ast.CallExpr, *ast.ReturnStmt, *ast.CompositeLit, *ast.KeyValueExpr, *ast.SendStmt:
			// Passed to another call, returned, or stored: ownership leaves this
			// function, so the rule stops here.
			released = true
		case *ast.AssignStmt, *ast.ValueSpec:
			// Copied into another variable, which may be closed elsewhere.
			released = true
		case *ast.UnaryExpr:
			// &stream: the address escapes.
			released = true
		}
		return true
	})
	return released
}

// parentMap records the parent of every node under root.
func parentMap(root ast.Node) map[ast.Node]ast.Node {
	parents := make(map[ast.Node]ast.Node)
	var stack []ast.Node
	ast.Inspect(root, func(n ast.Node) bool {
		if n == nil {
			stack = stack[:len(stack)-1]
			return false
		}
		if len(stack) > 0 {
			parents[n] = stack[len(stack)-1]
		}
		stack = append(stack, n)
		return true
	})
	return parents
}

// closureIdents returns the identifiers that appear inside a function literal
// nested in body, including body itself when it is a literal body.
func closureIdents(body *ast.BlockStmt) map[*ast.Ident]bool {
	inside := make(map[*ast.Ident]bool)
	ast.Inspect(body, func(n ast.Node) bool {
		lit, ok := n.(*ast.FuncLit)
		if !ok {
			return true
		}
		ast.Inspect(lit.Body, func(inner ast.Node) bool {
			if id, ok := inner.(*ast.Ident); ok {
				inside[id] = true
			}
			return true
		})
		return true
	})
	return inside
}

// objectOf returns the object a definition or use of id refers to.
func objectOf(pass *analysis.Pass, id *ast.Ident) types.Object {
	if obj := pass.TypesInfo.Defs[id]; obj != nil {
		return obj
	}
	return pass.TypesInfo.Uses[id]
}

// calleeFunc returns the function a call refers to, unwrapping parentheses and
// generic instantiation.
func calleeFunc(pass *analysis.Pass, call *ast.CallExpr) *types.Func {
	fun := ast.Unparen(call.Fun)
	switch f := fun.(type) {
	case *ast.IndexExpr:
		fun = ast.Unparen(f.X)
	case *ast.IndexListExpr:
		fun = ast.Unparen(f.X)
	}
	switch f := fun.(type) {
	case *ast.Ident:
		fn, _ := pass.TypesInfo.Uses[f].(*types.Func)
		return fn
	case *ast.SelectorExpr:
		fn, _ := pass.TypesInfo.Uses[f.Sel].(*types.Func)
		return fn
	}
	return nil
}

// isNamed reports whether t is the named type pkg.name, ignoring aliases.
func isNamed(t types.Type, pkg, name string) bool {
	named, ok := types.Unalias(t).(*types.Named)
	if !ok || named.Obj() == nil || named.Obj().Pkg() == nil {
		return false
	}
	return named.Obj().Pkg().Path() == pkg && named.Obj().Name() == name
}

// allowed reports whether pos carries the allow marker on its line.
func allowed(pass *analysis.Pass, pos token.Pos) bool {
	line := pass.Fset.Position(pos).Line
	for _, file := range pass.Files {
		for _, group := range file.Comments {
			if pass.Fset.Position(group.End()).Line != line {
				continue
			}
			for _, comment := range group.List {
				if strings.Contains(comment.Text, allowComment) {
					return true
				}
			}
		}
	}
	return false
}

// skips reports whether pos is in a test file. These rules describe production
// code: a test bounds its own run with -timeout, and a leaked test stream is
// caught at runtime by StreamTracker instead.
func skips(pass *analysis.Pass, pos token.Pos) bool {
	return strings.HasSuffix(pass.Fset.Position(pos).Filename, "_test.go")
}
