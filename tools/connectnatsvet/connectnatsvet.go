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
	"cmp"
	"errors"
	"go/ast"
	"go/token"
	"go/types"
	"slices"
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
		if !ok || lit.Body == nil || skips(pass, lit.Pos()) {
			return
		}
		// The diagnostic lands on the context parameter, not on the literal's
		// opening line, so the allow marker is looked up there too. A multi-line
		// handler otherwise ignores a directive placed on the reported line.
		pos, name, obj := contextParam(pass, lit)
		if !pos.IsValid() || allowed(pass, pos) {
			return
		}
		if name != nil && name.Name == "_" {
			pass.Reportf(pos, "handler discards its context; cancellation and deadlines cannot stop it")
			return
		}
		if obj != nil && identUsed(pass, lit.Body, obj) {
			return
		}
		pass.Reportf(pos, "handler ignores its context; cancellation and deadlines cannot stop it")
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
			switch s := inner.(type) {
			case *ast.AssignStmt:
				if len(s.Lhs) > 0 && len(s.Rhs) == 1 {
					reportUnclosedStream(pass, body, parents, closures, s.Lhs[0], s.Rhs[0])
				}
			case *ast.ValueSpec:
				// var stream, err = t.NewClientStream(...) binds the same
				// value as the := form. Looking only at assignments missed
				// every leak written as a declaration.
				if len(s.Names) > 0 && len(s.Values) == 1 {
					reportUnclosedStream(pass, body, parents, closures, s.Names[0], s.Values[0])
				}
			}
			return true
		})
	})
	return nil, nil
}

// reportUnclosedStream reports lhs when it binds a fresh ClientStream that the
// function neither closes nor hands to another owner.
func reportUnclosedStream(pass *analysis.Pass, body *ast.BlockStmt, parents map[ast.Node]ast.Node, closures map[*ast.Ident]bool, lhs ast.Expr, rhs ast.Expr) {
	call, ok := ast.Unparen(rhs).(*ast.CallExpr)
	if !ok || !returnsClientStream(pass, call) {
		return
	}
	id, ok := lhs.(*ast.Ident)
	if !ok || id.Name == "_" {
		return
	}
	obj := objectOf(pass, id)
	if obj == nil || allowed(pass, id.Pos()) || skips(pass, id.Pos()) {
		return
	}
	if streamIsReleased(pass, body, parents, closures, obj) {
		return
	}
	pass.Reportf(id.Pos(), "stream is never closed; Close releases its concurrency slot and route")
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
		if !deadlineLess(pass, defs, call.Args[0], call.Args[0].Pos(), 0) {
			return
		}
		if allowed(pass, call.Pos()) || skips(pass, call.Pos()) {
			return
		}
		pass.Reportf(call.Pos(), "call uses a context without a deadline; it can wait forever for a peer that never answers")
	})
	return nil, nil
}

// isRPCShape reports whether fn looks like a generated client method: a method
// on a type named *Client that takes a context and a *connect.Request.
//
// The signature alone is not evidence. A server handler and a local helper can
// take the same parameters, and reporting their Background argument would be a
// false positive, so the receiver is what separates a client method from them.
// Transport.NewClientStream keeps its own branch: it is the library's entry
// point and has no *connect.Request parameter.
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
	if sig.Recv() == nil || !strings.HasSuffix(receiverName(sig.Recv().Type()), "Client") {
		return false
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

// receiverName returns the bare type name of a method receiver, ignoring a
// pointer and any type arguments.
func receiverName(t types.Type) string {
	if ptr, ok := types.Unalias(t).(*types.Pointer); ok {
		t = ptr.Elem()
	}
	named, ok := types.Unalias(t).(*types.Named)
	if !ok || named.Obj() == nil {
		return ""
	}
	return named.Obj().Name()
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
// write that reaches at, so a later assignment, or an assignment in a sibling
// branch, is not mistaken for the value the call sees.
func deadlineLess(pass *analysis.Pass, defs map[types.Object][]contextDef, expr ast.Expr, at token.Pos, depth int) bool {
	if depth > 8 {
		return false
	}
	switch e := ast.Unparen(expr).(type) {
	case *ast.Ident:
		obj := pass.TypesInfo.Uses[e]
		if obj == nil {
			obj = pass.TypesInfo.Defs[e]
		}
		def, ok := resolveDef(defs[obj], at)
		if !ok {
			return false
		}
		// The write happens after its own right-hand side is evaluated, so the
		// expression is resolved against the statement's position.
		return deadlineLess(pass, defs, def.expr, def.pos, depth+1)
	case *ast.CallExpr:
		fn := calleeFunc(pass, e)
		if fn == nil || fn.Pkg() == nil || fn.Pkg().Path() != contextPkg {
			return false
		}
		switch fn.Name() {
		case "Background", "TODO":
			return true
		case "WithoutCancel":
			// WithoutCancel drops the deadline of whatever it wraps, so its
			// result never has one, however the parent was built.
			return true
		case "WithValue":
			return len(e.Args) > 0 && deadlineLess(pass, defs, e.Args[0], at, depth+1)
		}
	}
	return false
}

// contextDef is one write to a variable: the expression assigned to it, the
// statement that performs the write, and the innermost block containing it.
type contextDef struct {
	expr  ast.Expr
	pos   token.Pos
	block *ast.BlockStmt
}

// resolveDef returns the write that reaches a use at pos: the last write before
// pos whose block encloses it. A write in a sibling branch does not enclose the
// use, and a write after the use is never considered, so neither can change
// what the call sees.
func resolveDef(defs []contextDef, pos token.Pos) (contextDef, bool) {
	for i := len(defs) - 1; i >= 0; i-- {
		def := defs[i]
		if def.pos >= pos {
			continue
		}
		if def.block != nil && (pos < def.block.Pos() || pos > def.block.End()) {
			continue
		}
		return def, true
	}
	return contextDef{}, false
}

// definingExprs maps each variable to the writes that target it, in source
// order. A use is resolved against this list by position: a single "last
// assignment" cannot express reaching definitions, so a multi-value assignment,
// a self-referential one, and an assignment after the call each broke it.
func definingExprs(pass *analysis.Pass) map[types.Object][]contextDef {
	defs := make(map[types.Object][]contextDef)
	for _, file := range pass.Files {
		var stack []ast.Node
		ast.Inspect(file, func(n ast.Node) bool {
			if n == nil {
				stack = stack[:len(stack)-1]
				return false
			}
			stack = append(stack, n)
			block := enclosingBlock(stack)
			switch s := n.(type) {
			case *ast.AssignStmt:
				recordAssign(pass, defs, s, block)
			case *ast.ValueSpec:
				recordValueSpec(pass, defs, s, block)
			}
			return true
		})
	}
	for obj, list := range defs {
		slices.SortFunc(list, func(a, b contextDef) int {
			return cmp.Compare(a.pos, b.pos)
		})
		defs[obj] = list
	}
	return defs
}

// recordAssign records the writes an assignment performs.
func recordAssign(pass *analysis.Pass, defs map[types.Object][]contextDef, s *ast.AssignStmt, block *ast.BlockStmt) {
	for _, pair := range bindings(s.Lhs, s.Rhs) {
		recordWrite(pass, defs, pair[0], pair[1], s.Pos(), block)
	}
}

func recordValueSpec(pass *analysis.Pass, defs map[types.Object][]contextDef, s *ast.ValueSpec, block *ast.BlockStmt) {
	names := make([]ast.Expr, len(s.Names))
	for i, name := range s.Names {
		names[i] = name
	}
	for _, pair := range bindings(names, s.Values) {
		recordWrite(pass, defs, pair[0], pair[1], s.Pos(), block)
	}
}

// bindings pairs each bound name with the expression that supplies its value. A
// single right-hand side bound to several names is a multi-value call, so every
// name it binds comes from that expression; that is how
// ctx, cancel := WithTimeout(...) is written. Other arities pair up element by
// element, and a mismatch yields nothing.
func bindings(lhs, rhs []ast.Expr) [][2]ast.Expr {
	if len(lhs) == 0 || len(rhs) == 0 {
		return nil
	}
	if len(rhs) != 1 && len(lhs) != len(rhs) {
		return nil
	}
	pairs := make([][2]ast.Expr, len(lhs))
	for i, left := range lhs {
		if len(rhs) == 1 {
			pairs[i] = [2]ast.Expr{left, rhs[0]}
			continue
		}
		pairs[i] = [2]ast.Expr{left, rhs[i]}
	}
	return pairs
}

func recordWrite(pass *analysis.Pass, defs map[types.Object][]contextDef, lhs ast.Expr, expr ast.Expr, pos token.Pos, block *ast.BlockStmt) {
	id, ok := lhs.(*ast.Ident)
	if !ok || id.Name == "_" {
		return
	}
	obj := objectOf(pass, id)
	if obj == nil {
		return
	}
	defs[obj] = append(defs[obj], contextDef{expr: expr, pos: pos, block: block})
}

// enclosingBlock returns the innermost block on the traversal stack.
func enclosingBlock(stack []ast.Node) *ast.BlockStmt {
	for i := len(stack) - 1; i >= 0; i-- {
		if block, ok := stack[i].(*ast.BlockStmt); ok {
			return block
		}
	}
	return nil
}

// contextParam returns the position the handler rule reports for the context
// parameter of lit, the parameter's name when it has one, and the object that
// name defines. An unnamed parameter cannot be used, so it has no object and
// the rule still reports it.
func contextParam(pass *analysis.Pass, lit *ast.FuncLit) (token.Pos, *ast.Ident, types.Object) {
	if lit.Type == nil || lit.Type.Params == nil {
		return token.NoPos, nil, nil
	}
	for _, field := range lit.Type.Params.List {
		if !isNamed(pass.TypesInfo.TypeOf(field.Type), contextPkg, "Context") {
			continue
		}
		if len(field.Names) == 0 {
			return field.Type.Pos(), nil, nil
		}
		name := field.Names[0]
		return name.Pos(), name, pass.TypesInfo.Defs[name]
	}
	return token.NoPos, nil, nil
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
		case *ast.AssignStmt:
			// The left side overwrites the handle; the stream it held is still
			// this function's to close. Only a right-hand use hands ownership
			// over. Treating `stream = nil` as a release hid the leak it
			// creates.
			if !identInExprs(parent.Lhs, id) {
				released = true
			}
		case *ast.ValueSpec:
			// A name in a declaration is a definition, so a use here is on the
			// right side: the handle is copied out.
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

// identInExprs reports whether id is one of exprs. The traversal gives an
// identifier that is a direct child of an AssignStmt, so a match means it is an
// assignment target rather than a value read.
func identInExprs(exprs []ast.Expr, id *ast.Ident) bool {
	for _, expr := range exprs {
		if expr == id {
			return true
		}
	}
	return false
}

// allowed reports whether pos carries the allow marker on its line. The file
// name must match too: a directive in another file that happens to sit on the
// same line number must not silence this one.
func allowed(pass *analysis.Pass, pos token.Pos) bool {
	target := pass.Fset.Position(pos)
	for _, file := range pass.Files {
		for _, group := range file.Comments {
			end := pass.Fset.Position(group.End())
			if end.Filename != target.Filename || end.Line != target.Line {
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
