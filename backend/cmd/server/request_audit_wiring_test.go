package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// These assertions cover regressions that still build and serve /health:
// a nil handler dependency, an omitted optional router dependency, or a manager
// constructed by Wire but never started by the production entry point.
func TestRequestAuditGeneratedApplicationSharesManager(t *testing.T) {
	application := requestAuditFunction(t, "wire_gen.go", "initializeApplication")
	bindings := make(map[string]string)
	calls := make(map[string]*ast.CallExpr)
	var applicationAudit ast.Expr
	ast.Inspect(application.Body, func(node ast.Node) bool {
		switch node := node.(type) {
		case *ast.AssignStmt:
			if len(node.Rhs) != 1 || len(node.Lhs) == 0 {
				break
			}
			call, ok := node.Rhs[0].(*ast.CallExpr)
			name, named := node.Lhs[0].(*ast.Ident)
			if ok && named {
				bindings[requestAuditExpressionName(call.Fun)] = name.Name
			}
		case *ast.CallExpr:
			calls[requestAuditExpressionName(node.Fun)] = node
		case *ast.CompositeLit:
			if requestAuditExpressionName(node.Type) == "Application" {
				for _, element := range node.Elts {
					field, ok := element.(*ast.KeyValueExpr)
					if ok && requestAuditExpressionName(field.Key) == "RequestAudit" {
						applicationAudit = field.Value
					}
				}
			}
		}
		return true
	})

	manager := bindings["requestaudit.NewManager"]
	require.NotEmpty(t, manager, "Wire must construct the request audit manager")
	require.Equal(t, manager, requestAuditExpressionName(applicationAudit), "the started Application manager must be the wired manager")
	for _, consumer := range []string{"handler.ProvideAdminHandlers", "server.ProvideRouter", "provideCleanup"} {
		call := calls[consumer]
		require.NotNil(t, call, "missing production consumer %s", consumer)
		require.Contains(t, requestAuditArgumentNames(call), manager, "%s must receive the same manager", consumer)
	}
	adminArguments := requestAuditArgumentNames(calls["handler.ProvideAdminHandlers"])
	for _, constructor := range []string{"repository.NewRequestAuditFileRepository", "service.ProvideRequestAuditModelCatalogService"} {
		dependency := bindings[constructor]
		require.NotEmpty(t, dependency, "missing audit dependency %s", constructor)
		require.Contains(t, adminArguments, dependency, "admin audit endpoints must receive %s", constructor)
	}
}

func TestRequestAuditStartsBeforeServingRequests(t *testing.T) {
	main := requestAuditFunction(t, "main.go", "runMainServer")
	var start, serve token.Pos
	ast.Inspect(main.Body, func(node ast.Node) bool {
		if call, ok := node.(*ast.CallExpr); ok {
			switch requestAuditExpressionName(call.Fun) {
			case "app.RequestAudit.Start":
				start = call.Pos()
			case "app.Server.ListenAndServe":
				serve = call.Pos()
			}
		}
		return true
	})
	require.NotZero(t, start, "the production entry point must start app.RequestAudit")
	require.NotZero(t, serve, "expected production HTTP server startup")
	require.Less(t, start, serve, "start audit workers before accepting gateway traffic")
}

func requestAuditFunction(t *testing.T, path, name string) *ast.FuncDecl {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
	require.NoError(t, err)
	for _, declaration := range file.Decls {
		if function, ok := declaration.(*ast.FuncDecl); ok && function.Name.Name == name {
			return function
		}
	}
	t.Fatalf("function %s missing from %s", name, path)
	return nil
}

func requestAuditExpressionName(expression ast.Expr) string {
	switch expression := expression.(type) {
	case *ast.Ident:
		return expression.Name
	case *ast.SelectorExpr:
		return strings.TrimPrefix(requestAuditExpressionName(expression.X)+"."+expression.Sel.Name, ".")
	default:
		return ""
	}
}

func requestAuditArgumentNames(call *ast.CallExpr) []string {
	names := make([]string, 0, len(call.Args))
	for _, argument := range call.Args {
		names = append(names, requestAuditExpressionName(argument))
	}
	return names
}
