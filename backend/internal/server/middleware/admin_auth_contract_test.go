package middleware

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAdminAuthStoresSharedAuditAuthMethodConstants(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "admin_auth.go", nil, 0)
	require.NoError(t, err)

	found := make(map[string]bool)
	ast.Inspect(file, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok || len(call.Args) != 2 {
			return true
		}
		method, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || method.Sel.Name != "Set" {
			return true
		}
		key, ok := call.Args[0].(*ast.BasicLit)
		if !ok || key.Kind != token.STRING {
			return true
		}
		keyValue, err := strconv.Unquote(key.Value)
		if err != nil || keyValue != "auth_method" {
			return true
		}
		value, ok := call.Args[1].(*ast.SelectorExpr)
		if !ok {
			return true
		}
		pkg, ok := value.X.(*ast.Ident)
		if ok && pkg.Name == "service" {
			found[value.Sel.Name] = true
		}
		return true
	})

	require.True(t, found["AuditAuthMethodAdminAPIKey"], "admin API key auth must use the shared audit auth method constant")
	require.True(t, found["AuditAuthMethodJWT"], "JWT auth must use the shared audit auth method constant")
}
