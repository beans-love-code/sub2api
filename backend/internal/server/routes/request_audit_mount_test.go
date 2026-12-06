package routes

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRequestAuditMiddlewareIsMountedOnEveryTextGenerationRouteGroup(t *testing.T) {
	body, err := os.ReadFile("gateway.go")
	require.NoError(t, err)
	source := string(body)

	standard := requestAuditRouteGroupSource(t, source, `gateway := r.Group("/v1")`, "gateway")
	standardAuth := strings.Index(standard, "gateway.Use(gin.HandlerFunc(apiKeyAuth))")
	standardAudit := strings.Index(standard, "gateway.Use(auditMiddleware)")
	require.NotEqual(t, -1, standardAuth)
	require.NotEqual(t, -1, standardAudit)
	require.Less(t, standardAuth, standardAudit)

	root := requestAuditRouteClosureSource(t, source, "rootRoute")
	rootAuth := strings.Index(root, "gin.HandlerFunc(apiKeyAuth)")
	rootAudit := strings.Index(root, "handlers = append(handlers, auditMiddleware)")
	rootAdmission := strings.Index(root, "handlers = append(handlers, groupModelAllowlist")
	rootRegistration := strings.Index(root, "r.Handle(method, path, handlers...)")
	for _, position := range []int{rootAuth, rootAudit, rootAdmission, rootRegistration} {
		require.NotEqual(t, -1, position)
	}
	require.Less(t, rootAuth, rootAudit)
	require.Less(t, rootAudit, rootAdmission)
	require.Less(t, rootAdmission, rootRegistration)
	for _, check := range []string{
		`rootRoute(http.MethodPost, "/responses",`,
		`rootRoute(http.MethodPost, "/responses/*subpath",`,
		`rootRoute(http.MethodPost, "/chat/completions",`,
		"codexHandlers = append(codexHandlers, auditMiddleware)",
	} {
		require.Contains(t, source, check)
	}

	antigravity := requestAuditRouteGroupSource(t, source, `antigravityV1 := r.Group("/antigravity/v1")`, "antigravityV1")
	antigravityAuth := strings.Index(antigravity, "antigravityV1.Use(gin.HandlerFunc(apiKeyAuth))")
	antigravityAudit := strings.Index(antigravity, "antigravityV1.Use(auditMiddleware)")
	require.NotEqual(t, -1, antigravityAuth)
	require.NotEqual(t, -1, antigravityAudit)
	require.Less(t, antigravityAuth, antigravityAudit)
}

func TestRequestAuditReceiverRouteIsMountedOutsideAdminRoutes(t *testing.T) {
	body, err := os.ReadFile("../router.go")
	require.NoError(t, err)
	source := string(body)

	guard := strings.Index(source, "if len(requestAudit) > 0 && requestAudit[0] != nil")
	require.NotEqual(t, -1, guard)
	receiver := strings.Index(source[guard:], "if receiver := requestAudit[0].AuditReceiver(); receiver != nil")
	require.NotEqual(t, -1, receiver)
	receiver += guard
	mount := strings.Index(source[receiver:], `r.Any("/internal/request-audit/*path", gin.WrapH(receiver))`)
	require.NotEqual(t, -1, mount)
	mount += receiver
	common := strings.Index(source[mount:], "routes.RegisterCommonRoutes(r)")
	require.NotEqual(t, -1, common)
	common += mount
	require.Less(t, mount, common)
}

func TestRequestAuditMiddlewareIsMountedAfterGeminiAuthentication(t *testing.T) {
	body, err := os.ReadFile("gateway.go")
	require.NoError(t, err)

	source := string(body)
	for _, tc := range []struct {
		name       string
		groupStart string
		variable   string
	}{
		{name: "standard", groupStart: `gemini := r.Group("/v1beta")`, variable: "gemini"},
		{name: "antigravity", groupStart: `antigravityV1Beta := r.Group("/antigravity/v1beta")`, variable: "antigravityV1Beta"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			group := requestAuditRouteGroupSource(t, source, tc.groupStart, tc.variable)
			auth := strings.Index(group, tc.variable+".Use(middleware.APIKeyAuthWithSubscriptionGoogle")
			audit := strings.Index(group, tc.variable+".Use(auditMiddleware)")
			requireGroup := strings.Index(group, tc.variable+".Use(requireGroupGoogle)")
			require.NotEqual(t, -1, auth)
			require.NotEqual(t, -1, audit)
			require.NotEqual(t, -1, requireGroup)
			require.Less(t, auth, audit)
			require.Less(t, audit, requireGroup)
		})
	}
}

func TestRequestAuditRouteGroupSourceStopsBeforeFirstPostRoute(t *testing.T) {
	source := `gemini := r.Group("/v1beta")
gemini.Use(auth)
gemini.POST("/models/*modelAction", handler)
antigravityV1Beta := r.Group("/antigravity/v1beta")
antigravityV1Beta.Use(auditMiddleware)
antigravityV1Beta.POST("/models/*modelAction", handler)`

	group := requestAuditRouteGroupSource(t, source, `gemini := r.Group("/v1beta")`, "gemini")
	require.NotContains(t, group, "auditMiddleware")
}

func requestAuditRouteGroupSource(t *testing.T, source, groupStart, variable string) string {
	t.Helper()
	start := strings.Index(source, groupStart)
	require.NotEqual(t, -1, start)
	group := source[start:]
	end := strings.Index(group, variable+".POST(")
	require.NotEqual(t, -1, end)
	return group[:end]
}

func requestAuditRouteClosureSource(t *testing.T, source, name string) string {
	t.Helper()
	positions := token.NewFileSet()
	file, err := parser.ParseFile(positions, "gateway.go", source, 0)
	require.NoError(t, err)
	var body *ast.BlockStmt
	ast.Inspect(file, func(node ast.Node) bool {
		assignment, ok := node.(*ast.AssignStmt)
		if !ok || len(assignment.Lhs) != 1 || len(assignment.Rhs) != 1 {
			return true
		}
		variable, ok := assignment.Lhs[0].(*ast.Ident)
		if !ok || variable.Name != name {
			return true
		}
		if closure, ok := assignment.Rhs[0].(*ast.FuncLit); ok {
			body = closure.Body
		}
		return true
	})
	require.NotNil(t, body, "missing route registration closure %s", name)
	return source[positions.Position(body.Pos()).Offset:positions.Position(body.End()).Offset]
}

func hasReadyAuditSpool(t *testing.T, root string) bool {
	t.Helper()
	found := false
	err := filepath.WalkDir(filepath.Join(root, ".spool"), func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !entry.IsDir() && filepath.Ext(path) == ".ready" {
			found = true
		}
		return nil
	})
	require.NoError(t, err)
	return found
}
