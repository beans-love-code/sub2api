package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
)

func TestBaiduNetdiskAuthorizeURLUsesOOBQRCodeAndState(t *testing.T) {
	client := newBaiduNetdiskClient(&config.Config{BaiduNetdisk: config.BaiduNetdiskConfig{ClientID: "client-id", ClientSecret: "client-secret", RedirectURI: "oob"}}, http.DefaultClient, baiduNetdiskEndpoints{authorize: "https://auth.example.test/authorize"})
	parsed, err := url.Parse(client.AuthorizeURL("state-123"))
	if err != nil {
		t.Fatal(err)
	}
	query := parsed.Query()
	if query.Get("redirect_uri") != "oob" || query.Get("qrcode") != "1" || query.Get("state") != "state-123" {
		t.Fatalf("authorize query = %v", query)
	}
	if query.Get("display") != "tv" {
		t.Fatalf("display = %q, want tv", query.Get("display"))
	}
	if query.Get("qrloginfrom") != "pc" || query.Get("userReg") != "0" {
		t.Fatalf("desktop QR login parameters = %v", query)
	}
}

func TestBaiduNetdiskOAuthTransportErrorDoesNotExposeCredentials(t *testing.T) {
	const refreshToken = "refresh-super-secret"
	const clientSecret = "client-super-secret"
	httpClient := &http.Client{Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
		return nil, fmt.Errorf("dial failed for %s", request.URL.String())
	})}
	client := newBaiduNetdiskClient(&config.Config{BaiduNetdisk: config.BaiduNetdiskConfig{
		ClientID: "client-id", ClientSecret: clientSecret, RedirectURI: "oob",
	}}, httpClient, baiduNetdiskEndpoints{token: "https://token.example.test/oauth"})

	_, err := client.Refresh(context.Background(), refreshToken)

	if err == nil {
		t.Fatal("Refresh() unexpectedly succeeded")
	}
	for _, secret := range []string{refreshToken, clientSecret} {
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("transport error exposed credential %q: %v", secret, err)
		}
	}
}

func TestBaiduNetdiskExchangeCodeUsesOOBRedirectAndNeverSendsAccessToken(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query()
		if query.Get("redirect_uri") != "oob" || query.Get("code") != "oob-code" {
			t.Fatalf("oauth query = %v", query)
		}
		if query.Get("access_token") != "" {
			t.Fatal("access token was sent to token endpoint")
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "access", "refresh_token": "refresh", "expires_in": 3600})
	}))
	defer server.Close()
	client := newBaiduNetdiskClient(&config.Config{BaiduNetdisk: config.BaiduNetdiskConfig{ClientID: "client-id", ClientSecret: "client-secret", RedirectURI: "oob"}}, server.Client(), baiduNetdiskEndpoints{token: server.URL})
	token, err := client.ExchangeCode(context.Background(), "oob-code")
	if err != nil {
		t.Fatal(err)
	}
	if token.AccessToken != "access" || token.RefreshToken != "refresh" {
		t.Fatalf("token = %#v", token)
	}
}

func TestBaiduNetdiskClientFactoryIsolatesAccountOAuthConfiguration(t *testing.T) {
	factory := newBaiduNetdiskClientFactory(http.DefaultClient, baiduNetdiskEndpoints{authorize: "https://auth.example.test/authorize"})
	first, err := factory.NewClient(BaiduNetdiskOAuthClientConfig{AppKey: "app-one", SecretKey: "secret-one", RedirectURI: "https://one.example/callback"})
	if err != nil {
		t.Fatal(err)
	}
	second, err := factory.NewClient(BaiduNetdiskOAuthClientConfig{AppKey: "app-two", SecretKey: "secret-two", RedirectURI: "oob"})
	if err != nil {
		t.Fatal(err)
	}
	firstURL, _ := url.Parse(first.AuthorizeURL("state-one"))
	secondURL, _ := url.Parse(second.AuthorizeURL("state-two"))
	if got := firstURL.Query().Get("client_id"); got != "app-one" {
		t.Fatalf("first client_id = %q", got)
	}
	if got := firstURL.Query().Get("redirect_uri"); got != "https://one.example/callback" {
		t.Fatalf("first redirect_uri = %q", got)
	}
	if got := secondURL.Query().Get("client_id"); got != "app-two" {
		t.Fatalf("second client_id = %q", got)
	}
	if got := secondURL.Query().Get("redirect_uri"); got != "oob" {
		t.Fatalf("second redirect_uri = %q", got)
	}
}

func TestBaiduNetdiskClientFactoryRejectsIncompleteAccountConfiguration(t *testing.T) {
	factory := NewBaiduNetdiskClientFactory()
	for _, config := range []BaiduNetdiskOAuthClientConfig{
		{SecretKey: "secret", RedirectURI: "oob"},
		{AppKey: "app", RedirectURI: "oob"},
		{AppKey: "app", SecretKey: "secret"},
	} {
		if _, err := factory.NewClient(config); err == nil {
			t.Fatalf("NewClient(%+v) unexpectedly succeeded", config)
		}
	}
}

func TestParseBaiduAuthorizationCodeAcceptsOOBURLAndRejectsCredentialText(t *testing.T) {
	code, err := parseBaiduAuthorizationCode("https://localhost/?code=oob-code&state=state")
	if err != nil || code != "oob-code" {
		t.Fatalf("parsed code = %q, err = %v", code, err)
	}
	for _, value := range []string{"https://localhost/?error=access_denied", "access_token=secret", "code=bad&state=bad"} {
		if _, err := parseBaiduAuthorizationCode(value); err == nil {
			t.Fatalf("parseBaiduAuthorizationCode(%q) unexpectedly succeeded", value)
		}
	}
	if _, err := parseBaiduAuthorizationCode("plain-code"); err != nil {
		t.Fatalf("plain code rejected: %v", err)
	}
}
