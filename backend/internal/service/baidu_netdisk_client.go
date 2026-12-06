package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
)

const (
	baiduAuthorizeEndpoint = "https://openapi.baidu.com/oauth/2.0/authorize"
	baiduTokenEndpoint     = "https://openapi.baidu.com/oauth/2.0/token"
	baiduUserInfoEndpoint  = "https://pan.baidu.com/rest/2.0/xpan/nas"
	baiduQuotaEndpoint     = "https://pan.baidu.com/api/quota"
)

type BaiduOAuthToken struct {
	AccessToken  string
	RefreshToken string
	ExpiresIn    time.Duration
}

type BaiduUserProfile struct {
	UID        string
	QuotaTotal int64
	QuotaUsed  int64
}

type BaiduNetdiskOAuthClient interface {
	AuthorizeURL(state string) string
	ExchangeCode(ctx context.Context, code string) (BaiduOAuthToken, error)
	Refresh(ctx context.Context, refreshToken string) (BaiduOAuthToken, error)
	Profile(ctx context.Context, accessToken string) (BaiduUserProfile, error)
}

type BaiduNetdiskOAuthClientConfig struct {
	AppKey      string
	SecretKey   string
	RedirectURI string
}

type BaiduNetdiskOAuthClientFactory interface {
	NewClient(config BaiduNetdiskOAuthClientConfig) (BaiduNetdiskOAuthClient, error)
}

type baiduNetdiskClientFactory struct {
	httpClient *http.Client
	endpoints  baiduNetdiskEndpoints
}

type baiduNetdiskClient struct {
	clientID     string
	clientSecret string
	redirectURI  string
	httpClient   *http.Client
	base         baiduNetdiskEndpoints
}

type baiduNetdiskEndpoints struct {
	authorize string
	token     string
	userInfo  string
	quota     string
}

func NewBaiduNetdiskClient(cfg *config.Config) BaiduNetdiskOAuthClient {
	return newBaiduNetdiskClient(cfg, &http.Client{Timeout: 30 * time.Second}, baiduNetdiskEndpoints{
		authorize: baiduAuthorizeEndpoint,
		token:     baiduTokenEndpoint,
		userInfo:  baiduUserInfoEndpoint,
		quota:     baiduQuotaEndpoint,
	})
}

func NewBaiduNetdiskClientFactory() BaiduNetdiskOAuthClientFactory {
	return newBaiduNetdiskClientFactory(&http.Client{Timeout: 30 * time.Second}, baiduNetdiskEndpoints{
		authorize: baiduAuthorizeEndpoint,
		token:     baiduTokenEndpoint,
		userInfo:  baiduUserInfoEndpoint,
		quota:     baiduQuotaEndpoint,
	})
}

func newBaiduNetdiskClientFactory(client *http.Client, endpoints baiduNetdiskEndpoints) *baiduNetdiskClientFactory {
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	return &baiduNetdiskClientFactory{httpClient: client, endpoints: endpoints}
}

func (f *baiduNetdiskClientFactory) NewClient(account BaiduNetdiskOAuthClientConfig) (BaiduNetdiskOAuthClient, error) {
	if f == nil {
		return nil, errors.New("baidu netdisk oauth client factory is unavailable")
	}
	account.AppKey = strings.TrimSpace(account.AppKey)
	account.SecretKey = strings.TrimSpace(account.SecretKey)
	account.RedirectURI = strings.TrimSpace(account.RedirectURI)
	if account.AppKey == "" || account.SecretKey == "" || account.RedirectURI == "" {
		return nil, errors.New("baidu netdisk oauth client configuration is incomplete")
	}
	return &baiduNetdiskClient{
		clientID:     account.AppKey,
		clientSecret: account.SecretKey,
		redirectURI:  account.RedirectURI,
		httpClient:   f.httpClient,
		base:         f.endpoints,
	}, nil
}

func newBaiduNetdiskClient(cfg *config.Config, client *http.Client, endpoints baiduNetdiskEndpoints) *baiduNetdiskClient {
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	result := &baiduNetdiskClient{httpClient: client, base: endpoints, redirectURI: "oob"}
	if cfg != nil {
		result.clientID = cfg.BaiduNetdisk.ClientID
		result.clientSecret = cfg.BaiduNetdisk.ClientSecret
		if cfg.BaiduNetdisk.RedirectURI != "" {
			result.redirectURI = cfg.BaiduNetdisk.RedirectURI
		}
	}
	return result
}

func (c *baiduNetdiskClient) AuthorizeURL(state string) string {
	query := url.Values{
		"response_type": {"code"},
		"client_id":     {c.clientID},
		"redirect_uri":  {c.redirectURI},
		"scope":         {"basic,netdisk"},
		"display":       {"tv"},
		"qrcode":        {"1"},
		"qrloginfrom":   {"pc"},
		"userReg":       {"0"},
		"state":         {state},
	}
	return c.base.authorize + "?" + query.Encode()
}

func (c *baiduNetdiskClient) ExchangeCode(ctx context.Context, code string) (BaiduOAuthToken, error) {
	return c.exchange(ctx, url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {strings.TrimSpace(code)},
		"client_id":     {c.clientID},
		"client_secret": {c.clientSecret},
		"redirect_uri":  {c.redirectURI},
	})
}

func (c *baiduNetdiskClient) Refresh(ctx context.Context, refreshToken string) (BaiduOAuthToken, error) {
	return c.exchange(ctx, url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {strings.TrimSpace(refreshToken)},
		"client_id":     {c.clientID},
		"client_secret": {c.clientSecret},
		"scope":         {"basic,netdisk"},
	})
}

func (c *baiduNetdiskClient) exchange(ctx context.Context, values url.Values) (BaiduOAuthToken, error) {
	var payload struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
		ExpiresIn    int64  `json:"expires_in"`
		Error        string `json:"error"`
		Description  string `json:"error_description"`
	}
	if err := c.getJSON(ctx, c.base.token+"?"+values.Encode(), &payload); err != nil {
		return BaiduOAuthToken{}, err
	}
	if payload.Error != "" {
		return BaiduOAuthToken{}, fmt.Errorf("baidu oauth %s", payload.Error)
	}
	if payload.AccessToken == "" {
		return BaiduOAuthToken{}, errors.New("baidu oauth returned empty access token")
	}
	return BaiduOAuthToken{AccessToken: payload.AccessToken, RefreshToken: payload.RefreshToken, ExpiresIn: time.Duration(payload.ExpiresIn) * time.Second}, nil
}

func (c *baiduNetdiskClient) Profile(ctx context.Context, accessToken string) (BaiduUserProfile, error) {
	q := url.Values{"method": {"uinfo"}, "access_token": {accessToken}}
	var profile struct {
		Uk     json.Number `json:"uk"`
		Errno  int         `json:"errno"`
		ErrMsg string      `json:"errmsg"`
	}
	if err := c.getJSON(ctx, c.base.userInfo+"?"+q.Encode(), &profile); err != nil {
		return BaiduUserProfile{}, err
	}
	if profile.Errno != 0 {
		return BaiduUserProfile{}, fmt.Errorf("baidu profile error %d", profile.Errno)
	}
	uid := profile.Uk.String()
	if uid == "" || uid == "0" {
		return BaiduUserProfile{}, errors.New("baidu profile returned empty uid")
	}
	quotaQuery := url.Values{"checkfree": {"1"}, "checkexpire": {"1"}, "access_token": {accessToken}}
	var quota struct {
		Total int64 `json:"total"`
		Used  int64 `json:"used"`
		Errno int   `json:"errno"`
	}
	if err := c.getJSON(ctx, c.base.quota+"?"+quotaQuery.Encode(), &quota); err != nil {
		return BaiduUserProfile{}, err
	}
	if quota.Errno != 0 {
		return BaiduUserProfile{}, fmt.Errorf("baidu quota error %d", quota.Errno)
	}
	return BaiduUserProfile{UID: uid, QuotaTotal: quota.Total, QuotaUsed: quota.Used}, nil
}

func (c *baiduNetdiskClient) getJSON(ctx context.Context, target string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return context.Canceled
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return context.DeadlineExceeded
		}
		return errors.New("baidu request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		return fmt.Errorf("baidu request status %d", resp.StatusCode)
	}
	decoder := json.NewDecoder(io.LimitReader(resp.Body, 1<<20))
	decoder.UseNumber()
	if err := decoder.Decode(out); err != nil {
		return fmt.Errorf("decode baidu response: %w", err)
	}
	return nil
}
