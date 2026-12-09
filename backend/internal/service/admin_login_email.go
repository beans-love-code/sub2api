package service

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"strconv"
	"strings"
	"time"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

// SettingAdminLoginEmailUserID selects one administrator. An absent or zero value disables it.
const SettingAdminLoginEmailUserID = "admin_login_email_user_id"

const (
	adminLoginEmailTTL      = 5 * time.Minute
	adminLoginEmailCooldown = time.Minute
	adminLoginEmailAttempts = 5
)

var (
	ErrAdminLoginEmailRequired = infraerrors.Forbidden("ADMIN_LOGIN_EMAIL_REQUIRED", "Sign in with your email and password to verify this IP")
	ErrAdminLoginEmailInvalid  = infraerrors.BadRequest("ADMIN_LOGIN_EMAIL_INVALID", "Invalid or expired email verification code")
	ErrAdminLoginEmailIP       = infraerrors.BadRequest("ADMIN_LOGIN_EMAIL_IP", "The login IP changed. Start sign-in again")
	ErrAdminLoginEmailDelivery = infraerrors.ServiceUnavailable("ADMIN_LOGIN_EMAIL_DELIVERY", "Could not send the login verification email. Try again later")
)

type AdminLoginEmailCache interface {
	Trusted(ctx context.Context, userID int64, fingerprint string) (bool, error)
	ReserveSend(ctx context.Context, userID int64, ttl time.Duration) (bool, error)
	CreateChallenge(ctx context.Context, token, digest string, ttl time.Duration) error
	DeleteChallenge(ctx context.Context, token string) error
	VerifyChallenge(ctx context.Context, token, digest string, userID int64, fingerprint string, attempts int) (bool, error)
}

type adminLoginEmailApprovalKey struct{}

func (s *AuthService) adminLoginEmailUserID(ctx context.Context) (int64, error) {
	if s.adminLoginEmail == nil {
		return 0, nil
	}
	value, err := s.settingService.settingRepo.GetValue(ctx, SettingAdminLoginEmailUserID)
	if errors.Is(err, ErrSettingNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, ErrServiceUnavailable.WithCause(err)
	}
	value = strings.TrimSpace(value)
	if value == "" || value == "0" {
		return 0, nil
	}
	id, err := strconv.ParseInt(value, 10, 64)
	if err != nil || id <= 0 {
		return 0, ErrServiceUnavailable
	}
	return id, nil
}

func (s *AuthService) adminLoginEmailProtected(ctx context.Context, user *User) (bool, error) {
	if user == nil || !user.IsAdmin() {
		return false, nil
	}
	id, err := s.adminLoginEmailUserID(ctx)
	return id == user.ID && id != 0, err
}

func (s *AuthService) RequireAdminLoginEmailApproval(ctx context.Context, user *User) error {
	protected, err := s.adminLoginEmailProtected(ctx, user)
	if err != nil || !protected {
		return err
	}
	if approved, ok := ctx.Value(adminLoginEmailApprovalKey{}).(int64); !ok || approved != user.ID {
		return ErrAdminLoginEmailRequired
	}
	return nil
}

// AuthorizeAdminPasswordLogin is used only after password authentication, or
// after the corresponding TOTP session has been verified.
func (s *AuthService) AuthorizeAdminPasswordLogin(ctx context.Context, user *User, clientIP string) (context.Context, error) {
	protected, err := s.adminLoginEmailProtected(ctx, user)
	if err != nil || !protected {
		return ctx, err
	}
	fingerprint, err := s.adminLoginEmailFingerprint(user, clientIP)
	if err != nil {
		return ctx, err
	}
	trusted, err := s.adminLoginEmail.Trusted(ctx, user.ID, fingerprint)
	if err != nil {
		return ctx, ErrServiceUnavailable.WithCause(err)
	}
	if !trusted {
		return ctx, ErrAdminLoginEmailIP
	}
	return context.WithValue(ctx, adminLoginEmailApprovalKey{}, user.ID), nil
}

func (s *AuthService) BeginAdminLoginEmail(ctx context.Context, user *User, clientIP, locale string) (string, error) {
	protected, err := s.adminLoginEmailProtected(ctx, user)
	if err != nil || !protected {
		return "", err
	}
	fingerprint, err := s.adminLoginEmailFingerprint(user, clientIP)
	if err != nil {
		return "", err
	}
	trusted, err := s.adminLoginEmail.Trusted(ctx, user.ID, fingerprint)
	if err != nil {
		return "", ErrServiceUnavailable.WithCause(err)
	}
	if trusted {
		return "", nil
	}

	smtp, err := s.emailService.GetSMTPConfig(ctx)
	if err != nil {
		return "", ErrAdminLoginEmailDelivery.WithCause(err)
	}
	reserved, err := s.adminLoginEmail.ReserveSend(ctx, user.ID, adminLoginEmailCooldown)
	if err != nil {
		return "", ErrServiceUnavailable.WithCause(err)
	}
	if !reserved {
		return "", ErrVerifyCodeTooFrequent
	}

	code, err := s.emailService.GenerateVerifyCode()
	if err != nil {
		return "", ErrServiceUnavailable.WithCause(err)
	}
	token, err := randomHexString(32)
	if err != nil {
		return "", ErrServiceUnavailable.WithCause(err)
	}
	digest := s.adminLoginEmailDigest("code", token, fingerprint, code)
	if err := s.adminLoginEmail.CreateChallenge(ctx, token, digest, adminLoginEmailTTL); err != nil {
		return "", ErrServiceUnavailable.WithCause(err)
	}

	subject := "Sub2API administrator sign-in code"
	body := fmt.Sprintf("<p>Your administrator sign-in code is <strong>%s</strong>. It expires in 5 minutes.</p><p>If you did not request it, you can ignore this email.</p>", code)
	if strings.HasPrefix(strings.ToLower(locale), "zh") {
		subject = "Sub2API 管理员登录验证码"
		body = fmt.Sprintf("<p>你的管理员登录验证码为 <strong>%s</strong>，5 分钟内有效。</p><p>如果你没有发起登录，可以忽略这封邮件。</p>", code)
	}
	if err := s.emailService.SendEmailWithConfig(smtp, user.Email, subject, body); err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		if cleanupErr := s.adminLoginEmail.DeleteChallenge(cleanup, token); cleanupErr != nil {
			slog.Warn("failed to discard undelivered administrator login challenge", "user_id", user.ID)
		}
		return "", ErrAdminLoginEmailDelivery.WithCause(err)
	}
	return token, nil
}

func (s *AuthService) VerifyAdminLoginEmail(ctx context.Context, token, code, clientIP string) (*User, error) {
	userID, err := s.adminLoginEmailUserID(ctx)
	if err != nil {
		return nil, err
	}
	if userID == 0 {
		return nil, ErrAdminLoginEmailInvalid
	}
	user, err := s.userRepo.GetByID(ctx, userID)
	if errors.Is(err, ErrUserNotFound) {
		return nil, ErrAdminLoginEmailInvalid
	}
	if err != nil {
		return nil, ErrServiceUnavailable.WithCause(err)
	}
	if !user.IsActive() || !user.IsAdmin() {
		return nil, ErrAdminLoginEmailInvalid
	}
	fingerprint, err := s.adminLoginEmailFingerprint(user, clientIP)
	if err != nil {
		return nil, err
	}
	digest := s.adminLoginEmailDigest("code", token, fingerprint, code)
	verified, err := s.adminLoginEmail.VerifyChallenge(ctx, token, digest, user.ID, fingerprint, adminLoginEmailAttempts)
	if err != nil {
		return nil, ErrServiceUnavailable.WithCause(err)
	}
	if !verified {
		return nil, ErrAdminLoginEmailInvalid
	}
	return user, nil
}

func (s *AuthService) adminLoginEmailFingerprint(user *User, clientIP string) (string, error) {
	addr, err := netip.ParseAddr(clientIP)
	addr = addr.Unmap()
	if err != nil || addr.Zone() != "" || !addr.IsGlobalUnicast() || addr.IsPrivate() {
		return "", ErrAdminLoginEmailIP
	}
	return s.adminLoginEmailDigest("ip", strconv.FormatInt(user.ID, 10),
		user.Email, strconv.FormatInt(resolvedTokenVersion(user), 10), addr.String()), nil
}

func (s *AuthService) adminLoginEmailDigest(parts ...string) string {
	mac := hmac.New(sha256.New, []byte(s.cfg.JWT.Secret))
	_, _ = mac.Write([]byte("admin-login-email\x00" + strings.Join(parts, "\x00")))
	return hex.EncodeToString(mac.Sum(nil))
}
