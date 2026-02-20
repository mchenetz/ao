package orchestrator

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

type pageTokenPayload struct {
	Kind      string `json:"kind"`
	TenantID  string `json:"tenantId"`
	RunName   string `json:"runName,omitempty"`
	Cursor    string `json:"cursor,omitempty"`
	SinceRFC  string `json:"since,omitempty"`
	ExpiresAt int64  `json:"exp"`
}

func buildPageToken(secret string, payload pageTokenPayload) (string, error) {
	if strings.TrimSpace(secret) == "" {
		return "", errors.New("missing token secret")
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(raw)
	sig := mac.Sum(nil)
	return base64.RawURLEncoding.EncodeToString(raw) + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func parsePageToken(secret, token string) (pageTokenPayload, error) {
	if strings.TrimSpace(secret) == "" {
		return pageTokenPayload{}, errors.New("missing token secret")
	}
	parts := strings.Split(token, ".")
	if len(parts) != 2 {
		return pageTokenPayload{}, errors.New("invalid page token")
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return pageTokenPayload{}, errors.New("invalid page token")
	}
	gotSig, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return pageTokenPayload{}, errors.New("invalid page token")
	}
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(raw)
	if !hmac.Equal(mac.Sum(nil), gotSig) {
		return pageTokenPayload{}, errors.New("invalid page token signature")
	}
	var payload pageTokenPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return pageTokenPayload{}, errors.New("invalid page token")
	}
	if payload.ExpiresAt <= 0 || time.Now().UTC().Unix() > payload.ExpiresAt {
		return pageTokenPayload{}, errors.New("page token expired")
	}
	return payload, nil
}
