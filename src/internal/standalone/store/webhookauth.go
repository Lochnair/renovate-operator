package store

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	crdmanager "renovate-operator/internal/crdManager"
)

// standardWebhookTimestampTolerance matches the Standard Webhooks default and the
// Kubernetes backend (renovateJobManager.go).
const standardWebhookTimestampTolerance = 5 * time.Minute

func (s *Store) webhookSecretsFor(job crdmanager.RenovateJobIdentifier) ([]string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.jobByID(job.Name, job.Namespace)
	if !ok {
		return nil, false
	}
	wh := rec.job.Spec.Webhook
	if wh == nil || wh.Authentication == nil || !wh.Authentication.Enabled {
		return nil, false
	}
	return rec.webhookSecrets, true
}

func (s *Store) IsWebhookTokenValid(_ context.Context, job crdmanager.RenovateJobIdentifier, token string) (bool, error) {
	secrets, enabled := s.webhookSecretsFor(job)
	if !enabled {
		return false, nil
	}
	return slices.Contains(secrets, token), nil
}

func (s *Store) IsWebhookSignatureValid(_ context.Context, job crdmanager.RenovateJobIdentifier, signature string, body []byte) (bool, error) {
	secrets, enabled := s.webhookSecretsFor(job)
	if !enabled {
		return false, nil
	}
	for _, secret := range secrets {
		if hmac.Equal([]byte(signature), []byte(computeHMAC256(body, secret))) {
			return true, nil
		}
	}
	return false, nil
}

func (s *Store) IsWebhookStandardSignatureValid(_ context.Context, job crdmanager.RenovateJobIdentifier, msgID, timestamp, signature string, body []byte) (bool, error) {
	secrets, enabled := s.webhookSecretsFor(job)
	if !enabled {
		return false, nil
	}
	if msgID == "" || signature == "" {
		return false, nil
	}
	if !isStandardWebhookTimestampFresh(timestamp, time.Now()) {
		return false, nil
	}
	signedContent := msgID + "." + timestamp + "." + string(body)
	for _, secret := range secrets {
		key, ok := decodeStandardWebhookSigningKey(secret)
		if !ok {
			continue
		}
		if matchesAnyStandardWebhookSignature(signature, computeStandardWebhookSignature(key, signedContent)) {
			return true, nil
		}
	}
	return false, nil
}

func computeHMAC256(message []byte, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(message)
	return "sha256=" + fmt.Sprintf("%x", mac.Sum(nil))
}

func decodeStandardWebhookSigningKey(secret string) ([]byte, bool) {
	if secret == "" {
		return nil, false
	}
	if rest, found := strings.CutPrefix(secret, "whsec_"); found {
		decoded, err := base64.StdEncoding.DecodeString(rest)
		if err != nil {
			return nil, false
		}
		return decoded, true
	}
	if decoded, err := base64.StdEncoding.DecodeString(secret); err == nil {
		return decoded, true
	}
	return []byte(secret), true
}

func computeStandardWebhookSignature(key []byte, signedContent string) string {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(signedContent))
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

func matchesAnyStandardWebhookSignature(header, expected string) bool {
	for part := range strings.FieldsSeq(header) {
		version, sig, found := strings.Cut(part, ",")
		if !found || version != "v1" {
			continue
		}
		if hmac.Equal([]byte(sig), []byte(expected)) {
			return true
		}
	}
	return false
}

func isStandardWebhookTimestampFresh(timestamp string, now time.Time) bool {
	secs, err := strconv.ParseInt(strings.TrimSpace(timestamp), 10, 64)
	if err != nil {
		return false
	}
	delta := now.Sub(time.Unix(secs, 0))
	if delta < 0 {
		delta = -delta
	}
	return delta <= standardWebhookTimestampTolerance
}
