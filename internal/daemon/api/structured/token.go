package structured

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"strings"
)

type TokenCodec struct {
	aead cipher.AEAD
}

func NewTokenCodec(key []byte, purpose string) (*TokenCodec, error) {
	if len(key) < 32 || strings.TrimSpace(purpose) == "" {
		return nil, errors.New("opaque token key and purpose are required")
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte("mycel-api-token-v1\x00" + strings.TrimSpace(purpose)))
	block, err := aes.NewCipher(mac.Sum(nil))
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &TokenCodec{aead: aead}, nil
}

func (c *TokenCodec) Seal(value any) (string, error) {
	if c == nil || c.aead == nil {
		return "", errors.New("opaque token codec is unavailable")
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", err
	}
	sealed := append(nonce, c.aead.Seal(nil, nonce, raw, nil)...)
	return base64.RawURLEncoding.EncodeToString(sealed), nil
}

func (c *TokenCodec) Open(token string, target any) error {
	if c == nil || c.aead == nil || strings.TrimSpace(token) == "" || len(token) > 16<<10 {
		return errors.New("opaque token is invalid")
	}
	sealed, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || len(sealed) < c.aead.NonceSize()+c.aead.Overhead() {
		return errors.New("opaque token is invalid")
	}
	raw, err := c.aead.Open(nil, sealed[:c.aead.NonceSize()], sealed[c.aead.NonceSize():], nil)
	if err != nil || len(raw) > 8<<10 {
		return errors.New("opaque token is invalid")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil || decoder.Decode(&struct{}{}) != io.EOF {
		return errors.New("opaque token is invalid")
	}
	return nil
}
