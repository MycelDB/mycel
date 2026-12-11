package service

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
)

const opaqueTokenVersion = 1

const (
	tokenKindRevision    = "embedding-set-revision"
	tokenKindPublication = "embedding-set-publication"
	tokenKindListPage    = "embedding-set-list-page"
)

type tokenCodec struct{ key []byte }

type revisionTokenPayload struct {
	Version  int                     `json:"version"`
	Kind     string                  `json:"kind"`
	SpaceID  string                  `json:"space_id"`
	DomainID string                  `json:"domain_id"`
	SetID    embeddingmodel.SetID    `json:"set_id"`
	Revision uint64                  `json:"revision"`
	State    embeddingmodel.SetState `json:"state"`
}

type listPageTokenPayload struct {
	Version      int    `json:"version"`
	Kind         string `json:"kind"`
	SpaceID      string `json:"space_id"`
	DomainID     string `json:"domain_id"`
	Revision     uint64 `json:"revision"`
	FilterSHA256 string `json:"filter_sha256"`
	Offset       int    `json:"offset"`
	ExpireUnix   int64  `json:"expire_unix"`
}

type publicationTokenPayload struct {
	Version                 int                        `json:"version"`
	Kind                    string                     `json:"kind"`
	SpaceID                 string                     `json:"space_id"`
	DomainID                string                     `json:"domain_id"`
	SetID                   embeddingmodel.SetID       `json:"set_id"`
	DefinitionVersionID     string                     `json:"definition_version_id"`
	Generation              uint64                     `json:"generation"`
	WorkEpochID             embeddingmodel.WorkEpochID `json:"work_epoch_id,omitempty"`
	SourceFingerprint       string                     `json:"source_fingerprint"`
	PublicationBaseSetID    embeddingmodel.SetID       `json:"publication_base_set_id,omitempty"`
	PublicationBaseRevision uint64                     `json:"publication_base_revision,omitempty"`
}

func newTokenCodec(key []byte) (tokenCodec, error) {
	if len(key) < sha256.Size {
		return tokenCodec{}, fmt.Errorf("embedding token integrity key must contain at least %d bytes", sha256.Size)
	}
	return tokenCodec{key: append([]byte(nil), key...)}, nil
}

func (c tokenCodec) encode(value any) ([]byte, error) {
	payload, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	mac := hmac.New(sha256.New, c.key)
	_, _ = mac.Write(payload)
	signature := mac.Sum(nil)
	encoded := base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(signature)
	return []byte(encoded), nil
}

func (c tokenCodec) decode(raw []byte, target any) error {
	parts := strings.Split(string(raw), ".")
	if len(parts) != 2 {
		return ErrInvalidToken
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return ErrInvalidToken
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil || len(signature) != sha256.Size {
		return ErrInvalidToken
	}
	mac := hmac.New(sha256.New, c.key)
	_, _ = mac.Write(payload)
	if subtle.ConstantTimeCompare(signature, mac.Sum(nil)) != 1 {
		return ErrInvalidToken
	}
	if err := json.Unmarshal(payload, target); err != nil {
		return ErrInvalidToken
	}
	return nil
}

func (c tokenCodec) revisionToken(value embeddingmodel.Set) ([]byte, error) {
	return c.encode(revisionTokenPayload{Version: opaqueTokenVersion, Kind: tokenKindRevision, SpaceID: value.SpaceID, DomainID: value.DomainID, SetID: value.ID, Revision: value.Revision, State: value.State})
}

func (c tokenCodec) validateRevisionToken(raw []byte, value embeddingmodel.Set) error {
	if len(raw) == 0 {
		return ErrInvalidPrecondition
	}
	var payload revisionTokenPayload
	if err := c.decode(raw, &payload); err != nil {
		return ErrInvalidPrecondition
	}
	if payload.Version != opaqueTokenVersion || payload.Kind != tokenKindRevision || payload.SpaceID != value.SpaceID || payload.DomainID != value.DomainID || payload.SetID != value.ID || payload.Revision != value.Revision || payload.State != value.State {
		return ErrInvalidPrecondition
	}
	return nil
}

func (c tokenCodec) publicationToken(value embeddingmodel.Set) ([]byte, error) {
	return c.encode(publicationTokenPayload{
		Version:                 opaqueTokenVersion,
		Kind:                    tokenKindPublication,
		SpaceID:                 value.SpaceID,
		DomainID:                value.DomainID,
		SetID:                   value.ID,
		DefinitionVersionID:     string(value.DefinitionVersionID),
		Generation:              value.Generation,
		WorkEpochID:             value.WorkEpochID,
		SourceFingerprint:       hex.EncodeToString(value.SourceFingerprint),
		PublicationBaseSetID:    value.PublicationBaseSetID,
		PublicationBaseRevision: value.PublicationBaseRevision,
	})
}

func (c tokenCodec) listPageToken(spaceID, domainID string, revision uint64, filterSHA256 string, offset int, expireAt time.Time) (string, error) {
	raw, err := c.encode(listPageTokenPayload{Version: opaqueTokenVersion, Kind: tokenKindListPage, SpaceID: spaceID, DomainID: domainID, Revision: revision, FilterSHA256: filterSHA256, Offset: offset, ExpireUnix: expireAt.UTC().Unix()})
	return string(raw), err
}

func (c tokenCodec) decodeListPageToken(raw, spaceID, domainID, filterSHA256 string, now time.Time) (listPageTokenPayload, error) {
	var payload listPageTokenPayload
	if strings.TrimSpace(raw) == "" || c.decode([]byte(raw), &payload) != nil || payload.Version != opaqueTokenVersion || payload.Kind != tokenKindListPage || payload.SpaceID != spaceID || payload.DomainID != domainID || payload.FilterSHA256 != filterSHA256 || payload.Revision == 0 || payload.Offset < 0 || payload.ExpireUnix <= now.UTC().Unix() {
		return listPageTokenPayload{}, ErrInvalidToken
	}
	return payload, nil
}

func (c tokenCodec) validatePublicationToken(raw []byte, value embeddingmodel.Set) error {
	if len(raw) == 0 {
		return ErrInvalidToken
	}
	var payload publicationTokenPayload
	if err := c.decode(raw, &payload); err != nil {
		return ErrInvalidToken
	}
	expected := publicationTokenPayload{
		Version:                 opaqueTokenVersion,
		Kind:                    tokenKindPublication,
		SpaceID:                 value.SpaceID,
		DomainID:                value.DomainID,
		SetID:                   value.ID,
		DefinitionVersionID:     string(value.DefinitionVersionID),
		Generation:              value.Generation,
		WorkEpochID:             value.WorkEpochID,
		SourceFingerprint:       hex.EncodeToString(value.SourceFingerprint),
		PublicationBaseSetID:    value.PublicationBaseSetID,
		PublicationBaseRevision: value.PublicationBaseRevision,
	}
	left, _ := json.Marshal(payload)
	right, _ := json.Marshal(expected)
	if subtle.ConstantTimeCompare(left, right) != 1 {
		return ErrInvalidToken
	}
	return nil
}
