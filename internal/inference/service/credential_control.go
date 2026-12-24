package service

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/encryption"
	inference "github.com/myceldb/mycel/internal/inference/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const maximumInferenceCredentialSecretBytes = 64 << 10

var inferenceCredentialNamespace = uuid.MustParse("e17daaec-e2fd-5dfa-86bb-af8eef09d174")

type CreateInferenceCredentialInput struct {
	ID             string
	Scope          inference.ResourceScope
	Key            string
	DisplayName    string
	EndpointID     string
	AuthType       inference.CredentialAuthType
	SecretValue    []byte
	Labels         map[string]string
	IdempotencyKey string
}

type RotateInferenceCredentialInput struct {
	Scope          inference.ResourceScope
	CredentialID   string
	SecretValue    []byte
	ExpectedETag   string
	IdempotencyKey string
}

func (m *Module) CreateInferenceCredential(ctx context.Context, input CreateInferenceCredentialInput) (inference.InferenceCredential, error) {
	secret := append([]byte(nil), input.SecretValue...)
	defer zeroCredentialBytes(secret)
	if input.ID == "" {
		input.ID = deterministicControlID(inferenceCredentialNamespace, input.IdempotencyKey, scopeKey(input.Scope)+"\x00"+input.Key)
	}
	now := time.Now().UTC()
	commandID := inferenceControlCommandID(controlCreateCredential, input.IdempotencyKey)
	item := inference.InferenceCredential{ID: strings.TrimSpace(input.ID), Scope: input.Scope, Key: strings.TrimSpace(input.Key), DisplayName: strings.TrimSpace(input.DisplayName), EndpointID: strings.TrimSpace(input.EndpointID), AuthType: inference.CredentialAuthType(strings.ToLower(strings.TrimSpace(string(input.AuthType)))), Status: inference.ManagedCredentialActive, Labels: cloneControlLabels(input.Labels), CreateTime: now, UpdateTime: now}
	var secretVersion *inference.InferenceCredentialSecretVersion
	if item.AuthType != inference.CredentialAuthNone {
		commitment := inferenceCredentialSecretCommitment(secret)
		secretVersion = &inference.InferenceCredentialSecretVersion{CredentialID: item.ID, Version: 1, SecretCommitment: commitment, CreateTime: now}
		item.CurrentSecretVersion = 1
		item.SecretSuffix = credentialSecretSuffix(commitment)
	}
	mutation := inferenceControlMutation{Version: 1, Kind: controlCreateCredential, CommandID: commandID, At: now, Credential: &item, CredentialSecret: secretVersion}
	if result, handled, err := m.replayInferenceCredentialMutation(mutation); handled {
		return result, err
	}
	authorizationToken, err := newOpaqueInferenceAuthorizationToken()
	if err != nil {
		return inference.InferenceCredential{}, err
	}
	mutation.AuthorizationToken = authorizationToken
	m.controlMu.RLock()
	state, err := cloneInferenceControlState(m.controlState)
	m.controlMu.RUnlock()
	if err != nil {
		return inference.InferenceCredential{}, err
	}
	if err := validateInferenceCredentialInput(state, item, secret); err != nil {
		return inference.InferenceCredential{}, err
	}
	if secretVersion != nil {
		secretVersion, err = m.encryptInferenceCredentialSecret(ctx, item.ID, 1, secret, now)
		if err != nil {
			return inference.InferenceCredential{}, err
		}
		mutation.CredentialSecret = secretVersion
	}
	if err := m.submitInferenceControlMutation(ctx, mutation); err != nil {
		return inference.InferenceCredential{}, err
	}
	return m.inferenceCredentialCommandResult(commandID)
}

func (m *Module) GetInferenceCredential(ctx context.Context, scope inference.ResourceScope, id string) (inference.InferenceCredential, error) {
	var forwarded inference.InferenceCredential
	if ok, err := m.forwardControlPlaneRead(ctx, "get_credential", struct {
		Scope inference.ResourceScope `json:"scope"`
		ID    string                  `json:"id"`
	}{scope, id}, &forwarded); err != nil {
		return inference.InferenceCredential{}, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return inference.InferenceCredential{}, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	item, ok := m.controlState.Credentials[strings.TrimSpace(id)]
	if !ok || item.Scope != scope || !item.DeleteTime.IsZero() {
		return inference.InferenceCredential{}, status.Error(codes.NotFound, "inference credential not found")
	}
	return cloneInferenceCredential(item), nil
}

func (m *Module) ListInferenceCredentials(ctx context.Context, scope inference.ResourceScope) ([]inference.InferenceCredential, error) {
	var forwarded []inference.InferenceCredential
	if ok, err := m.forwardControlPlaneRead(ctx, "list_credentials", struct {
		Scope inference.ResourceScope `json:"scope"`
	}{scope}, &forwarded); err != nil {
		return nil, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return nil, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	items := make([]inference.InferenceCredential, 0)
	for _, item := range m.controlState.Credentials {
		if item.Scope == scope && item.DeleteTime.IsZero() {
			items = append(items, cloneInferenceCredential(item))
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	return items, nil
}

func (m *Module) RotateInferenceCredential(ctx context.Context, input RotateInferenceCredentialInput) (inference.InferenceCredential, error) {
	secret := append([]byte(nil), input.SecretValue...)
	defer zeroCredentialBytes(secret)
	input.CredentialID = strings.TrimSpace(input.CredentialID)
	commandID := inferenceControlCommandID(controlRotateCredential, input.IdempotencyKey)
	commitment := inferenceCredentialSecretCommitment(secret)
	m.controlMu.RLock()
	replayResult, replayed := m.controlState.CredentialCommandResults[commandID]
	item, ok := m.controlState.Credentials[input.CredentialID]
	m.controlMu.RUnlock()
	if replayed {
		version := &inference.InferenceCredentialSecretVersion{CredentialID: input.CredentialID, Version: replayResult.CurrentSecretVersion, SecretCommitment: commitment}
		mutation := inferenceControlMutation{Version: 1, Kind: controlRotateCredential, CommandID: commandID, VersionID: input.CredentialID, Scope: input.Scope, ExpectedETag: strings.TrimSpace(input.ExpectedETag), CredentialSecret: version}
		result, _, err := m.replayInferenceCredentialMutation(mutation)
		return result, err
	}
	if !ok || item.Scope != input.Scope || !item.DeleteTime.IsZero() {
		return inference.InferenceCredential{}, status.Error(codes.NotFound, "inference credential not found")
	}
	if item.AuthType == inference.CredentialAuthNone {
		return inference.InferenceCredential{}, status.Error(codes.FailedPrecondition, "credential-free authentication cannot be rotated")
	}
	if item.Status == inference.ManagedCredentialRevoked {
		return inference.InferenceCredential{}, status.Error(codes.FailedPrecondition, "revoked inference credential cannot be rotated")
	}
	if err := validateCredentialSecret(secret); err != nil {
		return inference.InferenceCredential{}, err
	}
	at := time.Now().UTC()
	version := &inference.InferenceCredentialSecretVersion{CredentialID: item.ID, Version: item.CurrentSecretVersion + 1, SecretCommitment: commitment, CreateTime: at}
	mutation := inferenceControlMutation{Version: 1, Kind: controlRotateCredential, CommandID: commandID, At: at, VersionID: item.ID, Scope: input.Scope, ExpectedETag: strings.TrimSpace(input.ExpectedETag), CredentialSecret: version}
	authorizationToken, err := newOpaqueInferenceAuthorizationToken()
	if err != nil {
		return inference.InferenceCredential{}, err
	}
	mutation.AuthorizationToken = authorizationToken
	version, err = m.encryptInferenceCredentialSecret(ctx, item.ID, version.Version, secret, at)
	if err != nil {
		return inference.InferenceCredential{}, err
	}
	mutation.CredentialSecret = version
	if err := m.submitInferenceControlMutation(ctx, mutation); err != nil {
		return inference.InferenceCredential{}, err
	}
	return m.inferenceCredentialCommandResult(commandID)
}

func (m *Module) SetInferenceCredentialStatus(ctx context.Context, scope inference.ResourceScope, id string, target inference.ManagedCredentialStatus, reason, expectedETag, idempotencyKey string) (inference.InferenceCredential, error) {
	commandID := inferenceControlCommandID(controlSetCredentialStatus, idempotencyKey)
	mutation := inferenceControlMutation{Version: 1, Kind: controlSetCredentialStatus, CommandID: commandID, At: time.Now().UTC(), VersionID: strings.TrimSpace(id), Scope: scope, ExpectedETag: strings.TrimSpace(expectedETag), TargetCredentialStatus: target, Reason: strings.TrimSpace(reason)}
	if result, handled, err := m.replayInferenceCredentialMutation(mutation); handled {
		return result, err
	}
	authorizationToken, err := newOpaqueInferenceAuthorizationToken()
	if err != nil {
		return inference.InferenceCredential{}, err
	}
	mutation.AuthorizationToken = authorizationToken
	if err := m.submitInferenceControlMutation(ctx, mutation); err != nil {
		return inference.InferenceCredential{}, err
	}
	return m.inferenceCredentialCommandResult(commandID)
}

func (m *Module) DeleteInferenceCredential(ctx context.Context, scope inference.ResourceScope, id, expectedETag, idempotencyKey string) (inference.InferenceCredential, error) {
	commandID := inferenceControlCommandID(controlDeleteCredential, idempotencyKey)
	mutation := inferenceControlMutation{Version: 1, Kind: controlDeleteCredential, CommandID: commandID, At: time.Now().UTC(), VersionID: strings.TrimSpace(id), Scope: scope, ExpectedETag: strings.TrimSpace(expectedETag)}
	if result, handled, err := m.replayInferenceCredentialMutation(mutation); handled {
		return result, err
	}
	authorizationToken, err := newOpaqueInferenceAuthorizationToken()
	if err != nil {
		return inference.InferenceCredential{}, err
	}
	mutation.AuthorizationToken = authorizationToken
	if err := m.submitInferenceControlMutation(ctx, mutation); err != nil {
		return inference.InferenceCredential{}, err
	}
	return m.inferenceCredentialCommandResult(commandID)
}

func (m *Module) replayInferenceCredentialMutation(mutation inferenceControlMutation) (inference.InferenceCredential, bool, error) {
	digest := inferenceControlDigest(mutation)
	m.controlMu.RLock()
	existingDigest, ok := m.controlState.AppliedCommands[mutation.CommandID]
	result, hasResult := m.controlState.CredentialCommandResults[mutation.CommandID]
	m.controlMu.RUnlock()
	if !ok {
		return inference.InferenceCredential{}, false, nil
	}
	if !hasResult {
		return inference.InferenceCredential{}, true, status.Error(codes.Internal, "inference credential command result is unavailable")
	}
	if !result.DeleteTime.IsZero() && mutation.Kind != controlDeleteCredential {
		return inference.InferenceCredential{}, true, status.Error(codes.NotFound, "inference credential not found")
	}
	if existingDigest != digest {
		return inference.InferenceCredential{}, true, status.Error(codes.AlreadyExists, "idempotency key was already used with a different inference credential command")
	}
	return cloneInferenceCredential(result), true, nil
}

func (m *Module) inferenceCredentialCommandResult(commandID string) (inference.InferenceCredential, error) {
	m.controlMu.RLock()
	result, ok := m.controlState.CredentialCommandResults[commandID]
	m.controlMu.RUnlock()
	if !ok {
		return inference.InferenceCredential{}, status.Error(codes.Internal, "inference credential command result is unavailable")
	}
	return cloneInferenceCredential(result), nil
}

func applyInferenceCredentialMutation(state *inferenceControlState, mutation inferenceControlMutation, nextRevision uint64) (bool, error) {
	switch mutation.Kind {
	case controlCreateCredential, controlRotateCredential, controlSetCredentialStatus, controlDeleteCredential:
		if !validOpaqueInferenceAuthorizationToken(mutation.AuthorizationToken) {
			return true, status.Error(codes.InvalidArgument, "opaque inference authorization revision token is required")
		}
	}
	switch mutation.Kind {
	case controlCreateCredential:
		if mutation.Credential == nil {
			return true, status.Error(codes.InvalidArgument, "inference credential is required")
		}
		item := cloneInferenceCredential(*mutation.Credential)
		if item.Status != inference.ManagedCredentialActive {
			return true, status.Error(codes.InvalidArgument, "new inference credential must be active")
		}
		item.CreateTime, item.UpdateTime = mutation.At, mutation.At
		if _, ok := state.Credentials[item.ID]; ok {
			return true, status.Error(codes.AlreadyExists, "inference credential already exists")
		}
		for _, existing := range state.Credentials {
			if existing.Scope == item.Scope && existing.DeleteTime.IsZero() && strings.EqualFold(existing.Key, item.Key) {
				return true, status.Error(codes.AlreadyExists, "inference credential key already exists")
			}
		}
		if err := validateInferenceCredentialInput(*state, item, credentialSecretPlaceholder(item, mutation.CredentialSecret)); err != nil {
			return true, err
		}
		if item.AuthType == inference.CredentialAuthNone {
			if mutation.CredentialSecret != nil {
				return true, status.Error(codes.InvalidArgument, "credential-free authentication cannot persist a secret version")
			}
			item.CurrentSecretVersion, item.SecretSuffix = 0, ""
		} else {
			if mutation.CredentialSecret == nil || mutation.CredentialSecret.CredentialID != item.ID || mutation.CredentialSecret.Version != 1 || len(mutation.CredentialSecret.Ciphertext) == 0 || mutation.CredentialSecret.SecretCommitment == "" {
				return true, status.Error(codes.InvalidArgument, "initial encrypted credential secret version is required")
			}
			secretVersion := cloneInferenceCredentialSecretVersion(*mutation.CredentialSecret)
			secretVersion.CreateRevision, secretVersion.CreateTime = nextRevision, mutation.At
			state.CredentialSecretVersions[credentialSecretVersionKey(item.ID, 1)] = secretVersion
			item.CurrentSecretVersion = 1
			item.SecretSuffix = credentialSecretSuffix(secretVersion.SecretCommitment)
		}
		item.CreateRevision, item.UpdateRevision = nextRevision, nextRevision
		advanceInferenceAuthorizationRevision(state, &item, mutation.AuthorizationToken)
		item.ETag = inferenceCredentialETag(item)
		if item.CurrentSecretVersion > 0 {
			secretVersion := state.CredentialSecretVersions[credentialSecretVersionKey(item.ID, item.CurrentSecretVersion)]
			secretVersion.AuthorizationToken = item.AuthorizationRevisionToken
			state.CredentialSecretVersions[credentialSecretVersionKey(item.ID, item.CurrentSecretVersion)] = secretVersion
		}
		state.Credentials[item.ID] = item
		state.CredentialCommandResults[mutation.CommandID] = cloneInferenceCredential(item)
		return true, nil
	case controlRotateCredential:
		item, ok := state.Credentials[mutation.VersionID]
		if !ok || item.Scope != mutation.Scope || !item.DeleteTime.IsZero() {
			return true, status.Error(codes.NotFound, "inference credential not found")
		}
		if mutation.ExpectedETag != "" && item.ETag != mutation.ExpectedETag {
			return true, status.Error(codes.Aborted, "inference credential etag precondition changed")
		}
		if item.AuthType == inference.CredentialAuthNone || item.Status == inference.ManagedCredentialRevoked {
			return true, status.Error(codes.FailedPrecondition, "inference credential cannot be rotated")
		}
		if mutation.CredentialSecret == nil || mutation.CredentialSecret.CredentialID != item.ID || mutation.CredentialSecret.Version != item.CurrentSecretVersion+1 || len(mutation.CredentialSecret.Ciphertext) == 0 || mutation.CredentialSecret.SecretCommitment == "" {
			return true, status.Error(codes.Aborted, "inference credential secret version changed")
		}
		secretVersion := cloneInferenceCredentialSecretVersion(*mutation.CredentialSecret)
		secretVersion.CreateRevision, secretVersion.CreateTime = nextRevision, mutation.At
		item.CurrentSecretVersion = secretVersion.Version
		item.SecretSuffix = credentialSecretSuffix(secretVersion.SecretCommitment)
		item.RotateTime, item.UpdateTime, item.UpdateRevision = mutation.At, mutation.At, nextRevision
		advanceInferenceAuthorizationRevision(state, &item, mutation.AuthorizationToken)
		item.ETag = inferenceCredentialETag(item)
		secretVersion.AuthorizationToken = item.AuthorizationRevisionToken
		state.CredentialSecretVersions[credentialSecretVersionKey(item.ID, secretVersion.Version)] = secretVersion
		state.Credentials[item.ID] = item
		state.CredentialCommandResults[mutation.CommandID] = cloneInferenceCredential(item)
		return true, nil
	case controlSetCredentialStatus:
		item, ok := state.Credentials[mutation.VersionID]
		if !ok || item.Scope != mutation.Scope || !item.DeleteTime.IsZero() {
			return true, status.Error(codes.NotFound, "inference credential not found")
		}
		if mutation.ExpectedETag != "" && item.ETag != mutation.ExpectedETag {
			return true, status.Error(codes.Aborted, "inference credential etag precondition changed")
		}
		if len(mutation.Reason) > 512 {
			return true, status.Error(codes.InvalidArgument, "inference credential status reason is too long")
		}
		if mutation.TargetCredentialStatus == inference.ManagedCredentialRevoked && mutation.Reason == "" {
			return true, status.Error(codes.InvalidArgument, "inference credential revocation reason is required")
		}
		switch mutation.TargetCredentialStatus {
		case inference.ManagedCredentialActive, inference.ManagedCredentialDisabled, inference.ManagedCredentialRevoked:
		default:
			return true, status.Error(codes.InvalidArgument, "unsupported inference credential status")
		}
		if item.Status == inference.ManagedCredentialRevoked && mutation.TargetCredentialStatus != inference.ManagedCredentialRevoked {
			return true, status.Error(codes.FailedPrecondition, "revoked inference credential cannot be reactivated")
		}
		if item.Status == mutation.TargetCredentialStatus {
			return true, status.Error(codes.FailedPrecondition, "inference credential already has the requested status")
		}
		item.Status, item.LastStatusReason = mutation.TargetCredentialStatus, mutation.Reason
		item.UpdateRevision, item.UpdateTime = nextRevision, mutation.At
		if item.Status == inference.ManagedCredentialRevoked {
			item.RevokeTime = mutation.At
		}
		advanceInferenceAuthorizationRevision(state, &item, mutation.AuthorizationToken)
		item.ETag = inferenceCredentialETag(item)
		state.Credentials[item.ID] = item
		state.CredentialCommandResults[mutation.CommandID] = cloneInferenceCredential(item)
		return true, nil
	case controlDeleteCredential:
		item, ok := state.Credentials[mutation.VersionID]
		if !ok || item.Scope != mutation.Scope {
			return true, status.Error(codes.NotFound, "inference credential not found")
		}
		if !item.DeleteTime.IsZero() {
			return true, status.Error(codes.NotFound, "inference credential not found")
		}
		if mutation.ExpectedETag != "" && item.ETag != mutation.ExpectedETag {
			return true, status.Error(codes.Aborted, "inference credential etag precondition changed")
		}
		if item.Status != inference.ManagedCredentialRevoked {
			return true, status.Error(codes.FailedPrecondition, "inference credential must be revoked before deletion")
		}
		if inferenceCredentialReferenced(*state, item.ID) {
			return true, status.Error(codes.FailedPrecondition, "inference credential is still referenced by an inference profile")
		}
		for version := uint64(1); version <= item.CurrentSecretVersion; version++ {
			delete(state.CredentialSecretVersions, credentialSecretVersionKey(item.ID, version))
		}
		item.CurrentSecretVersion, item.SecretSuffix = 0, ""
		item.DeleteTime, item.UpdateTime, item.UpdateRevision = mutation.At, mutation.At, nextRevision
		advanceInferenceAuthorizationRevision(state, &item, mutation.AuthorizationToken)
		item.ETag = inferenceCredentialETag(item)
		state.Credentials[item.ID] = item
		for commandID, result := range state.CredentialCommandResults {
			if result.ID == item.ID {
				state.CredentialCommandResults[commandID] = cloneInferenceCredential(item)
			}
		}
		state.CredentialCommandResults[mutation.CommandID] = cloneInferenceCredential(item)
		return true, nil
	default:
		return applyInferenceAuthorizationMutation(state, mutation, nextRevision)
	}
}

func validateInferenceCredentialInput(state inferenceControlState, item inference.InferenceCredential, secret []byte) error {
	if err := validateManagedRoot(item.ID, item.Scope, item.Key, item.DisplayName); err != nil {
		return err
	}
	if item.EndpointID == "" {
		return status.Error(codes.InvalidArgument, "inference credential endpoint_id is required")
	}
	endpoint, ok := state.Resources[item.EndpointID]
	if !ok || endpoint.Kind != inference.CatalogResourceEndpoint || endpoint.Scope != item.Scope || endpoint.ActiveVersionID == "" {
		return status.Error(codes.FailedPrecondition, "inference credential endpoint is unavailable")
	}
	version, ok := state.CatalogVersions[endpoint.ActiveVersionID]
	if !ok || version.Endpoint == nil || version.Lifecycle != "ACTIVE" || version.Readiness != "READY" {
		return status.Error(codes.FailedPrecondition, "inference credential endpoint version is unavailable")
	}
	if !endpointSupportsCredentialAuth(version.Endpoint.CredentialAuthTypes, item.AuthType) {
		return status.Error(codes.InvalidArgument, "inference credential auth type is not supported by the endpoint")
	}
	switch item.AuthType {
	case inference.CredentialAuthNone:
		if len(secret) != 0 {
			return status.Error(codes.InvalidArgument, "credential-free authentication cannot include secret_value")
		}
	case inference.CredentialAuthAPIKey, inference.CredentialAuthBearer, inference.CredentialAuthBasic:
		if err := validateCredentialSecret(secret); err != nil {
			return err
		}
	default:
		return status.Error(codes.InvalidArgument, "unsupported inference credential auth type")
	}
	return nil
}

func validateCredentialSecret(secret []byte) error {
	if len(secret) == 0 {
		return status.Error(codes.InvalidArgument, "credential secret_value is required")
	}
	if len(secret) > maximumInferenceCredentialSecretBytes {
		return status.Error(codes.ResourceExhausted, "credential secret_value exceeds the maximum size")
	}
	return nil
}

func endpointSupportsCredentialAuth(values []string, authType inference.CredentialAuthType) bool {
	if len(values) == 0 {
		return authType == inference.CredentialAuthNone
	}
	for _, value := range values {
		if strings.EqualFold(strings.TrimSpace(value), string(authType)) {
			return true
		}
	}
	return false
}

func (m *Module) encryptInferenceCredentialSecret(ctx context.Context, credentialID string, version uint64, secret []byte, at time.Time) (*inference.InferenceCredentialSecretVersion, error) {
	m.mu.Lock()
	enc := m.encryption
	m.mu.Unlock()
	if enc == nil || !enc.Enabled() {
		return nil, status.Error(codes.FailedPrecondition, "managed inference credentials require encryption at rest")
	}
	ciphertext, err := enc.EncryptRecord(ctx, secret, inferenceCredentialSecretAAD(credentialID, version))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "encrypt inference credential secret: %v", err)
	}
	return &inference.InferenceCredentialSecretVersion{CredentialID: credentialID, Version: version, Ciphertext: ciphertext, SecretCommitment: inferenceCredentialSecretCommitment(secret), CreateTime: at}, nil
}

func validateInferenceCredentialState(state inferenceControlState) error {
	seenKeys := map[string]bool{}
	for id, item := range state.Credentials {
		if id != item.ID || item.CreateRevision == 0 || item.UpdateRevision < item.CreateRevision || item.UpdateRevision > state.Revision || item.ETag != inferenceCredentialETag(item) {
			return fmt.Errorf("inference credential %s has invalid identity, revisions or etag", id)
		}
		if err := validateManagedRoot(item.ID, item.Scope, item.Key, item.DisplayName); err != nil {
			return fmt.Errorf("inference credential %s is invalid: %w", id, err)
		}
		key := scopeKey(item.Scope) + "\x00" + strings.ToLower(item.Key)
		if item.DeleteTime.IsZero() && seenKeys[key] {
			return fmt.Errorf("inference credential %s has a duplicate scope key", id)
		}
		if item.DeleteTime.IsZero() {
			seenKeys[key] = true
		}
		endpoint, ok := state.Resources[item.EndpointID]
		if !ok || endpoint.Kind != inference.CatalogResourceEndpoint || endpoint.Scope != item.Scope {
			return fmt.Errorf("inference credential %s has an invalid endpoint", id)
		}
		if item.DeleteTime.IsZero() && item.Status != inference.ManagedCredentialRevoked {
			version, ok := state.CatalogVersions[endpoint.ActiveVersionID]
			if !ok || version.Endpoint == nil || !endpointSupportsCredentialAuth(version.Endpoint.CredentialAuthTypes, item.AuthType) {
				return fmt.Errorf("inference credential %s is incompatible with its active endpoint version", id)
			}
		}
		switch item.Status {
		case inference.ManagedCredentialActive, inference.ManagedCredentialDisabled, inference.ManagedCredentialRevoked:
		default:
			return fmt.Errorf("inference credential %s has an invalid status", id)
		}
		if !validOpaqueInferenceAuthorizationToken(item.AuthorizationRevisionToken) || item.GlobalAuthorizationRevision == 0 || item.GlobalAuthorizationRevision > state.AuthorizationRevision {
			return fmt.Errorf("inference credential %s has an invalid authorization revision", id)
		}
		if item.Scope.SpaceID == "" {
			if item.SpaceAuthorizationRevision != 0 {
				return fmt.Errorf("system-scoped inference credential %s has a space authorization revision", id)
			}
		} else if item.SpaceAuthorizationRevision == 0 || item.SpaceAuthorizationRevision > state.SpaceAuthorizationRevisions[item.Scope.SpaceID] {
			return fmt.Errorf("inference credential %s has an invalid space authorization revision", id)
		}
		if !item.DeleteTime.IsZero() {
			if item.Status != inference.ManagedCredentialRevoked || item.CurrentSecretVersion != 0 || item.SecretSuffix != "" {
				return fmt.Errorf("deleted inference credential %s retains active state or secret metadata", id)
			}
			continue
		}
		switch item.AuthType {
		case inference.CredentialAuthNone:
			if item.CurrentSecretVersion != 0 || item.SecretSuffix != "" {
				return fmt.Errorf("credential-free inference credential %s retains secret metadata", id)
			}
		case inference.CredentialAuthAPIKey, inference.CredentialAuthBearer, inference.CredentialAuthBasic:
			if item.CurrentSecretVersion == 0 || item.SecretSuffix == "" {
				return fmt.Errorf("inference credential %s is missing its current secret version", id)
			}
			for version := uint64(1); version <= item.CurrentSecretVersion; version++ {
				secret, ok := state.CredentialSecretVersions[credentialSecretVersionKey(item.ID, version)]
				if !ok || secret.CredentialID != item.ID || secret.Version != version || secret.CreateRevision == 0 || secret.CreateRevision > state.Revision {
					return fmt.Errorf("inference credential %s has an invalid secret version %d", id, version)
				}
			}
		default:
			return fmt.Errorf("inference credential %s has an invalid auth type", id)
		}
	}
	for key, secret := range state.CredentialSecretVersions {
		item, ok := state.Credentials[secret.CredentialID]
		if !ok || !item.DeleteTime.IsZero() || key != credentialSecretVersionKey(secret.CredentialID, secret.Version) || secret.Version == 0 || secret.Version > item.CurrentSecretVersion {
			return fmt.Errorf("orphan inference credential secret version %s", key)
		}
	}
	if state.AuthorizationRevision == 0 {
		if state.AuthorizationRevisionToken != "" {
			return fmt.Errorf("inference authorization token exists without a revision")
		}
	} else if !validOpaqueInferenceAuthorizationToken(state.AuthorizationRevisionToken) {
		return fmt.Errorf("inference authorization revision token is invalid")
	}
	for spaceID, revision := range state.SpaceAuthorizationRevisions {
		if strings.TrimSpace(spaceID) == "" || revision == 0 || revision > state.AuthorizationRevision || !validOpaqueInferenceAuthorizationToken(state.SpaceAuthorizationTokens[spaceID]) {
			return fmt.Errorf("invalid inference space authorization revision for %s", spaceID)
		}
	}
	for spaceID := range state.SpaceAuthorizationTokens {
		if state.SpaceAuthorizationRevisions[spaceID] == 0 {
			return fmt.Errorf("orphan inference space authorization token for %s", spaceID)
		}
	}
	for commandID, result := range state.CredentialCommandResults {
		if strings.TrimSpace(commandID) == "" || state.AppliedCommands[commandID] == "" || result.ID == "" || result.ETag != inferenceCredentialETag(result) || !validOpaqueInferenceAuthorizationToken(result.AuthorizationRevisionToken) || result.GlobalAuthorizationRevision == 0 || result.GlobalAuthorizationRevision > state.AuthorizationRevision {
			return fmt.Errorf("invalid inference credential command result %s", commandID)
		}
	}
	return validateInferenceAuthorizationResourcesState(state)
}

func validateInferenceCredentialSecrets(ctx context.Context, state inferenceControlState, enc *encryption.Service) error {
	if len(state.CredentialSecretVersions) == 0 {
		return nil
	}
	if enc == nil || !enc.Enabled() {
		return fmt.Errorf("encrypted inference credential secrets require encryption at rest")
	}
	for key, version := range state.CredentialSecretVersions {
		if key != credentialSecretVersionKey(version.CredentialID, version.Version) || version.Version == 0 || len(version.Ciphertext) == 0 || version.SecretCommitment == "" || !validOpaqueInferenceAuthorizationToken(version.AuthorizationToken) || !encryption.IsEnvelope(version.Ciphertext) {
			return fmt.Errorf("inference credential secret version %s is invalid", key)
		}
		plain, err := enc.DecryptRecord(ctx, version.Ciphertext, inferenceCredentialSecretAAD(version.CredentialID, version.Version))
		if err != nil {
			return fmt.Errorf("decrypt inference credential secret version %s: %w", key, err)
		}
		digest := sha256.Sum256(plain)
		expected, err := hex.DecodeString(version.SecretCommitment)
		zeroCredentialBytes(plain)
		if err != nil || len(expected) != len(digest) || subtle.ConstantTimeCompare(expected, digest[:]) != 1 {
			return fmt.Errorf("inference credential secret version %s commitment mismatch", key)
		}
	}
	return nil
}

func advanceInferenceAuthorizationRevision(state *inferenceControlState, item *inference.InferenceCredential, token string) {
	global, space := advanceInferenceAuthorizationState(state, item.Scope, token)
	item.GlobalAuthorizationRevision = global
	item.SpaceAuthorizationRevision = space
	item.AuthorizationRevisionToken = token
}

func advanceInferenceAuthorizationState(state *inferenceControlState, scope inference.ResourceScope, token string) (uint64, uint64) {
	if !validOpaqueInferenceAuthorizationToken(token) {
		return 0, 0
	}
	state.AuthorizationRevision++
	state.AuthorizationRevisionToken = token
	spaceRevision := uint64(0)
	if scope.SpaceID != "" {
		state.SpaceAuthorizationRevisions[scope.SpaceID]++
		state.SpaceAuthorizationTokens[scope.SpaceID] = token
		spaceRevision = state.SpaceAuthorizationRevisions[scope.SpaceID]
	}
	return state.AuthorizationRevision, spaceRevision
}

func newOpaqueInferenceAuthorizationToken() (string, error) {
	value := make([]byte, 32)
	if _, err := rand.Read(value); err != nil {
		return "", status.Errorf(codes.Internal, "generate inference authorization revision: %v", err)
	}
	return hex.EncodeToString(value), nil
}

func validOpaqueInferenceAuthorizationToken(value string) bool {
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == 32
}

func inferenceCredentialETag(item inference.InferenceCredential) string {
	return inferenceControlHash(struct {
		ID, Key, DisplayName, EndpointID, AuthType, Status, Suffix, AuthorizationToken, StatusReason string
		Scope                                                                                        inference.ResourceScope
		CurrentSecretVersion, UpdateRevision                                                         uint64
		Labels                                                                                       map[string]string
		UpdateTime, RotateTime, RevokeTime, DeleteTime                                               time.Time
	}{item.ID, item.Key, item.DisplayName, item.EndpointID, string(item.AuthType), string(item.Status), item.SecretSuffix, item.AuthorizationRevisionToken, item.LastStatusReason, item.Scope, item.CurrentSecretVersion, item.UpdateRevision, item.Labels, item.UpdateTime, item.RotateTime, item.RevokeTime, item.DeleteTime})
}

func inferenceCredentialBindingFingerprint(item inference.InferenceCredential) string {
	return inferenceControlHash(struct {
		ID, EndpointID, AuthType string
		Scope                    inference.ResourceScope
	}{item.ID, item.EndpointID, string(item.AuthType), item.Scope})
}

func credentialSecretVersionKey(credentialID string, version uint64) string {
	return fmt.Sprintf("%s:%020d", credentialID, version)
}

func inferenceCredentialSecretAAD(credentialID string, version uint64) []byte {
	return []byte(fmt.Sprintf("inference-credential-secret:v1:%s:%d", credentialID, version))
}

func inferenceCredentialSecretCommitment(secret []byte) string {
	digest := sha256.Sum256(secret)
	return hex.EncodeToString(digest[:])
}

func credentialSecretSuffix(commitment string) string {
	if len(commitment) <= 8 {
		return commitment
	}
	return commitment[len(commitment)-8:]
}

func credentialSecretPlaceholder(item inference.InferenceCredential, secret *inference.InferenceCredentialSecretVersion) []byte {
	if item.AuthType == inference.CredentialAuthNone {
		return nil
	}
	if secret == nil {
		return nil
	}
	return []byte{1}
}

func inferenceCredentialReferenced(state inferenceControlState, credentialID string) bool {
	for _, version := range state.ProfileVersions {
		if version.Lifecycle == "RETIRED" || version.Lifecycle == "DELETED" {
			continue
		}
		for _, target := range version.RoutePolicy.OrderedTargets {
			if target.CredentialID == credentialID {
				return true
			}
		}
	}
	for _, grant := range state.CredentialGrants {
		if grant.CredentialID == credentialID && grant.State == inference.InferenceAuthorizationActive {
			return true
		}
	}
	return inferenceAttemptCredentialReferenced(state, credentialID)
}

func cloneInferenceCredential(item inference.InferenceCredential) inference.InferenceCredential {
	item.Labels = cloneControlLabels(item.Labels)
	return item
}

func cloneInferenceCredentialSecretVersion(item inference.InferenceCredentialSecretVersion) inference.InferenceCredentialSecretVersion {
	item.Ciphertext = append([]byte(nil), item.Ciphertext...)
	return item
}

func zeroCredentialBytes(value []byte) {
	for index := range value {
		value[index] = 0
	}
}
