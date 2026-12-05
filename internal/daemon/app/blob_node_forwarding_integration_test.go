package app

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"image"
	"image/png"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	clusterpb "github.com/myceldb/mycel/internal/gen/mycel/cluster/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestCreateBlobNodeForwardsToTransactionHome(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	cluster := newOutcomeDaemonCluster(t)
	for _, node := range cluster {
		node.start(t)
	}
	cluster[0].waitReady(t, ctx)
	admin := cluster[0].login(t, ctx, "admin")
	spaceResult, err := adminv1.NewAdminSpaceServiceClient(cluster[0].conn).CreateSpace(admin, &adminv1.CreateSpaceRequest{
		Name: "blob-forwarding", OwnerUsername: "admin", DefaultDomainName: "Notes", DefaultDomainKey: "notes",
	})
	if err != nil {
		t.Fatal(err)
	}
	space, domain := spaceResult.GetSpace().GetSpaceId(), spaceResult.GetDefaultDomainId()
	password := outcomeTestPassword
	if _, err := adminv1.NewAdminPrincipalServiceClient(cluster[0].conn).CreatePrincipal(admin, &adminv1.CreatePrincipalRequest{
		Username: "other", Password: &password, Type: commonv1.PrincipalType_PRINCIPAL_TYPE_HUMAN, LoginEnabled: true,
	}); err != nil {
		t.Fatal(err)
	}
	leader, err := cluster[0].graphLeader(admin)
	if err != nil || leader < 1 || leader > len(cluster) {
		t.Fatalf("graph leader = %d, %v", leader, err)
	}
	home, ingress := cluster[leader-1], cluster[leader%len(cluster)]
	home.waitReady(t, ctx)
	ingress.waitReady(t, ctx)
	homeCtx, ingressCtx := home.login(t, ctx, "admin"), ingress.login(t, ctx, "admin")
	opened, err := clientv1.NewSessionServiceClient(home.conn).OpenSession(homeCtx, &clientv1.OpenSessionRequest{SpaceId: space, DomainId: domain})
	if err != nil {
		t.Fatal(err)
	}
	transactions := clientv1.NewTransactionServiceClient(ingress.conn)
	started, err := transactions.BeginTransaction(ingressCtx, &clientv1.BeginTransactionRequest{
		SessionId: opened.GetSession().GetSessionId(), Mode: clientv1.TransactionMode_TRANSACTION_MODE_READ_WRITE,
	})
	if err != nil {
		t.Fatal(err)
	}
	tx := started.GetTransaction().GetTransactionId()
	if !strings.HasPrefix(tx, fmt.Sprintf("tx.%d.", home.id)) || ingress.id == home.id {
		t.Fatalf("remote transaction home was not established (home=%d, ingress=%d)", home.id, ingress.id)
	}

	remoteGraph, homeGraph := clientv1.NewGraphServiceClient(ingress.conn), clientv1.NewGraphServiceClient(home.conn)
	blobs := clientv1.NewBlobServiceClient(home.conn)
	assertAbsent := func(t *testing.T, node string, data []byte) {
		t.Helper()
		if res, err := homeGraph.GetNode(homeCtx, &clientv1.GetNodeRequest{TransactionId: tx, NodeId: node}); res != nil || status.Code(err) != codes.NotFound {
			t.Fatalf("failed upload left a graph node: %v, %v", res != nil, err)
		}
		if res, err := blobs.GetBlob(homeCtx, &clientv1.GetBlobRequest{SpaceId: space, DomainId: domain, BlobId: blobForwardingDigest(data)}); res != nil || status.Code(err) != codes.NotFound {
			t.Fatalf("failed upload left a payload: %v, %v", res != nil, err)
		}
	}
	for _, tt := range []struct {
		name   string
		caller context.Context
		tx     string
		code   codes.Code
	}{
		{"invalid transaction id", ingressCtx, "tx.invalid.id", codes.InvalidArgument},
		{"unknown home", ingressCtx, "tx.4." + uuid.NewString(), codes.Unavailable},
		{"anonymous", ctx, tx, codes.Unauthenticated},
		{"not transaction owner", ingress.login(t, ctx, "other"), tx, codes.PermissionDenied},
	} {
		t.Run(tt.name, func(t *testing.T) {
			node, data := uuid.NewString(), []byte(tt.name)
			res, err := uploadForwardedFixtureBlob(tt.caller, remoteGraph, tt.tx, node, data)
			if res != nil || status.Code(err) != tt.code {
				t.Fatalf("upload response = %v, %v; want %v", res != nil, err, tt.code)
			}
			assertAbsent(t, node, data)
		})
	}
	assertBlobBackendRejectsMisrouting(t, ctx, homeCtx, home, ingress, tx)
	for _, interrupt := range []bool{false, true} {
		node := uuid.NewString()
		data := bytes.Repeat([]byte{byte(1)}, 1024*1024)
		call, abort := context.WithCancel(ingressCtx)
		defer abort()
		stream, err := remoteGraph.CreateBlobNode(call)
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(blobForwardingMetadata(tx, node)); err != nil {
			t.Fatal(err)
		}
		if err := sendFixtureBlobChunks(stream, data); err != nil {
			t.Fatal(err)
		}
		if interrupt {
			// Reset a stream with content in flight, without half-closing it.
			abort()
			if err := stream.RecvMsg(&clientv1.CreateBlobNodeResponse{}); status.Code(err) != codes.Canceled {
				t.Fatalf("canceled upload = %v", err)
			}
		} else {
			if err := stream.Send(blobForwardingMetadata(tx, node)); err != nil {
				t.Fatal(err)
			}
			if res, err := stream.CloseAndRecv(); res != nil || status.Code(err) != codes.InvalidArgument {
				t.Fatalf("interrupted upload = %v, %v", res != nil, err)
			}
			abort()
		}
		assertAbsent(t, node, data)
	}

	// Use the attachment path for a small image and a multi-megabyte stream.
	var imageBytes bytes.Buffer
	if err := png.Encode(&imageBytes, image.NewRGBA(image.Rect(0, 0, 8, 8))); err != nil {
		t.Fatal(err)
	}
	small := imageBytes.Bytes()
	direct, err := uploadForwardedFixtureBlob(homeCtx, homeGraph, tx, uuid.NewString(), small)
	if err != nil {
		t.Fatal(err)
	}
	large := append(bytes.Clone(small), bytes.Repeat([]byte("upload-fixture"), 384*1024)...)
	if len(large) <= 4*1024*1024 {
		t.Fatal("large upload must exceed the default unary gRPC receive limit")
	}
	for _, data := range [][]byte{small, large} {
		node := uuid.NewString()
		res, err := uploadForwardedFixtureBlob(ingressCtx, remoteGraph, tx, node, data)
		if err != nil {
			t.Fatal(err)
		}
		meta := res.GetBlob()
		if len(data) == len(small) && !proto.Equal(meta, direct.GetBlob()) {
			t.Fatal("forwarded image metadata differs from the direct upload")
		}
		if meta.GetSizeBytes() != int64(len(data)) || meta.GetBlobId() != blobForwardingDigest(data) || meta.GetMimeType() != "image/png" || meta.GetOriginalFilename() != "fixture.png" || res.GetNode().GetNodeId() != node {
			t.Fatalf("wrong upload result (size %d, mime %q)", meta.GetSizeBytes(), meta.GetMimeType())
		}
		got, err := homeGraph.GetNode(homeCtx, &clientv1.GetNodeRequest{TransactionId: tx, NodeId: node})
		if err != nil || got.GetNode().GetPayload().GetFields()["blob_id"].GetStringValue() != meta.GetBlobId() {
			t.Fatalf("home transaction did not stage the uploaded node: %v", err)
		}
		download, err := blobs.DownloadBlob(homeCtx, &clientv1.DownloadBlobRequest{SpaceId: space, DomainId: domain, BlobId: meta.GetBlobId()})
		if err != nil {
			t.Fatal(err)
		}
		hash := sha256.New()
		for {
			frame, err := download.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			_, _ = hash.Write(frame.GetChunk())
		}
		if hex.EncodeToString(hash.Sum(nil)) != meta.GetBlobId() {
			t.Fatal("download from home differs from uploaded content")
		}
	}
	commit, err := transactions.CommitTransaction(ingressCtx, &clientv1.CommitTransactionRequest{TransactionId: tx})
	if err != nil || commit.GetCommit().GetOperationCount() != 3 {
		t.Fatalf("expected exactly three graph operations after successful uploads: %d, %v", commit.GetCommit().GetOperationCount(), err)
	}
}

func assertBlobBackendRejectsMisrouting(t *testing.T, ctx, homeCtx context.Context, home, ingress *outcomeDaemon, tx string) {
	t.Helper()
	view, err := adminv1.NewAdminClusterServiceClient(home.conn).GetClusterStatus(homeCtx, &adminv1.GetClusterStatusRequest{})
	if err != nil || view.GetCluster().GetClusterId() == "" {
		t.Fatalf("read home cluster identity: %v", err)
	}
	wrongMetadata, err := proto.Marshal(&clientv1.CreateBlobNodeMetadata{TransactionId: fmt.Sprintf("tx.%d.%s", ingress.id, uuid.NewString())})
	if err != nil {
		t.Fatal(err)
	}
	wrongDestination := uint64(1 + 2 + 3 - home.id - ingress.id)
	for _, tt := range []struct {
		name  string
		token string
		depth string
		edit  func(*clusterpb.ForwardCreateBlobNodeStart)
		code  codes.Code
	}{
		{"backend without token", "", "1", nil, codes.Unauthenticated},
		{"extra route hop", outcomeTestBackendToken, "2", nil, codes.FailedPrecondition},
		{"different cluster", outcomeTestBackendToken, "1", func(s *clusterpb.ForwardCreateBlobNodeStart) { s.ClusterId = "different" }, codes.PermissionDenied},
		{"wrong destination", outcomeTestBackendToken, "1", func(s *clusterpb.ForwardCreateBlobNodeStart) { s.TargetNodeId = wrongDestination }, codes.FailedPrecondition},
		{"metadata belongs to different home", outcomeTestBackendToken, "1", func(s *clusterpb.ForwardCreateBlobNodeStart) { s.Metadata = wrongMetadata }, codes.FailedPrecondition},
	} {
		t.Run(tt.name, func(t *testing.T) {
			payload, err := proto.Marshal(&clientv1.CreateBlobNodeMetadata{TransactionId: tx})
			if err != nil {
				t.Fatal(err)
			}
			start := &clusterpb.ForwardCreateBlobNodeStart{
				ProtocolVersion: clusterpb.ClusterProtocolVersion_CLUSTER_PROTOCOL_VERSION_V1,
				ClusterId:       view.GetCluster().GetClusterId(), RequesterNodeId: uint64(ingress.id), TargetNodeId: uint64(home.id),
				Principal: &clusterpb.ForwardedPrincipal{PrincipalId: "fixture-caller"}, Metadata: payload,
			}
			if tt.edit != nil {
				tt.edit(start)
			}
			call := metadata.AppendToOutgoingContext(ctx, "mycel-cluster-token", tt.token, "x-mycel-route-depth", tt.depth, "x-mycel-forwarded-from", fmt.Sprint(ingress.id))
			stream, err := clusterpb.NewClusterBackendServiceClient(home.conn).ForwardCreateBlobNode(call)
			if err != nil {
				t.Fatal(err)
			}
			err = stream.Send(&clusterpb.ForwardCreateBlobNodeRequest{Part: &clusterpb.ForwardCreateBlobNodeRequest_Start{Start: start}})
			if err == nil {
				_, err = stream.CloseAndRecv()
			} else if errors.Is(err, io.EOF) {
				err = stream.RecvMsg(&clusterpb.ForwardCreateBlobNodeResponse{})
			}
			if status.Code(err) != tt.code {
				t.Fatalf("code = %v, want %v: %v", status.Code(err), tt.code, err)
			}
		})
	}
}

func blobForwardingDigest(data []byte) string {
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}

func blobForwardingMetadata(tx, node string) *clientv1.CreateBlobNodeRequest {
	return &clientv1.CreateBlobNodeRequest{Part: &clientv1.CreateBlobNodeRequest_Metadata{Metadata: &clientv1.CreateBlobNodeMetadata{
		TransactionId: tx, NodeId: &node, OriginalFilename: "fixture.png", DeclaredMimeType: "image/png", Labels: []string{"Attachment"},
	}}}
}

func uploadForwardedFixtureBlob(ctx context.Context, api clientv1.GraphServiceClient, tx, node string, data []byte) (*clientv1.CreateBlobNodeResponse, error) {
	stream, err := api.CreateBlobNode(ctx)
	if err != nil {
		return nil, err
	}
	if err = stream.Send(blobForwardingMetadata(tx, node)); err == nil {
		err = sendFixtureBlobChunks(stream, data)
	}
	if errors.Is(err, io.EOF) {
		return nil, stream.RecvMsg(&clientv1.CreateBlobNodeResponse{})
	}
	if err != nil {
		return nil, err
	}
	return stream.CloseAndRecv()
}

func sendFixtureBlobChunks(stream clientv1.GraphService_CreateBlobNodeClient, data []byte) error {
	for start := 0; start < len(data); {
		end := min(start+64*1024, len(data))
		if err := stream.Send(&clientv1.CreateBlobNodeRequest{Part: &clientv1.CreateBlobNodeRequest_Chunk{Chunk: data[start:end]}}); err != nil {
			return err
		}
		start = end
	}
	return nil
}
