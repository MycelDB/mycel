package cmd

import (
	"context"
	"strings"

	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	"github.com/google/uuid"
	"google.golang.org/grpc"
)

func daemonResolveDomainID(_ context.Context, conn grpc.ClientConnInterface, authCtx context.Context, spaceID string, domainRef string) (string, error) {
	client := clientv1.NewDomainServiceClient(conn)
	ref := strings.TrimSpace(domainRef)
	if ref == "" {
		ref = graphmodel.DefaultDomainKey
	}
	if _, err := uuid.Parse(ref); err == nil {
		res, err := client.GetDomain(authCtx, &clientv1.GetDomainRequest{SpaceId: spaceID, DomainId: ref})
		if err != nil {
			return "", err
		}
		return res.GetDomain().GetDomainId(), nil
	}
	res, err := client.GetDomain(authCtx, &clientv1.GetDomainRequest{SpaceId: spaceID, Key: ref})
	if err != nil {
		return "", err
	}
	return res.GetDomain().GetDomainId(), nil
}
