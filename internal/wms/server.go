package wms

import (
	"context"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/alpcakin/mini-mes/internal/sim"
	"github.com/alpcakin/mini-mes/internal/wms/wmspb"
)

// Server is the simulated WMS. A lot is approved unless its name starts with
// "BAD-" or it is in Blocked.
type Server struct {
	wmspb.UnimplementedLotServiceServer
	Faults  *sim.Faults
	Blocked map[string]bool
}

// CheckLot answers one request. The faults can make it slow or fail.
func (s *Server) CheckLot(ctx context.Context, req *wmspb.CheckLotRequest) (*wmspb.CheckLotResponse, error) {
	if req.GetLot() == "" {
		return nil, status.Error(codes.InvalidArgument, "lot is empty")
	}
	if s.Faults != nil && s.Faults.Apply(ctx.Done()) {
		return nil, status.Error(codes.Unavailable, "simulated failure")
	}
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if strings.HasPrefix(req.GetLot(), "BAD-") || s.Blocked[req.GetLot()] {
		return &wmspb.CheckLotResponse{Reason: "lot failed the incoming inspection"}, nil
	}
	return &wmspb.CheckLotResponse{Approved: true}, nil
}
