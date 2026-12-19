package wms

import (
	"context"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/alpcakin/mini-mes/internal/wms/wmspb"
)

// TestClientAndServer sends real gRPC calls through a connection in memory.
func TestClientAndServer(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	wmspb.RegisterLotServiceServer(srv, &Server{Blocked: map[string]bool{"LOT-9": true}})
	go srv.Serve(lis) //nolint:errcheck
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	c := NewClient(wmspb.NewLotServiceClient(conn))

	for lot, want := range map[string]bool{"LOT-1": true, "LOT-9": false, "BAD-3": false} {
		res, err := c.Check(context.Background(), lot)
		if err != nil || res.Approved != want {
			t.Errorf("Check(%s) = %+v, %v; want approved = %v", lot, res, err, want)
		}
	}
}
