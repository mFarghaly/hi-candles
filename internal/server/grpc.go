package server

import (
	"fmt"
	"log/slog"

	candlesv1 "github.com/mfarghaly/hi-candles/gen/candles/v1"
	"github.com/mfarghaly/hi-candles/internal/domain"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// GRPCServer implements the candles.v1.CandleService gRPC service.
type GRPCServer struct {
	candlesv1.UnimplementedCandleServiceServer
	subMgr *SubscriptionManager
	logger *slog.Logger
}

// NewGRPCServer creates a gRPC service backed by the given SubscriptionManager.
func NewGRPCServer(subMgr *SubscriptionManager, logger *slog.Logger) *GRPCServer {
	return &GRPCServer{
		subMgr: subMgr,
		logger: logger.With("component", "grpc_server"),
	}
}

// Register adds the CandleService to a gRPC server.
func (s *GRPCServer) Register(srv *grpc.Server) {
	candlesv1.RegisterCandleServiceServer(srv, s)
}

// Subscribe implements candles.v1.CandleServiceServer.
func (s *GRPCServer) Subscribe(
	req *candlesv1.SubscribeRequest,
	stream grpc.ServerStreamingServer[candlesv1.SubscribeResponse],
) error {
	instruments, err := validateInstruments(req.GetInstruments())
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "%v", err)
	}

	ctx := stream.Context()
	ch, cancel := s.subMgr.Subscribe(ctx, instruments)
	defer cancel()

	s.logger.Info("client subscribed", "instruments", instruments)

	for {
		select {
		case <-ctx.Done():
			s.logger.Info("client disconnected")
			return nil
		case candle, ok := <-ch:
			if !ok {
				return nil
			}
			resp := candleToProto(candle)
			if err := stream.Send(resp); err != nil {
				return err
			}
		}
	}
}

func validateInstruments(raw []string) ([]domain.Instrument, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("at least one instrument is required")
	}

	instruments := make([]domain.Instrument, 0, len(raw))
	for _, r := range raw {
		inst, err := domain.ParseInstrument(r)
		if err != nil {
			return nil, err
		}
		instruments = append(instruments, inst)
	}
	return instruments, nil
}

func candleToProto(c domain.Candle) *candlesv1.SubscribeResponse {
	return &candlesv1.SubscribeResponse{
		Instrument: string(c.Instrument),
		Open:       c.Open,
		High:       c.High,
		Low:        c.Low,
		Close:      c.Close,
		Volume:     c.Volume,
		OpenTime:   timestamppb.New(c.OpenTime),
		CloseTime:  timestamppb.New(c.CloseTime),
		IsClosed:   c.IsClosed,
	}
}
