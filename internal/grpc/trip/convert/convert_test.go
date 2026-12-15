package convert

import (
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/whxtelyy/template/internal/domain/trip"
	pb "github.com/whxtelyy/template/internal/generated/trip/v1"
)

func TestCreateValidation(t *testing.T) {
	valid := func() *pb.CreateTripRequest {
		return &pb.CreateTripRequest{UserId: uuid.NewString(), DriverId: uuid.NewString(), StartPoint: &pb.Coordinates{}, EndPoint: &pb.Coordinates{}}
	}
	for _, tc := range []struct {
		name   string
		mutate func(*pb.CreateTripRequest)
	}{
		{"user", func(p *pb.CreateTripRequest) { p.UserId = "invalid" }},
		{"driver", func(p *pb.CreateTripRequest) { p.DriverId = uuid.Nil.String() }},
		{"start", func(p *pb.CreateTripRequest) { p.StartPoint = nil }},
		{"end", func(p *pb.CreateTripRequest) { p.EndPoint = nil }},
		{"nan", func(p *pb.CreateTripRequest) { p.StartPoint.Latitude = math.NaN() }},
		{"inf", func(p *pb.CreateTripRequest) { p.EndPoint.Longitude = math.Inf(1) }},
		{"range", func(p *pb.CreateTripRequest) { p.StartPoint.Latitude = 91 }},
		{"price", func(p *pb.CreateTripRequest) { p.Price = -1 }},
	} {
		t.Run(tc.name, func(t *testing.T) { p := valid(); tc.mutate(p); _, err := Create(p); require.Error(t, err) })
	}
	_, err := Create(nil)
	require.Error(t, err)
	p := valid()
	r, err := Create(p)
	require.NoError(t, err)
	require.Zero(t, r.Price)
	require.Equal(t, p.UserId, r.UserID.String())
}

func TestTimesAndPositions(t *testing.T) {
	for _, p := range []*timestamppb.Timestamp{nil, {Seconds: 253402300800}, timestamppb.New(time.Time{}), {Nanos: -1}} {
		_, err := Time(p)
		require.Error(t, err)
	}
	epoch, err := Time(&timestamppb.Timestamp{})
	require.NoError(t, err)
	require.Equal(t, time.Unix(0, 0).UTC(), epoch)
	_, err = Position(nil)
	require.Error(t, err)
	p := &pb.AddPositionRequest{TripId: uuid.NewString(), Coordinates: &pb.Coordinates{}, RecordedAt: timestamppb.Now()}
	d, err := Position(p)
	require.NoError(t, err)
	out := ProtoPosition(d)
	require.Equal(t, p.TripId, out.GetTripId())
	require.True(t, p.RecordedAt.AsTime().Equal(out.RecordedAt.AsTime()))
	p.RecordedAt = nil
	_, err = Position(p)
	require.Error(t, err)
}

func TestTripMapping(t *testing.T) {
	for _, status := range []string{domain.StatusActive, domain.StatusCompleted, "unknown"} {
		at := time.Now().UTC()
		id := uuid.New()
		trip := domain.Trip{ID: id, Status: status, Price: math.MaxInt64, StartedAt: at, FinishedAt: &at, LastPositionAt: &at}
		p := Trip(trip)
		require.Equal(t, id.String(), p.Id)
		require.Equal(t, int64(math.MaxInt64), p.Price)
		require.Equal(t, at, p.StartedAt.AsTime())
		require.Equal(t, at, p.FinishedAt.AsTime())
		require.Equal(t, at, p.LastPositionAt.AsTime())
		switch status {
		case domain.StatusActive:
			require.Equal(t, pb.TripStatus_TRIP_STATUS_ACTIVE, p.Status)
		case domain.StatusCompleted:
			require.Equal(t, pb.TripStatus_TRIP_STATUS_COMPLETED, p.Status)
		default:
			require.Equal(t, pb.TripStatus_TRIP_STATUS_UNSPECIFIED, p.Status)
		}
	}
	p := Trip(domain.Trip{})
	require.Nil(t, p.StartedAt)
	require.Nil(t, p.FinishedAt)
	require.Nil(t, p.LastPositionAt)
}
