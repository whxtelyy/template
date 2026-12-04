package convert

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/whxtelyy/template/internal/domain/trip"
	pb "github.com/whxtelyy/template/internal/generated/trip/v1"
	"github.com/whxtelyy/template/internal/usecase/trip/create"
)

func Invalid(field string) error {
	return &domain.ValidationError{Field: field, Reason: "missing or invalid value"}
}

func ID(value string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, Invalid("id")
	}
	return id, nil
}

func Coordinates(p *pb.Coordinates) (domain.Coordinates, error) {
	if p == nil {
		return domain.Coordinates{}, Invalid("coordinates")
	}
	point := domain.Coordinates{Latitude: p.GetLatitude(), Longitude: p.GetLongitude()}
	return point, point.Validate("coordinates")
}

func Time(p *timestamppb.Timestamp) (time.Time, error) {
	if p == nil || p.CheckValid() != nil {
		return time.Time{}, Invalid("timestamp")
	}
	at := p.AsTime()
	if at.IsZero() {
		return time.Time{}, Invalid("timestamp")
	}
	return at, nil
}

func Create(p *pb.CreateTripRequest) (create.Request, error) {
	if p == nil {
		return create.Request{}, Invalid("request")
	}
	user, err := ID(p.GetUserId())
	if err != nil {
		return create.Request{}, err
	}
	driver, err := ID(p.GetDriverId())
	if err != nil {
		return create.Request{}, err
	}
	start, err := Coordinates(p.GetStartPoint())
	if err != nil {
		return create.Request{}, err
	}
	end, err := Coordinates(p.GetEndPoint())
	if err != nil {
		return create.Request{}, err
	}
	if p.GetPrice() < 0 {
		return create.Request{}, Invalid("price")
	}
	return create.Request{UserID: user, DriverID: driver, StartPoint: start, EndPoint: end, Price: p.GetPrice()}, nil
}

func Position(p *pb.AddPositionRequest) (domain.Position, error) {
	if p == nil {
		return domain.Position{}, Invalid("request")
	}
	id, err := ID(p.GetTripId())
	if err != nil {
		return domain.Position{}, err
	}
	point, err := Coordinates(p.GetCoordinates())
	if err != nil {
		return domain.Position{}, err
	}
	at, err := Time(p.GetRecordedAt())
	if err != nil {
		return domain.Position{}, err
	}
	return domain.Position{TripID: id, Coordinates: point, RecordedAt: at}, nil
}

func timestamp(at time.Time) *timestamppb.Timestamp {
	if at.IsZero() {
		return nil
	}
	p := timestamppb.New(at)
	if p.CheckValid() != nil {
		return nil
	}
	return p
}

func pointerTime(at *time.Time) *timestamppb.Timestamp {
	if at == nil {
		return nil
	}
	return timestamp(*at)
}

func Point(p domain.Coordinates) *pb.Coordinates {
	return &pb.Coordinates{Latitude: p.Latitude, Longitude: p.Longitude}
}

func Trip(t domain.Trip) *pb.Trip {
	status := pb.TripStatus_TRIP_STATUS_UNSPECIFIED
	switch t.Status {
	case domain.StatusActive:
		status = pb.TripStatus_TRIP_STATUS_ACTIVE
	case domain.StatusCompleted:
		status = pb.TripStatus_TRIP_STATUS_COMPLETED
	}
	return &pb.Trip{Id: t.ID.String(), UserId: t.UserID.String(), DriverId: t.DriverID.String(), StartPoint: Point(t.StartPoint), EndPoint: Point(t.EndPoint), Price: t.Price, Status: status, StartedAt: timestamp(t.StartedAt), FinishedAt: pointerTime(t.FinishedAt), LastPositionAt: pointerTime(t.LastPositionAt)}
}

func ProtoPosition(p domain.Position) *pb.Position {
	return &pb.Position{Id: p.ID, TripId: p.TripID.String(), Coordinates: Point(p.Coordinates), RecordedAt: timestamp(p.RecordedAt)}
}
