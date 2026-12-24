package positions

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"time"

	"github.com/google/uuid"

	domain "github.com/whxtelyy/template/internal/domain/trip"
	api "github.com/whxtelyy/template/internal/generated"
	"github.com/whxtelyy/template/internal/http/trip/shared"
)

type Handler struct {
	uc     usecase
	logger *slog.Logger
}

func New(uc usecase, logger *slog.Logger) *Handler { return &Handler{uc: uc, logger: logger} }

func decode(r *http.Request, id uuid.UUID) (domain.Position, error) {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		return domain.Position{}, errors.New("Content-Type must be application/json")
	}
	// Pointers distinguish missing/null fields from valid zero coordinates.
	var body struct {
		Latitude, Longitude *float64
		RecordedAt          *time.Time
	}
	d := json.NewDecoder(r.Body)
	var coordinates json.RawMessage
	if err := decodeObject(d, map[string]any{"coordinates": &coordinates, "recorded_at": &body.RecordedAt}); err != nil {
		return domain.Position{}, errors.New("invalid position JSON or timestamp")
	}
	if err := decodeObject(json.NewDecoder(bytes.NewReader(coordinates)), map[string]any{
		"latitude": &body.Latitude, "longitude": &body.Longitude,
	}); err != nil {
		return domain.Position{}, errors.New("invalid coordinates JSON")
	}
	if body.Latitude == nil || body.Longitude == nil || body.RecordedAt == nil {
		return domain.Position{}, errors.New("coordinates and recorded_at are required and cannot be null")
	}
	var extra any
	if err := d.Decode(&extra); !errors.Is(err, io.EOF) {
		return domain.Position{}, errors.New("expected exactly one JSON object")
	}
	return domain.Position{TripID: id, Coordinates: domain.Coordinates{Latitude: *body.Latitude, Longitude: *body.Longitude}, RecordedAt: *body.RecordedAt}, nil
}

// Decode keys as tokens: struct decoding is case insensitive, even with
// DisallowUnknownFields. Reject duplicates after JSON unescaping as well.
func decodeObject(d *json.Decoder, fields map[string]any) error {
	token, err := d.Token()
	if err != nil || token != json.Delim('{') {
		return errors.New("expected JSON object")
	}
	seen := make(map[string]bool, len(fields))
	for d.More() {
		token, err := d.Token()
		if err != nil {
			return err
		}
		key, ok := token.(string)
		dst, allowed := fields[key]
		if !ok || !allowed || seen[key] {
			return errors.New("unknown or duplicate JSON field")
		}
		seen[key] = true
		if err := d.Decode(dst); err != nil {
			return err
		}
	}
	_, err = d.Token() // closing brace; the decoder verifies the delimiter.
	return err
}

func (h *Handler) Save(w http.ResponseWriter, r *http.Request, id uuid.UUID) {
	p, err := decode(r, id)
	if err != nil {
		shared.WriteServiceError(w, r, &domain.ValidationError{Field: "body", Reason: err.Error()}, h.logger)
		return
	}
	saved, err := h.uc.Save(r.Context(), p)
	if err != nil {
		shared.WriteServiceError(w, r, err, h.logger)
		return
	}
	shared.WriteJSON(w, http.StatusCreated, toAPI(saved))
}

func (h *Handler) List(w http.ResponseWriter, r *http.Request, id uuid.UUID) {
	positions, err := h.uc.List(r.Context(), id, domain.PositionFilter{})
	if err != nil {
		shared.WriteServiceError(w, r, err, h.logger)
		return
	}
	result := make([]api.TripPosition, 0, len(positions))
	for _, p := range positions {
		result = append(result, toAPI(p))
	}
	shared.WriteJSON(w, http.StatusOK, api.TripPositionsResponse{Positions: result})
}

func toAPI(p domain.Position) api.TripPosition {
	return api.TripPosition{Id: p.ID, TripId: p.TripID, Coordinates: api.Coordinates{Latitude: p.Coordinates.Latitude, Longitude: p.Coordinates.Longitude}, RecordedAt: p.RecordedAt}
}
