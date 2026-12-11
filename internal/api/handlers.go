package api

import (
	"encoding/json"
	"net/http"

	"github.com/Shashwat-tank/hookpost/internal/apierr"
	"github.com/Shashwat-tank/hookpost/internal/delivery"
)

func (s *Server) createEvent(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Type string          `json:"type"`
		Data json.RawMessage `json:"data"`
	}
	if err := decode(r, &in); err != nil {
		writeError(w, err)
		return
	}
	e, err := s.cfg.Store.CreateEvent(r.Context(), in.Type, in.Data)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, e)
}

func (s *Server) listEvents(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	out, more, err := s.cfg.Store.ListEvents(r.Context(), limit(r), q.Get("type"), q.Get("starting_after"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, list{Object: "list", Data: out, HasMore: more})
}

func (s *Server) getEvent(w http.ResponseWriter, r *http.Request) {
	e, err := s.cfg.Store.GetEvent(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, e)
}

func (s *Server) replayEvent(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Endpoint string `json:"endpoint"`
	}
	if err := decode(r, &in); err != nil {
		writeError(w, err)
		return
	}
	n, err := s.cfg.Store.ReplayEvent(r.Context(), r.PathValue("id"), in.Endpoint)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"event": r.PathValue("id"), "deliveries_queued": n})
}

func (s *Server) createEndpoint(w http.ResponseWriter, r *http.Request) {
	var in struct {
		URL         string   `json:"url"`
		Description string   `json:"description"`
		EventTypes  []string `json:"event_types"`
	}
	if err := decode(r, &in); err != nil {
		writeError(w, err)
		return
	}
	e, err := s.cfg.Store.CreateEndpoint(r.Context(), in.URL, in.Description, in.EventTypes)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, e)
}

func (s *Server) listEndpoints(w http.ResponseWriter, r *http.Request) {
	out, err := s.cfg.Store.ListEndpoints(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, list{Object: "list", Data: out})
}

func (s *Server) getEndpoint(w http.ResponseWriter, r *http.Request) {
	e, err := s.cfg.Store.GetEndpoint(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, e)
}

func (s *Server) protected(id string) bool {
	return s.cfg.Demo != nil && s.cfg.Demo.isDemoEndpoint(id)
}

func (s *Server) updateEndpoint(w http.ResponseWriter, r *http.Request) {
	var p delivery.EndpointPatch
	if err := decode(r, &p); err != nil {
		writeError(w, err)
		return
	}
	if s.protected(r.PathValue("id")) && (p.URL != nil || p.EventTypes != nil) {
		writeError(w, apierr.BadRequest("demo endpoints can be enabled or disabled, not edited"))
		return
	}
	e, err := s.cfg.Store.UpdateEndpoint(r.Context(), r.PathValue("id"), p)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, e)
}

func (s *Server) deleteEndpoint(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if s.protected(id) {
		writeError(w, apierr.BadRequest("demo endpoints can't be deleted"))
		return
	}
	if err := s.cfg.Store.DeleteEndpoint(r.Context(), id); err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "object": "endpoint", "deleted": true})
}

func (s *Server) rotateSecret(w http.ResponseWriter, r *http.Request) {
	if s.protected(r.PathValue("id")) {
		writeError(w, apierr.BadRequest("demo endpoint secrets can't be rotated from the public demo"))
		return
	}
	e, err := s.cfg.Store.RotateSecret(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, e)
}

func (s *Server) listDeliveries(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	out, more, err := s.cfg.Store.ListDeliveries(r.Context(), delivery.DeliveryFilter{
		Event: q.Get("event"), Endpoint: q.Get("endpoint"), Status: q.Get("status"),
		StartingAfter: q.Get("starting_after"), Limit: limit(r),
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, list{Object: "list", Data: out, HasMore: more})
}

func (s *Server) getDelivery(w http.ResponseWriter, r *http.Request) {
	d, err := s.cfg.Store.GetDelivery(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, d)
}

func (s *Server) retryDelivery(w http.ResponseWriter, r *http.Request) {
	d, err := s.cfg.Store.RetryDelivery(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, d)
}

func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	st, err := s.cfg.Store.Stats(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, st)
}
