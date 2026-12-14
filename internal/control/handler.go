package control

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strings"

	"github.com/c25423/sing-box-mock-api/internal/fault"
	"github.com/c25423/sing-box-mock-api/internal/state"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// IsLoopbackListenAddr reports whether listenAddr binds strictly to a loopback host.
// Non-loopback bindings (such as 0.0.0.0:9091, :9091, or LAN IPs) return false.
func IsLoopbackListenAddr(listenAddr string) bool {
	host := listenAddr
	if h, _, err := net.SplitHostPort(listenAddr); err == nil {
		host = h
	}
	host = strings.TrimSpace(strings.Trim(host, "[]"))
	if strings.EqualFold(host, "localhost") {
		return true
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	return addr.IsLoopback()
}

// Options configures the /_mock/* HTTP control API handler.
type Options struct {
	Engine     *state.StateEngine
	Faults     *fault.Store
	MockSecret string
}

// Handler serves the /_mock/* JSON control API and self-contained HTML panel.
type Handler struct {
	engine     *state.StateEngine
	faults     *fault.Store
	mockSecret string
}

// NewHandler creates a control Handler.
func NewHandler(opts Options) *Handler {
	return &Handler{
		engine:     opts.Engine,
		faults:     opts.Faults,
		mockSecret: opts.MockSecret,
	}
}

type statePayload struct {
	state.StateSummary
	Faults []fault.Rule `json:"faults"`
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	if h.mockSecret != "" {
		auth := r.Header.Get("Authorization")
		tok, ok := strings.CutPrefix(auth, "Bearer ")
		if !ok || tok != h.mockSecret {
			writeJSONError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
	}

	path := r.URL.Path
	switch {
	case path == "/_mock":
		http.Redirect(w, r, "/_mock/", http.StatusFound)
	case path == "/_mock/":
		if r.Method != http.MethodGet {
			writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(panelHTML))

	case path == "/_mock/state":
		if r.Method != http.MethodGet {
			writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		h.writeState(w)

	case path == "/_mock/reset":
		h.handleReset(w, r)

	case path == "/_mock/simulation":
		h.handleSimulation(w, r)

	case path == "/_mock/config":
		h.handleConfig(w, r)

	case path == "/_mock/service-status":
		h.handleServiceStatus(w, r)

	case path == "/_mock/events/log":
		h.handleLogEvent(w, r)

	case path == "/_mock/events/notification":
		h.handleNotificationEvent(w, r)

	case path == "/_mock/events/connection":
		h.handleConnectionEvent(w, r)

	case path == "/_mock/faults":
		h.handleFaults(w, r)

	case strings.HasPrefix(path, "/_mock/events/tailscale/") && strings.HasSuffix(path, "/state"):
		tag := strings.TrimSuffix(strings.TrimPrefix(path, "/_mock/events/tailscale/"), "/state")
		h.handleTailscaleState(w, r, tag)

	case strings.HasPrefix(path, "/_mock/events/taildrop/") && strings.HasSuffix(path, "/incoming"):
		tag := strings.TrimSuffix(strings.TrimPrefix(path, "/_mock/events/taildrop/"), "/incoming")
		h.handleTaildropIncoming(w, r, tag)

	case strings.HasPrefix(path, "/_mock/events/openconnect/") && strings.HasSuffix(path, "/challenge"):
		tag := strings.TrimSuffix(strings.TrimPrefix(path, "/_mock/events/openconnect/"), "/challenge")
		h.handleOpenConnectChallenge(w, r, tag)

	case strings.HasPrefix(path, "/_mock/events/openvpn/") && strings.HasSuffix(path, "/challenge"):
		tag := strings.TrimSuffix(strings.TrimPrefix(path, "/_mock/events/openvpn/"), "/challenge")
		h.handleOpenVPNChallenge(w, r, tag)

	case strings.HasPrefix(path, "/_mock/events/ikev2/") && strings.HasSuffix(path, "/state"):
		tag := strings.TrimSuffix(strings.TrimPrefix(path, "/_mock/events/ikev2/"), "/state")
		h.handleIKEv2State(w, r, tag)

	default:
		writeJSONError(w, http.StatusNotFound, "unknown mock control endpoint: "+path)
	}
}

func (h *Handler) writeState(w http.ResponseWriter) {
	writeJSON(w, http.StatusOK, statePayload{
		StateSummary: h.engine.Summary(),
		Faults:       h.faults.List(),
	})
}

func (h *Handler) handleReset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var opts state.ResetOptions
	if err := decodeJSONBody(r, true, &opts); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := h.engine.Reset(opts); err != nil {
		writeEngineError(w, err)
		return
	}
	h.writeState(w)
}

func (h *Handler) handleSimulation(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		Action string `json:"action"`
		Ticks  int    `json:"ticks,omitempty"`
	}
	if err := decodeJSONBody(r, false, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	switch strings.ToLower(strings.TrimSpace(req.Action)) {
	case "pause":
		h.engine.PauseSimulation()
	case "resume":
		h.engine.ResumeSimulation()
	case "step":
		ticks := req.Ticks
		if ticks == 0 {
			ticks = 1
		}
		if err := h.engine.StepSimulation(ticks); err != nil {
			writeEngineError(w, err)
			return
		}
	default:
		writeJSONError(w, http.StatusBadRequest, "action must be pause, resume, or step")
		return
	}
	h.writeState(w)
}

func (h *Handler) handleConfig(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var patch state.ConfigPatch
	if err := decodeJSONBody(r, false, &patch); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := h.engine.UpdateConfig(patch); err != nil {
		writeEngineError(w, err)
		return
	}
	h.writeState(w)
}

func (h *Handler) handleServiceStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		Status       string `json:"status"`
		ErrorMessage string `json:"errorMessage,omitempty"`
	}
	if err := decodeJSONBody(r, false, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	st, err := state.ParseServiceStatusType(req.Status)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	h.engine.SetServiceStatus(st, req.ErrorMessage)
	h.writeState(w)
}

func (h *Handler) handleLogEvent(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		Level   string `json:"level"`
		Message string `json:"message"`
	}
	if err := decodeJSONBody(r, false, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(req.Message) == "" {
		writeJSONError(w, http.StatusBadRequest, "message is required")
		return
	}
	lvlStr := req.Level
	if lvlStr == "" {
		lvlStr = "INFO"
	}
	lvl, err := state.ParseLogLevel(lvlStr)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	h.engine.AppendLog(lvl, req.Message)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (h *Handler) handleNotificationEvent(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		Action     string `json:"action,omitempty"`
		Identifier string `json:"identifier"`
		TypeName   string `json:"typeName,omitempty"`
		TypeID     int32  `json:"typeID,omitempty"`
		Title      string `json:"title,omitempty"`
		Subtitle   string `json:"subtitle,omitempty"`
		Body       string `json:"body,omitempty"`
		OpenURL    string `json:"openURL,omitempty"`
	}
	if err := decodeJSONBody(r, false, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(req.Identifier) == "" {
		writeJSONError(w, http.StatusBadRequest, "identifier is required")
		return
	}
	action := strings.ToLower(strings.TrimSpace(req.Action))
	if action == "" {
		action = "send"
	}
	if action != "send" && action != "cancel" {
		writeJSONError(w, http.StatusBadRequest, "action must be send or cancel")
		return
	}
	h.engine.EmitNotification(&state.NotificationEventState{
		Cancel:     action == "cancel",
		Identifier: req.Identifier,
		TypeName:   req.TypeName,
		TypeID:     req.TypeID,
		Title:      req.Title,
		Subtitle:   req.Subtitle,
		Body:       req.Body,
		OpenURL:    req.OpenURL,
	})
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (h *Handler) handleConnectionEvent(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req state.ConnectionActionRequest
	if err := decodeJSONBody(r, false, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	id, err := h.engine.MutateConnection(req)
	if err != nil {
		writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "id": id})
}

func (h *Handler) handleTailscaleState(w http.ResponseWriter, r *http.Request, tag string) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if tag == "" || strings.Contains(tag, "/") {
		writeJSONError(w, http.StatusNotFound, "invalid endpoint tag")
		return
	}
	var req state.TailscaleStateUpdateRequest
	if err := decodeJSONBody(r, false, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := h.engine.UpdateTailscaleState(tag, req); err != nil {
		writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "endpointTag": tag})
}

func (h *Handler) handleTaildropIncoming(w http.ResponseWriter, r *http.Request, tag string) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if tag == "" || strings.Contains(tag, "/") {
		writeJSONError(w, http.StatusNotFound, "invalid endpoint tag")
		return
	}
	var req struct {
		Name       string `json:"name"`
		Size       int64  `json:"size,omitempty"`
		SenderID   string `json:"senderID,omitempty"`
		SenderName string `json:"senderName,omitempty"`
	}
	if err := decodeJSONBody(r, false, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := h.engine.StartIncomingTaildrop(tag, req.Name, req.SenderID, req.SenderName, req.Size); err != nil {
		writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "endpointTag": tag, "name": req.Name})
}

func (h *Handler) handleOpenConnectChallenge(w http.ResponseWriter, r *http.Request, tag string) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if tag == "" || strings.Contains(tag, "/") {
		writeJSONError(w, http.StatusNotFound, "invalid endpoint tag")
		return
	}
	var req struct {
		Kind       string `json:"kind,omitempty"`
		SingleStep bool   `json:"singleStep,omitempty"`
	}
	if err := decodeJSONBody(r, true, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := h.engine.TriggerOpenConnectChallenge(tag, req.Kind, req.SingleStep); err != nil {
		writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "endpointTag": tag})
}

func (h *Handler) handleOpenVPNChallenge(w http.ResponseWriter, r *http.Request, tag string) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if tag == "" || strings.Contains(tag, "/") {
		writeJSONError(w, http.StatusNotFound, "invalid endpoint tag")
		return
	}
	var req struct {
		Kind            string `json:"kind,omitempty"`
		DeadlineSeconds int64  `json:"deadlineSeconds,omitempty"`
	}
	if err := decodeJSONBody(r, true, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := h.engine.TriggerOpenVPNChallenge(tag, req.Kind, req.DeadlineSeconds); err != nil {
		writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "endpointTag": tag})
}

func (h *Handler) handleIKEv2State(w http.ResponseWriter, r *http.Request, tag string) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if tag == "" || strings.Contains(tag, "/") {
		writeJSONError(w, http.StatusNotFound, "invalid endpoint tag")
		return
	}
	var req state.IKEv2StateUpdateRequest
	if err := decodeJSONBody(r, false, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := h.engine.UpdateIKEv2State(tag, req); err != nil {
		writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "endpointTag": tag})
}

func (h *Handler) handleFaults(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, map[string]any{"faults": h.faults.List()})

	case http.MethodPost:
		var rule fault.Rule
		if err := decodeJSONBody(r, false, &rule); err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		saved, err := h.faults.Set(rule)
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "rule": saved, "faults": h.faults.List()})

	case http.MethodDelete:
		method := r.URL.Query().Get("method")
		removed := h.faults.Delete(method)
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "removed": removed, "faults": h.faults.List()})

	default:
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func decodeJSONBody(r *http.Request, allowEmpty bool, dst any) error {
	body, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil {
		return errors.New("failed to read request body")
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		if allowEmpty {
			return nil
		}
		return errors.New("request body is required")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return errors.New("unexpected trailing data in JSON body")
	}
	return nil
}

func writeEngineError(w http.ResponseWriter, err error) {
	st, ok := status.FromError(err)
	if !ok {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	switch st.Code() {
	case codes.NotFound:
		writeJSONError(w, http.StatusNotFound, st.Message())
	default:
		writeJSONError(w, http.StatusBadRequest, st.Message())
	}
}

func writeJSONError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
