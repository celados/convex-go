package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
)

// Optional encodes a three-state value distinguishing absent JSON key from present null/value.
type Optional[T any] struct {
	Present bool
	Value   T
}

// StateVersion identifies a consistent server snapshot version.
type StateVersion struct {
	QuerySet uint32
	Identity uint32
	TS       Timestamp
}

// QuerySetModificationType identifies Add vs Remove entries in ModifyQuerySet.
type QuerySetModificationType uint8

const (
	QueryModAdd QuerySetModificationType = iota
	QueryModRemove
)

// QuerySetModification describes adding or removing a query in ModifyQuerySet.
type QuerySetModification struct {
	Type          QuerySetModificationType
	QueryID       uint32
	UdfPath       UdfPath
	Args          Value
	Journal       *string
	ComponentPath *string
}

// ClientMessage is a sealed interface for client-to-server wire messages.
// Implementations redact sensitive credentials in String(), GoString(), and LogValue().
type ClientMessage interface {
	isClientMessage()
	fmt.Stringer
	fmt.GoStringer
	slog.LogValuer
}

// ConnectMessage initiates or resumes a session over WebSocket.
type ConnectMessage struct {
	SessionID            string
	ConnectionCount      uint32
	LastCloseReason      string
	MaxObservedTimestamp *Timestamp
	ClientTS             *int64
}

func (ConnectMessage) isClientMessage() {}
func (m ConnectMessage) String() string {
	return fmt.Sprintf("Connect(session=%s, count=%d, reason=%q)", m.SessionID, m.ConnectionCount, m.LastCloseReason)
}
func (m ConnectMessage) GoString() string { return m.String() }
func (m ConnectMessage) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("type", "Connect"),
		slog.String("sessionId", m.SessionID),
		slog.Uint64("connectionCount", uint64(m.ConnectionCount)),
		slog.String("lastCloseReason", m.LastCloseReason),
	)
}

// ModifyQuerySetMessage adds or removes subscribed queries.
type ModifyQuerySetMessage struct {
	BaseVersion   uint32
	NewVersion    uint32
	Modifications []QuerySetModification
}

func (ModifyQuerySetMessage) isClientMessage() {}
func (m ModifyQuerySetMessage) String() string {
	return fmt.Sprintf("ModifyQuerySet(base=%d, new=%d, count=%d)", m.BaseVersion, m.NewVersion, len(m.Modifications))
}
func (m ModifyQuerySetMessage) GoString() string { return m.String() }
func (m ModifyQuerySetMessage) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("type", "ModifyQuerySet"),
		slog.Uint64("baseVersion", uint64(m.BaseVersion)),
		slog.Uint64("newVersion", uint64(m.NewVersion)),
		slog.Int("modifications", len(m.Modifications)),
	)
}

// MutationMessage executes a Convex mutation.
type MutationMessage struct {
	RequestID     uint32
	UdfPath       UdfPath
	Args          Value
	ComponentPath *string
}

func (MutationMessage) isClientMessage() {}
func (m MutationMessage) String() string {
	return fmt.Sprintf("Mutation(req=%d, path=%s)", m.RequestID, m.UdfPath.Canonical())
}
func (m MutationMessage) GoString() string { return m.String() }
func (m MutationMessage) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("type", "Mutation"),
		slog.Uint64("requestId", uint64(m.RequestID)),
		slog.String("udfPath", m.UdfPath.Canonical()),
	)
}

// ActionMessage executes a Convex action.
type ActionMessage struct {
	RequestID     uint32
	UdfPath       UdfPath
	Args          Value
	ComponentPath *string
}

func (ActionMessage) isClientMessage() {}
func (m ActionMessage) String() string {
	return fmt.Sprintf("Action(req=%d, path=%s)", m.RequestID, m.UdfPath.Canonical())
}
func (m ActionMessage) GoString() string { return m.String() }
func (m ActionMessage) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("type", "Action"),
		slog.Uint64("requestId", uint64(m.RequestID)),
		slog.String("udfPath", m.UdfPath.Canonical()),
	)
}

// AuthenticateMessage updates connection identity. Credentials are redacted in formatting/logs.
type AuthenticateMessage struct {
	BaseVersion uint32
	Token       AuthToken
}

func (AuthenticateMessage) isClientMessage() {}
func (m AuthenticateMessage) String() string {
	return fmt.Sprintf("Authenticate(base=%d, token=%s)", m.BaseVersion, m.Token.String())
}
func (m AuthenticateMessage) GoString() string { return m.String() }
func (m AuthenticateMessage) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("type", "Authenticate"),
		slog.Uint64("baseVersion", uint64(m.BaseVersion)),
		slog.Any("token", m.Token),
	)
}

// EncodeClientMessage serializes a ClientMessage to Convex wire JSON.
func EncodeClientMessage(msg ClientMessage) ([]byte, error) {
	switch m := msg.(type) {
	case ConnectMessage:
		if m.SessionID == "" {
			return nil, errors.New("convex: Connect missing sessionId")
		}
		wire := struct {
			Type                 string  `json:"type"`
			SessionID            string  `json:"sessionId"`
			ConnectionCount      uint32  `json:"connectionCount"`
			LastCloseReason      string  `json:"lastCloseReason"`
			MaxObservedTimestamp *string `json:"maxObservedTimestamp,omitempty"`
			ClientTS             *int64  `json:"clientTs,omitempty"`
		}{
			Type:            "Connect",
			SessionID:       m.SessionID,
			ConnectionCount: m.ConnectionCount,
			LastCloseReason: m.LastCloseReason,
			ClientTS:        m.ClientTS,
		}
		if m.MaxObservedTimestamp != nil {
			s, err := m.MaxObservedTimestamp.EncodeBase64()
			if err != nil {
				return nil, err
			}
			wire.MaxObservedTimestamp = &s
		}
		return marshalNoEscape(wire)

	case ModifyQuerySetMessage:
		mods := make([]json.RawMessage, len(m.Modifications))
		for i, mod := range m.Modifications {
			encoded, err := encodeQuerySetModification(mod)
			if err != nil {
				return nil, err
			}
			mods[i] = encoded
		}
		wire := struct {
			Type          string            `json:"type"`
			BaseVersion   uint32            `json:"baseVersion"`
			NewVersion    uint32            `json:"newVersion"`
			Modifications []json.RawMessage `json:"modifications"`
		}{
			Type:          "ModifyQuerySet",
			BaseVersion:   m.BaseVersion,
			NewVersion:    m.NewVersion,
			Modifications: mods,
		}
		return marshalNoEscape(wire)

	case MutationMessage:
		return encodeUDFCall("Mutation", m.RequestID, m.UdfPath, m.Args, m.ComponentPath)

	case ActionMessage:
		return encodeUDFCall("Action", m.RequestID, m.UdfPath, m.Args, m.ComponentPath)

	case AuthenticateMessage:
		if !m.Token.IsValid() {
			return nil, errors.New("convex: invalid AuthToken on Authenticate message")
		}
		switch m.Token.Kind() {
		case AuthKindNone:
			wire := struct {
				Type        string `json:"type"`
				BaseVersion uint32 `json:"baseVersion"`
				TokenType   string `json:"tokenType"`
			}{
				Type:        "Authenticate",
				BaseVersion: m.BaseVersion,
				TokenType:   "None",
			}
			return marshalNoEscape(wire)
		case AuthKindUser:
			wire := struct {
				Type        string `json:"type"`
				BaseVersion uint32 `json:"baseVersion"`
				TokenType   string `json:"tokenType"`
				Value       string `json:"value"`
			}{
				Type:        "Authenticate",
				BaseVersion: m.BaseVersion,
				TokenType:   "User",
				Value:       m.Token.Credential(),
			}
			return marshalNoEscape(wire)
		case AuthKindAdmin:
			var actingAsRaw json.RawMessage
			if m.Token.actingAs != nil {
				actingAsRaw = m.Token.actingAs.MarshalWireJSON()
			}
			// CRITICAL WIRE INVARIANT: server deserializes snake_case "acting_as" (alias "impersonating").
			wire := struct {
				Type        string          `json:"type"`
				BaseVersion uint32          `json:"baseVersion"`
				TokenType   string          `json:"tokenType"`
				Value       string          `json:"value"`
				ActingAs    json.RawMessage `json:"acting_as,omitempty"`
			}{
				Type:        "Authenticate",
				BaseVersion: m.BaseVersion,
				TokenType:   "Admin",
				Value:       m.Token.Credential(),
				ActingAs:    actingAsRaw,
			}
			return marshalNoEscape(wire)
		default:
			return nil, errors.New("convex: unsupported AuthTokenKind")
		}
	default:
		return nil, fmt.Errorf("convex: unsupported ClientMessage %T", msg)
	}
}

func encodeQuerySetModification(mod QuerySetModification) (json.RawMessage, error) {
	switch mod.Type {
	case QueryModAdd:
		argsJSON, err := encodeArgsArray(mod.Args)
		if err != nil {
			return nil, err
		}
		wire := struct {
			Type          string          `json:"type"`
			QueryID       uint32          `json:"queryId"`
			UdfPath       string          `json:"udfPath"`
			Args          json.RawMessage `json:"args"`
			Journal       *string         `json:"journal,omitempty"`
			ComponentPath *string         `json:"componentPath,omitempty"`
		}{
			Type:          "Add",
			QueryID:       mod.QueryID,
			UdfPath:       mod.UdfPath.Canonical(),
			Args:          argsJSON,
			Journal:       mod.Journal,
			ComponentPath: mod.ComponentPath,
		}
		return marshalNoEscape(wire)
	case QueryModRemove:
		wire := struct {
			Type    string `json:"type"`
			QueryID uint32 `json:"queryId"`
		}{
			Type:    "Remove",
			QueryID: mod.QueryID,
		}
		return marshalNoEscape(wire)
	default:
		return nil, fmt.Errorf("convex: unknown QuerySetModificationType %d", mod.Type)
	}
}

func encodeUDFCall(typ string, requestID uint32, udfPath UdfPath, args Value, componentPath *string) ([]byte, error) {
	argsJSON, err := encodeArgsArray(args)
	if err != nil {
		return nil, err
	}
	wire := struct {
		Type          string          `json:"type"`
		RequestID     uint32          `json:"requestId"`
		UdfPath       string          `json:"udfPath"`
		Args          json.RawMessage `json:"args"`
		ComponentPath *string         `json:"componentPath,omitempty"`
	}{
		Type:          typ,
		RequestID:     requestID,
		UdfPath:       udfPath.Canonical(),
		Args:          argsJSON,
		ComponentPath: componentPath,
	}
	return marshalNoEscape(wire)
}

func encodeArgsArray(args Value) (json.RawMessage, error) {
	if args.Kind() != KindObject {
		return nil, fmt.Errorf("convex: args must be an object, got %s", args.Kind())
	}
	objJSON, err := EncodeValueJSON(args)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	buf.WriteByte('[')
	buf.Write(objJSON)
	buf.WriteByte(']')
	return buf.Bytes(), nil
}

// DecodeClientMessage decodes a ClientMessage wire frame (primarily for testing and FakeConvexServer).
func DecodeClientMessage(data []byte) (ClientMessage, error) {
	var header struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(data, &header); err != nil {
		return nil, fmt.Errorf("convex: invalid ClientMessage JSON: %w", err)
	}
	switch header.Type {
	case "Connect":
		var wire struct {
			SessionID            string  `json:"sessionId"`
			ConnectionCount      uint32  `json:"connectionCount"`
			LastCloseReason      *string `json:"lastCloseReason"`
			MaxObservedTimestamp *string `json:"maxObservedTimestamp"`
			ClientTS             *int64  `json:"clientTs"`
		}
		if err := json.Unmarshal(data, &wire); err != nil {
			return nil, err
		}
		reason := "unknown"
		if wire.LastCloseReason != nil {
			reason = *wire.LastCloseReason
		}
		var maxTS *Timestamp
		if wire.MaxObservedTimestamp != nil {
			ts, err := DecodeTimestampBase64(*wire.MaxObservedTimestamp)
			if err != nil {
				return nil, err
			}
			maxTS = &ts
		}
		return ConnectMessage{
			SessionID:            wire.SessionID,
			ConnectionCount:      wire.ConnectionCount,
			LastCloseReason:      reason,
			MaxObservedTimestamp: maxTS,
			ClientTS:             wire.ClientTS,
		}, nil

	case "ModifyQuerySet":
		var wire struct {
			BaseVersion   uint32            `json:"baseVersion"`
			NewVersion    uint32            `json:"newVersion"`
			Modifications []json.RawMessage `json:"modifications"`
		}
		if err := json.Unmarshal(data, &wire); err != nil {
			return nil, err
		}
		if wire.Modifications == nil {
			return nil, errors.New("convex: ModifyQuerySet lacks modifications")
		}
		mods := make([]QuerySetModification, len(wire.Modifications))
		for i, rawMod := range wire.Modifications {
			var modHead struct {
				Type string `json:"type"`
			}
			if err := json.Unmarshal(rawMod, &modHead); err != nil {
				return nil, err
			}
			switch modHead.Type {
			case "Add":
				var add struct {
					QueryID       uint32          `json:"queryId"`
					UdfPath       string          `json:"udfPath"`
					Args          json.RawMessage `json:"args"`
					Journal       *string         `json:"journal"`
					ComponentPath *string         `json:"componentPath"`
				}
				if err := json.Unmarshal(rawMod, &add); err != nil {
					return nil, err
				}
				udf, err := ParseUdfPath(add.UdfPath)
				if err != nil {
					return nil, err
				}
				argsObj, err := decodeArgsArray(add.Args)
				if err != nil {
					return nil, err
				}
				mods[i] = QuerySetModification{
					Type:          QueryModAdd,
					QueryID:       add.QueryID,
					UdfPath:       udf,
					Args:          argsObj,
					Journal:       add.Journal,
					ComponentPath: add.ComponentPath,
				}
			case "Remove":
				var rem struct {
					QueryID uint32 `json:"queryId"`
				}
				if err := json.Unmarshal(rawMod, &rem); err != nil {
					return nil, err
				}
				mods[i] = QuerySetModification{
					Type:    QueryModRemove,
					QueryID: rem.QueryID,
				}
			default:
				return nil, fmt.Errorf("convex: unknown QuerySetModification type %q", modHead.Type)
			}
		}
		return ModifyQuerySetMessage{
			BaseVersion:   wire.BaseVersion,
			NewVersion:    wire.NewVersion,
			Modifications: mods,
		}, nil

	case "Mutation", "Action":
		var wire struct {
			RequestID     uint32          `json:"requestId"`
			UdfPath       string          `json:"udfPath"`
			Args          json.RawMessage `json:"args"`
			ComponentPath *string         `json:"componentPath"`
		}
		if err := json.Unmarshal(data, &wire); err != nil {
			return nil, err
		}
		if len(wire.Args) == 0 {
			return nil, fmt.Errorf("convex: %s lacks args", header.Type)
		}
		udf, err := ParseUdfPath(wire.UdfPath)
		if err != nil {
			return nil, err
		}
		argsObj, err := decodeArgsArray(wire.Args)
		if err != nil {
			return nil, err
		}
		if header.Type == "Mutation" {
			return MutationMessage{
				RequestID:     wire.RequestID,
				UdfPath:       udf,
				Args:          argsObj,
				ComponentPath: wire.ComponentPath,
			}, nil
		}
		return ActionMessage{
			RequestID:     wire.RequestID,
			UdfPath:       udf,
			Args:          argsObj,
			ComponentPath: wire.ComponentPath,
		}, nil

	case "Authenticate":
		var wire struct {
			BaseVersion   uint32          `json:"baseVersion"`
			TokenType     string          `json:"tokenType"`
			Value         string          `json:"value"`
			ActingAs      json.RawMessage `json:"acting_as"`
			Impersonating json.RawMessage `json:"impersonating"`
		}
		if err := json.Unmarshal(data, &wire); err != nil {
			return nil, err
		}
		switch wire.TokenType {
		case "None":
			return AuthenticateMessage{BaseVersion: wire.BaseVersion, Token: NoToken()}, nil
		case "User":
			tok, err := UserToken(wire.Value)
			if err != nil {
				return nil, err
			}
			return AuthenticateMessage{BaseVersion: wire.BaseVersion, Token: tok}, nil
		case "Admin":
			rawAct := wire.ActingAs
			if len(rawAct) == 0 {
				rawAct = wire.Impersonating
			}
			var identity *UserIdentity
			if len(rawAct) > 0 && string(bytes.TrimSpace(rawAct)) != "null" {
				var err error
				identity, err = DecodeUserIdentityWire(rawAct)
				if err != nil {
					return nil, err
				}
			}
			tok, err := AdminToken(wire.Value, identity)
			if err != nil {
				return nil, err
			}
			return AuthenticateMessage{BaseVersion: wire.BaseVersion, Token: tok}, nil
		default:
			return nil, fmt.Errorf("convex: unknown Authenticate tokenType %q", wire.TokenType)
		}
	default:
		return nil, fmt.Errorf("convex: unknown ClientMessage type %q", header.Type)
	}
}

func decodeArgsArray(raw json.RawMessage) (Value, error) {
	if len(raw) == 0 {
		return Value{}, errors.New("convex: args cannot be empty")
	}
	arrVal, err := DecodeValueJSON(raw)
	if err != nil {
		return Value{}, err
	}
	elems, ok := arrVal.ArrayVal()
	if !ok || len(elems) != 1 || elems[0].Kind() != KindObject {
		return Value{}, errors.New("convex: args must be a 1-element array containing an object")
	}
	return elems[0], nil
}

// StateModificationKind identifies a server query modification inside Transition.
type StateModificationKind uint8

const (
	StateModQueryUpdated StateModificationKind = iota
	StateModQueryFailed
	StateModQueryRemoved
)

// StateModification represents one delta inside TransitionMessage.
type StateModification struct {
	Kind         StateModificationKind
	QueryID      uint32
	Value        Value
	ErrorMessage string
	ErrorData    Optional[Value]
	LogLines     []string
	Journal      *string
}

// ServerMessage is a sealed interface for server-to-client wire messages.
type ServerMessage interface {
	isServerMessage()
}

// TransitionMessage advances the client's synchronized query view.
type TransitionMessage struct {
	StartVersion    StateVersion
	EndVersion      StateVersion
	Modifications   []StateModification
	ClientClockSkew *int64
	ServerTS        *Timestamp
}

func (TransitionMessage) isServerMessage() {}

// TransitionChunkMessage carries a chunked transition (unsupported on non-JS clients; triggers reconnect).
type TransitionChunkMessage struct {
	Chunk        string
	PartNumber   uint32
	TotalParts   uint32
	TransitionID string
}

func (TransitionChunkMessage) isServerMessage() {}

// MutationResponseMessage returns the outcome and optional commit timestamp of a Mutation.
type MutationResponseMessage struct {
	RequestID    uint32
	Success      bool
	Value        Value
	ErrorMessage string
	ErrorData    Optional[Value]
	TS           *Timestamp
	LogLines     []string
}

func (MutationResponseMessage) isServerMessage() {}

// ActionResponseMessage returns the outcome of an Action.
type ActionResponseMessage struct {
	RequestID    uint32
	Success      bool
	Value        Value
	ErrorMessage string
	ErrorData    Optional[Value]
	LogLines     []string
}

func (ActionResponseMessage) isServerMessage() {}

// AuthErrorMessage reports an authentication error from the deployment.
type AuthErrorMessage struct {
	Error               string
	BaseVersion         *uint32
	AuthUpdateAttempted *bool
}

func (AuthErrorMessage) isServerMessage() {}

// FatalErrorMessage reports a fatal protocol error requiring reconnect.
type FatalErrorMessage struct {
	Error string
}

func (FatalErrorMessage) isServerMessage() {}

// PingMessage is a keepalive heartbeat from the deployment.
type PingMessage struct{}

func (PingMessage) isServerMessage() {}

// DecodeServerMessage parses a server wire JSON frame into a typed ServerMessage.
func DecodeServerMessage(data []byte) (ServerMessage, error) {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(data, &top); err != nil {
		return nil, fmt.Errorf("convex: invalid ServerMessage JSON: %w", err)
	}
	rawType, ok := top["type"]
	if !ok {
		return nil, errors.New("convex: ServerMessage missing type field")
	}
	var msgType string
	if err := json.Unmarshal(rawType, &msgType); err != nil {
		return nil, fmt.Errorf("convex: invalid ServerMessage type field: %w", err)
	}

	switch msgType {
	case "Transition":
		return decodeTransitionMessage(top)
	case "TransitionChunk":
		var wire struct {
			Chunk        *string `json:"chunk"`
			PartNumber   *uint32 `json:"partNumber"`
			TotalParts   *uint32 `json:"totalParts"`
			TransitionID *string `json:"transitionId"`
		}
		if err := json.Unmarshal(data, &wire); err != nil {
			return nil, err
		}
		if wire.Chunk == nil || wire.PartNumber == nil || wire.TotalParts == nil || wire.TransitionID == nil {
			return nil, errors.New("convex: TransitionChunk missing required fields")
		}
		return TransitionChunkMessage{
			Chunk:        *wire.Chunk,
			PartNumber:   *wire.PartNumber,
			TotalParts:   *wire.TotalParts,
			TransitionID: *wire.TransitionID,
		}, nil
	case "MutationResponse":
		return decodeMutationResponse(top)
	case "ActionResponse":
		return decodeActionResponse(top)
	case "AuthError":
		var wire struct {
			Error               *string `json:"error"`
			BaseVersion         *uint32 `json:"baseVersion"`
			AuthUpdateAttempted *bool   `json:"authUpdateAttempted"`
		}
		if err := json.Unmarshal(data, &wire); err != nil {
			return nil, err
		}
		if wire.Error == nil {
			return nil, errors.New("convex: AuthError missing error field")
		}
		return AuthErrorMessage{
			Error:               *wire.Error,
			BaseVersion:         wire.BaseVersion,
			AuthUpdateAttempted: wire.AuthUpdateAttempted,
		}, nil
	case "FatalError":
		var wire struct {
			Error *string `json:"error"`
		}
		if err := json.Unmarshal(data, &wire); err != nil {
			return nil, err
		}
		if wire.Error == nil {
			return nil, errors.New("convex: FatalError missing error field")
		}
		return FatalErrorMessage{Error: *wire.Error}, nil
	case "Ping":
		return PingMessage{}, nil
	default:
		return nil, fmt.Errorf("convex: unsupported ServerMessage type %q", msgType)
	}
}

func decodeTransitionMessage(top map[string]json.RawMessage) (TransitionMessage, error) {
	rawStart, ok := top["startVersion"]
	if !ok {
		return TransitionMessage{}, errors.New("convex: Transition missing startVersion")
	}
	startVer, err := decodeStateVersion(rawStart)
	if err != nil {
		return TransitionMessage{}, err
	}
	rawEnd, ok := top["endVersion"]
	if !ok {
		return TransitionMessage{}, errors.New("convex: Transition missing endVersion")
	}
	endVer, err := decodeStateVersion(rawEnd)
	if err != nil {
		return TransitionMessage{}, err
	}
	rawMods, ok := top["modifications"]
	if !ok {
		return TransitionMessage{}, errors.New("convex: Transition missing modifications")
	}
	var modSlices []json.RawMessage
	if err := json.Unmarshal(rawMods, &modSlices); err != nil || modSlices == nil {
		return TransitionMessage{}, errors.New("convex: Transition modifications must be an array")
	}
	mods := make([]StateModification, len(modSlices))
	for i, rawMod := range modSlices {
		mod, err := decodeStateModification(rawMod)
		if err != nil {
			return TransitionMessage{}, err
		}
		mods[i] = mod
	}

	var skew *int64
	if rawSkew, ok := top["clientClockSkew"]; ok && !isJSONNull(rawSkew) {
		var v int64
		if err := json.Unmarshal(rawSkew, &v); err != nil {
			return TransitionMessage{}, fmt.Errorf("convex: invalid clientClockSkew: %w", err)
		}
		skew = &v
	}

	// CRITICAL: Transition.serverTs is an optional JSON integer (int64), NOT base64.
	var serverTS *Timestamp
	if rawServerTS, ok := top["serverTs"]; ok && !isJSONNull(rawServerTS) {
		var v int64
		if err := json.Unmarshal(rawServerTS, &v); err != nil {
			return TransitionMessage{}, fmt.Errorf("convex: invalid serverTs int64: %w", err)
		}
		ts, err := TimestampFromInt64(v)
		if err != nil {
			return TransitionMessage{}, err
		}
		serverTS = &ts
	}

	return TransitionMessage{
		StartVersion:    startVer,
		EndVersion:      endVer,
		Modifications:   mods,
		ClientClockSkew: skew,
		ServerTS:        serverTS,
	}, nil
}

func decodeStateVersion(raw json.RawMessage) (StateVersion, error) {
	var wire struct {
		QuerySet *uint32 `json:"querySet"`
		Identity *uint32 `json:"identity"`
		TS       *string `json:"ts"`
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		return StateVersion{}, fmt.Errorf("convex: invalid StateVersion: %w", err)
	}
	if wire.QuerySet == nil || wire.Identity == nil || wire.TS == nil {
		return StateVersion{}, errors.New("convex: StateVersion missing required fields")
	}
	ts, err := DecodeTimestampBase64(*wire.TS)
	if err != nil {
		return StateVersion{}, err
	}
	return StateVersion{
		QuerySet: *wire.QuerySet,
		Identity: *wire.Identity,
		TS:       ts,
	}, nil
}

func decodeStateModification(raw json.RawMessage) (StateModification, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return StateModification{}, fmt.Errorf("convex: invalid StateModification JSON: %w", err)
	}
	rawType, ok := obj["type"]
	if !ok {
		return StateModification{}, errors.New("convex: StateModification missing type")
	}
	var typ string
	if err := json.Unmarshal(rawType, &typ); err != nil {
		return StateModification{}, err
	}
	rawQID, ok := obj["queryId"]
	if !ok {
		return StateModification{}, errors.New("convex: StateModification missing queryId")
	}
	var queryID uint32
	if err := json.Unmarshal(rawQID, &queryID); err != nil {
		return StateModification{}, err
	}

	switch typ {
	case "QueryUpdated":
		rawVal, ok := obj["value"]
		if !ok {
			return StateModification{}, errors.New("convex: QueryUpdated missing value")
		}
		val, err := DecodeValueJSON(rawVal)
		if err != nil {
			return StateModification{}, err
		}
		logLines, err := decodeOptionalLogLines(obj["logLines"])
		if err != nil {
			return StateModification{}, err
		}
		journal, err := decodeOptionalString(obj["journal"])
		if err != nil {
			return StateModification{}, err
		}
		return StateModification{
			Kind:     StateModQueryUpdated,
			QueryID:  queryID,
			Value:    val,
			LogLines: logLines,
			Journal:  journal,
		}, nil

	case "QueryFailed":
		rawErrMsg, ok := obj["errorMessage"]
		if !ok {
			return StateModification{}, errors.New("convex: QueryFailed missing errorMessage")
		}
		var errMsg string
		if err := json.Unmarshal(rawErrMsg, &errMsg); err != nil {
			return StateModification{}, err
		}
		logLines, err := decodeOptionalLogLines(obj["logLines"])
		if err != nil {
			return StateModification{}, err
		}
		journal, err := decodeOptionalString(obj["journal"])
		if err != nil {
			return StateModification{}, err
		}
		errData, err := decodeThreeStateErrorData(obj)
		if err != nil {
			return StateModification{}, err
		}
		return StateModification{
			Kind:         StateModQueryFailed,
			QueryID:      queryID,
			ErrorMessage: errMsg,
			ErrorData:    errData,
			LogLines:     logLines,
			Journal:      journal,
		}, nil

	case "QueryRemoved":
		return StateModification{
			Kind:    StateModQueryRemoved,
			QueryID: queryID,
		}, nil

	default:
		return StateModification{}, fmt.Errorf("convex: unknown StateModification type %q", typ)
	}
}

func decodeMutationResponse(top map[string]json.RawMessage) (MutationResponseMessage, error) {
	reqID, success, val, errMsg, errData, logLines, err := decodeCommonResponseFields(top)
	if err != nil {
		return MutationResponseMessage{}, err
	}
	var tsPtr *Timestamp
	if rawTS, ok := top["ts"]; ok && !isJSONNull(rawTS) {
		var s string
		if err := json.Unmarshal(rawTS, &s); err != nil {
			return MutationResponseMessage{}, fmt.Errorf("convex: MutationResponse.ts must be base64 string: %w", err)
		}
		ts, err := DecodeTimestampBase64(s)
		if err != nil {
			return MutationResponseMessage{}, err
		}
		tsPtr = &ts
	}
	return MutationResponseMessage{
		RequestID:    reqID,
		Success:      success,
		Value:        val,
		ErrorMessage: errMsg,
		ErrorData:    errData,
		TS:           tsPtr,
		LogLines:     logLines,
	}, nil
}

func decodeActionResponse(top map[string]json.RawMessage) (ActionResponseMessage, error) {
	reqID, success, val, errMsg, errData, logLines, err := decodeCommonResponseFields(top)
	if err != nil {
		return ActionResponseMessage{}, err
	}
	return ActionResponseMessage{
		RequestID:    reqID,
		Success:      success,
		Value:        val,
		ErrorMessage: errMsg,
		ErrorData:    errData,
		LogLines:     logLines,
	}, nil
}

func decodeCommonResponseFields(top map[string]json.RawMessage) (
	reqID uint32,
	success bool,
	val Value,
	errMsg string,
	errData Optional[Value],
	logLines []string,
	err error,
) {
	rawReqID, ok := top["requestId"]
	if !ok {
		return 0, false, Value{}, "", Optional[Value]{}, nil, errors.New("convex: response missing requestId")
	}
	if err := json.Unmarshal(rawReqID, &reqID); err != nil {
		return 0, false, Value{}, "", Optional[Value]{}, nil, err
	}
	rawSuccess, ok := top["success"]
	if !ok {
		return 0, false, Value{}, "", Optional[Value]{}, nil, errors.New("convex: response missing success")
	}
	if err := json.Unmarshal(rawSuccess, &success); err != nil {
		return 0, false, Value{}, "", Optional[Value]{}, nil, err
	}
	rawResult, ok := top["result"]
	if !ok {
		return 0, false, Value{}, "", Optional[Value]{}, nil, errors.New("convex: response missing result")
	}
	logLines, err = decodeOptionalLogLines(top["logLines"])
	if err != nil {
		return 0, false, Value{}, "", Optional[Value]{}, nil, err
	}
	if success {
		val, err = DecodeValueJSON(rawResult)
		if err != nil {
			return 0, false, Value{}, "", Optional[Value]{}, nil, err
		}
		return reqID, true, val, "", Optional[Value]{}, logLines, nil
	}
	if err := json.Unmarshal(rawResult, &errMsg); err != nil {
		return 0, false, Value{}, "", Optional[Value]{}, nil, errors.New("convex: error response result must be a string")
	}
	errData, err = decodeThreeStateErrorData(top)
	if err != nil {
		return 0, false, Value{}, "", Optional[Value]{}, nil, err
	}
	return reqID, false, Value{}, errMsg, errData, logLines, nil
}

func decodeThreeStateErrorData(obj map[string]json.RawMessage) (Optional[Value], error) {
	rawErrData, present := obj["errorData"]
	if !present {
		return Optional[Value]{Present: false}, nil
	}
	v, err := DecodeValueJSON(rawErrData)
	if err != nil {
		return Optional[Value]{}, fmt.Errorf("convex: invalid errorData: %w", err)
	}
	return Optional[Value]{Present: true, Value: v}, nil
}

func decodeOptionalLogLines(raw json.RawMessage) ([]string, error) {
	if len(raw) == 0 || isJSONNull(raw) {
		return nil, nil
	}
	var lines []string
	if err := json.Unmarshal(raw, &lines); err != nil {
		return nil, fmt.Errorf("convex: invalid logLines: %w", err)
	}
	return lines, nil
}

func decodeOptionalString(raw json.RawMessage) (*string, error) {
	if len(raw) == 0 || isJSONNull(raw) {
		return nil, nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

func isJSONNull(raw json.RawMessage) bool {
	return bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}

// EncodeServerMessage serializes a ServerMessage to wire JSON (used by FakeConvexServer & golden roundtrip tests).
func EncodeServerMessage(msg ServerMessage) ([]byte, error) {
	switch m := msg.(type) {
	case PingMessage:
		return []byte(`{"type":"Ping"}`), nil
	case FatalErrorMessage:
		return marshalNoEscape(struct {
			Type  string `json:"type"`
			Error string `json:"error"`
		}{Type: "FatalError", Error: m.Error})
	case AuthErrorMessage:
		return marshalNoEscape(struct {
			Type                string  `json:"type"`
			Error               string  `json:"error"`
			BaseVersion         *uint32 `json:"baseVersion,omitempty"`
			AuthUpdateAttempted *bool   `json:"authUpdateAttempted,omitempty"`
		}{
			Type:                "AuthError",
			Error:               m.Error,
			BaseVersion:         m.BaseVersion,
			AuthUpdateAttempted: m.AuthUpdateAttempted,
		})
	case TransitionChunkMessage:
		return marshalNoEscape(struct {
			Type         string `json:"type"`
			Chunk        string `json:"chunk"`
			PartNumber   uint32 `json:"partNumber"`
			TotalParts   uint32 `json:"totalParts"`
			TransitionID string `json:"transitionId"`
		}{
			Type:         "TransitionChunk",
			Chunk:        m.Chunk,
			PartNumber:   m.PartNumber,
			TotalParts:   m.TotalParts,
			TransitionID: m.TransitionID,
		})
	case TransitionMessage:
		return encodeTransitionMessage(m)
	case MutationResponseMessage:
		return encodeMutationResponse(m)
	case ActionResponseMessage:
		return encodeActionResponse(m)
	default:
		return nil, fmt.Errorf("convex: unsupported ServerMessage %T", msg)
	}
}

func encodeTransitionMessage(m TransitionMessage) ([]byte, error) {
	startJSON, err := encodeStateVersion(m.StartVersion)
	if err != nil {
		return nil, err
	}
	endJSON, err := encodeStateVersion(m.EndVersion)
	if err != nil {
		return nil, err
	}
	mods := make([]json.RawMessage, len(m.Modifications))
	for i, mod := range m.Modifications {
		encoded, err := encodeStateModification(mod)
		if err != nil {
			return nil, err
		}
		mods[i] = encoded
	}
	var serverTS *int64
	if m.ServerTS != nil {
		v := int64(*m.ServerTS)
		serverTS = &v
	}
	return marshalNoEscape(struct {
		Type            string            `json:"type"`
		StartVersion    json.RawMessage   `json:"startVersion"`
		EndVersion      json.RawMessage   `json:"endVersion"`
		Modifications   []json.RawMessage `json:"modifications"`
		ClientClockSkew *int64            `json:"clientClockSkew"`
		ServerTS        *int64            `json:"serverTs"`
	}{
		Type:            "Transition",
		StartVersion:    startJSON,
		EndVersion:      endJSON,
		Modifications:   mods,
		ClientClockSkew: m.ClientClockSkew,
		ServerTS:        serverTS,
	})
}

func encodeStateVersion(sv StateVersion) (json.RawMessage, error) {
	tsStr, err := sv.TS.EncodeBase64()
	if err != nil {
		return nil, err
	}
	return marshalNoEscape(struct {
		QuerySet uint32 `json:"querySet"`
		Identity uint32 `json:"identity"`
		TS       string `json:"ts"`
	}{
		QuerySet: sv.QuerySet,
		Identity: sv.Identity,
		TS:       tsStr,
	})
}

func encodeStateModification(mod StateModification) (json.RawMessage, error) {
	lines := mod.LogLines
	if lines == nil {
		lines = []string{}
	}
	switch mod.Kind {
	case StateModQueryUpdated:
		valJSON, err := encodeUnvalidatedValueJSON(mod.Value)
		if err != nil {
			return nil, err
		}
		return marshalNoEscape(struct {
			Type     string          `json:"type"`
			QueryID  uint32          `json:"queryId"`
			Value    json.RawMessage `json:"value"`
			LogLines []string        `json:"logLines"`
			Journal  *string         `json:"journal"`
		}{
			Type:     "QueryUpdated",
			QueryID:  mod.QueryID,
			Value:    valJSON,
			LogLines: lines,
			Journal:  mod.Journal,
		})
	case StateModQueryFailed:
		var errDataJSON json.RawMessage
		if mod.ErrorData.Present {
			var err error
			errDataJSON, err = encodeUnvalidatedValueJSON(mod.ErrorData.Value)
			if err != nil {
				return nil, err
			}
		}
		return marshalNoEscape(struct {
			Type         string          `json:"type"`
			QueryID      uint32          `json:"queryId"`
			ErrorMessage string          `json:"errorMessage"`
			LogLines     []string        `json:"logLines"`
			Journal      *string         `json:"journal"`
			ErrorData    json.RawMessage `json:"errorData,omitempty"`
		}{
			Type:         "QueryFailed",
			QueryID:      mod.QueryID,
			ErrorMessage: mod.ErrorMessage,
			LogLines:     lines,
			Journal:      mod.Journal,
			ErrorData:    errDataJSON,
		})
	case StateModQueryRemoved:
		return marshalNoEscape(struct {
			Type    string `json:"type"`
			QueryID uint32 `json:"queryId"`
		}{
			Type:    "QueryRemoved",
			QueryID: mod.QueryID,
		})
	default:
		return nil, fmt.Errorf("convex: unknown StateModificationKind %d", mod.Kind)
	}
}

func encodeMutationResponse(m MutationResponseMessage) ([]byte, error) {
	var tsStr *string
	if m.TS != nil {
		s, err := m.TS.EncodeBase64()
		if err != nil {
			return nil, err
		}
		tsStr = &s
	}
	lines := m.LogLines
	if lines == nil {
		lines = []string{}
	}
	if m.Success {
		resJSON, err := encodeUnvalidatedValueJSON(m.Value)
		if err != nil {
			return nil, err
		}
		return marshalNoEscape(struct {
			Type      string          `json:"type"`
			RequestID uint32          `json:"requestId"`
			Success   bool            `json:"success"`
			Result    json.RawMessage `json:"result"`
			TS        *string         `json:"ts"`
			LogLines  []string        `json:"logLines"`
		}{
			Type:      "MutationResponse",
			RequestID: m.RequestID,
			Success:   true,
			Result:    resJSON,
			TS:        tsStr,
			LogLines:  lines,
		})
	}
	var errDataJSON json.RawMessage
	if m.ErrorData.Present {
		var err error
		errDataJSON, err = encodeUnvalidatedValueJSON(m.ErrorData.Value)
		if err != nil {
			return nil, err
		}
	}
	return marshalNoEscape(struct {
		Type      string          `json:"type"`
		RequestID uint32          `json:"requestId"`
		Success   bool            `json:"success"`
		Result    string          `json:"result"`
		TS        *string         `json:"ts"`
		LogLines  []string        `json:"logLines"`
		ErrorData json.RawMessage `json:"errorData,omitempty"`
	}{
		Type:      "MutationResponse",
		RequestID: m.RequestID,
		Success:   false,
		Result:    m.ErrorMessage,
		TS:        tsStr,
		LogLines:  lines,
		ErrorData: errDataJSON,
	})
}

func encodeActionResponse(m ActionResponseMessage) ([]byte, error) {
	lines := m.LogLines
	if lines == nil {
		lines = []string{}
	}
	if m.Success {
		resJSON, err := encodeUnvalidatedValueJSON(m.Value)
		if err != nil {
			return nil, err
		}
		return marshalNoEscape(struct {
			Type      string          `json:"type"`
			RequestID uint32          `json:"requestId"`
			Success   bool            `json:"success"`
			Result    json.RawMessage `json:"result"`
			LogLines  []string        `json:"logLines"`
		}{
			Type:      "ActionResponse",
			RequestID: m.RequestID,
			Success:   true,
			Result:    resJSON,
			LogLines:  lines,
		})
	}
	var errDataJSON json.RawMessage
	if m.ErrorData.Present {
		var err error
		errDataJSON, err = encodeUnvalidatedValueJSON(m.ErrorData.Value)
		if err != nil {
			return nil, err
		}
	}
	return marshalNoEscape(struct {
		Type      string          `json:"type"`
		RequestID uint32          `json:"requestId"`
		Success   bool            `json:"success"`
		Result    string          `json:"result"`
		LogLines  []string        `json:"logLines"`
		ErrorData json.RawMessage `json:"errorData,omitempty"`
	}{
		Type:      "ActionResponse",
		RequestID: m.RequestID,
		Success:   false,
		Result:    m.ErrorMessage,
		LogLines:  lines,
		ErrorData: errDataJSON,
	})
}

// encodeUnvalidatedValueJSON permits server responses containing $-prefixed single-key objects when roundtripping.
func encodeUnvalidatedValueJSON(v Value) ([]byte, error) {
	var buf bytes.Buffer
	if err := appendValueJSON(&buf, v, false); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
