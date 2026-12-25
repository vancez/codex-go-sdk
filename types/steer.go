package types

// TurnSteerParams is the payload for the Codex app-server turn/steer RPC.
type TurnSteerParams struct {
	ThreadID       string                   `json:"threadId"`
	ExpectedTurnID string                   `json:"expectedTurnId"`
	Input          []map[string]interface{} `json:"input"`
}

// TurnSteerResponse is the result returned by the Codex app-server turn/steer RPC.
type TurnSteerResponse struct {
	TurnID string `json:"turnId"`
}
