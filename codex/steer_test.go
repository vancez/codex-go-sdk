package codex

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/fanwenlin/codex-go-sdk/types"
)

type fakeSteerExec struct {
	mu             sync.Mutex
	runCh          chan ExecResult
	steerThreadID  string
	steerTurnID    string
	steerItems     []types.UserInput
	steerErr       error
	steerResp      *types.TurnSteerResponse
	activeByThread map[string]string
}

func (f *fakeSteerExec) Run(args CodexExecArgs) <-chan ExecResult {
	return f.runCh
}

func (f *fakeSteerExec) ActiveTurnID(threadID string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.activeByThread[threadID]
}

func (f *fakeSteerExec) SteerTurn(
	ctx context.Context,
	threadID string,
	expectedTurnID string,
	inputItems []types.UserInput,
	images []string,
) (*types.TurnSteerResponse, error) {
	f.mu.Lock()
	f.steerThreadID = threadID
	f.steerTurnID = expectedTurnID
	f.steerItems = append([]types.UserInput(nil), inputItems...)
	err := f.steerErr
	resp := f.steerResp
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if resp != nil {
		return resp, nil
	}
	return &types.TurnSteerResponse{TurnID: expectedTurnID}, nil
}

func TestThreadTracksActiveTurnAndSteers(t *testing.T) {
	exec := &fakeSteerExec{
		runCh:          make(chan ExecResult, 8),
		activeByThread: make(map[string]string),
	}
	thread := newThread(exec, types.CodexOptions{}, types.ThreadOptions{}, nil)

	// No active turn yet -> ErrNoActiveTurn
	_, err := thread.Steer(context.Background(), "early steer")
	if !errors.Is(err, ErrNoActiveTurn) {
		t.Fatalf("expected ErrNoActiveTurn before start, got %v", err)
	}

	streamed, err := thread.RunStreamed("initial prompt", types.TurnOptions{})
	if err != nil {
		t.Fatalf("RunStreamed failed: %v", err)
	}

	exec.runCh <- ExecResult{Line: `{"type":"thread.started","threadId":"thr_1"}`}
	exec.runCh <- ExecResult{Line: `{"type":"turn.started","threadId":"thr_1","turn":{"id":"turn_42"}}`}

	// Read the two startup events so Thread has processed them.
	<-streamed.Events
	ev := <-streamed.Events
	ts, ok := ev.(*types.TurnStartedEvent)
	if !ok {
		t.Fatalf("expected TurnStartedEvent, got %T", ev)
	}
	if ts.TurnId != "turn_42" || ts.ThreadId != "thr_1" {
		t.Fatalf("unexpected TurnStartedEvent: %+v", ts)
	}
	if got := thread.ActiveTurnID(); got != "turn_42" {
		t.Fatalf("expected ActiveTurnID=turn_42, got %q", got)
	}

	resp, err := thread.Steer(context.Background(), "also fix lint")
	if err != nil {
		t.Fatalf("Steer failed: %v", err)
	}
	if resp.TurnID != "turn_42" {
		t.Fatalf("expected TurnID=turn_42, got %q", resp.TurnID)
	}

	exec.mu.Lock()
	gotThread := exec.steerThreadID
	gotTurn := exec.steerTurnID
	gotItems := exec.steerItems
	exec.mu.Unlock()

	if gotThread != "thr_1" || gotTurn != "turn_42" {
		t.Fatalf("unexpected steer target thread=%q turn=%q", gotThread, gotTurn)
	}
	if len(gotItems) != 1 || gotItems[0].Text != "also fix lint" {
		t.Fatalf("unexpected steer items: %+v", gotItems)
	}

	// Finish turn -> activeTurnID must clear.
	exec.runCh <- ExecResult{Line: `{"type":"turn.completed","usage":{"inputTokens":1,"outputTokens":2}}`}
	close(exec.runCh)
	for range streamed.Events {
	}

	if got := thread.ActiveTurnID(); got != "" {
		t.Fatalf("expected cleared ActiveTurnID after turn completion, got %q", got)
	}
	_, err = thread.Steer(context.Background(), "too late")
	if !errors.Is(err, ErrNoActiveTurn) {
		t.Fatalf("expected ErrNoActiveTurn after completion, got %v", err)
	}
}

func TestAppServerExecSteerTurnWireProtocolAndRPCError(t *testing.T) {
	inReader, inWriter := io.Pipe()
	outReader, outWriter := io.Pipe()

	exec := &AppServerExec{
		stdin:        inWriter,
		stdout:       outReader,
		pending:      make(map[int64]chan rpcEnvelope),
		subs:         make(map[chan appEvent]struct{}),
		knownThreads: make(map[string]struct{}),
		activeTurns:  make(map[string]string),
	}
	// Mark startOnce already done so ensureStarted succeeds without spawning a binary.
	exec.startOnce.Do(func() {})
	go exec.readStdout()
	defer func() {
		_ = inWriter.Close()
		_ = outWriter.Close()
		_ = inReader.Close()
		_ = outReader.Close()
	}()

	var seenRequests []map[string]interface{}
	var reqMu sync.Mutex
	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		scanner := bufio.NewScanner(inReader)
		callCount := 0
		for scanner.Scan() {
			var req map[string]interface{}
			if err := json.Unmarshal(scanner.Bytes(), &req); err != nil {
				continue
			}
			reqMu.Lock()
			seenRequests = append(seenRequests, req)
			reqMu.Unlock()
			callCount++
			id := req["id"]
			var resp map[string]interface{}
			if callCount == 1 {
				resp = map[string]interface{}{
					"id":     id,
					"result": map[string]interface{}{"turnId": "turn_1"},
				}
			} else {
				resp = map[string]interface{}{
					"id": id,
					"error": map[string]interface{}{
						"code":    -32600,
						"message": "no active turn to steer",
					},
				}
			}
			raw, _ := json.Marshal(resp)
			_, _ = outWriter.Write(append(raw, '\n'))
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	resp, err := exec.SteerTurn(ctx, "thr_9", "turn_1", []types.UserInput{types.NewTextInput("check edge case")}, nil)
	if err != nil {
		t.Fatalf("first SteerTurn failed: %v", err)
	}
	if resp.TurnID != "turn_1" {
		t.Fatalf("expected turn_1, got %q", resp.TurnID)
	}

	// Second call receives -32600 -> must wrap ErrNoActiveTurn and satisfy IsNoActiveTurnError.
	_, err = exec.SteerTurn(ctx, "thr_9", "turn_1", []types.UserInput{types.NewTextInput("late steer")}, nil)
	if err == nil {
		t.Fatalf("expected error on second SteerTurn")
	}
	if !errors.Is(err, ErrNoActiveTurn) {
		t.Fatalf("expected ErrNoActiveTurn, got %v", err)
	}
	if !IsNoActiveTurnError(err) {
		t.Fatalf("expected IsNoActiveTurnError=true, got false for %v", err)
	}
	var rpcErr *RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != -32600 {
		t.Fatalf("expected wrapped *RPCError(-32600), got %v", err)
	}

	reqMu.Lock()
	defer reqMu.Unlock()
	if len(seenRequests) != 2 {
		t.Fatalf("expected 2 requests, got %d", len(seenRequests))
	}
	first := seenRequests[0]
	if first["method"] != "turn/steer" {
		t.Fatalf("expected method turn/steer, got %v", first["method"])
	}
	params, ok := first["params"].(map[string]interface{})
	if !ok {
		t.Fatalf("expected params object, got %T", first["params"])
	}
	if params["threadId"] != "thr_9" || params["expectedTurnId"] != "turn_1" {
		t.Fatalf("unexpected params: %+v", params)
	}
	inputSlice, ok := params["input"].([]interface{})
	if !ok || len(inputSlice) != 1 {
		t.Fatalf("unexpected input slice: %+v", params["input"])
	}
	firstInput, _ := inputSlice[0].(map[string]interface{})
	if firstInput["type"] != "text" || firstInput["text"] != "check edge case" {
		t.Fatalf("unexpected first input item: %+v", firstInput)
	}
}
