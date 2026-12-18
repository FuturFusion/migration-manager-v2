package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"

	"github.com/FuturFusion/migration-manager/internal/migratekit/importerr"
	"github.com/FuturFusion/migration-manager/internal/migratekit/logingate"
	"github.com/FuturFusion/migration-manager/shared/api"
)

// loginReportAttempts and loginReportWait bound the delivery of one refusal report.
var (
	loginReportAttempts = 5
	loginReportWait     = 2 * time.Second
)

// loginGateBudget bounds the wait for an answer to one authorization request; loginGateWait is the first pause between
// two requests, doubled up to loginGateMaxWait. A restart or an upgrade of the migration manager must not stop a copy.
var (
	loginGateBudget  = 2 * time.Minute
	loginGateWait    = 2 * time.Second
	loginGateMaxWait = 15 * time.Second
)

// loginLatch is a login that the source refused in this worker process. While it holds, the worker logs in with no
// credentials of its identity. It lives only in memory (#466).
type loginLatch struct {
	grant   string
	boot    string
	started uint64

	// held marks a hold that the migration manager answered, not a login that this worker saw refused.
	held bool
}

// errLoginRejected is a login request that the migration manager rejected (HTTP 401 or 403): no permission.
var errLoginRejected = errors.New("The migration manager rejected the login request")

// released reports whether answer shows a save of the source that completed after the refused login. A latch with no
// baseline (a refusal of a login that the migration manager did not answer) is never released by an answer: the first
// answer sets its baseline.
func (l *loginLatch) released(answer api.WorkerLoginAnswer) bool {
	if l.boot == "" {
		return false
	}

	if answer.BootID == l.boot {
		return answer.Committed > l.started
	}

	return answer.Committed >= 1
}

// loginGate asks the migration manager before each login of one command to the VMware source, and reports a login that
// the source refused (#466).
type loginGate struct {
	w         *Worker
	command   api.WorkerCommandType
	execution string
	identity  [sha256.Size]byte

	// suffix follows every text of a command that can find the source VM off.
	suffix string

	mu      sync.Mutex
	err     error
	reports []<-chan struct{}
}

// loginIdentity returns a private hash of the login identity of a VMware command source. It is never sent or logged.
func loginIdentity(cmd api.WorkerCommand) ([sha256.Size]byte, bool) {
	src, _, err := commandSource(cmd)
	if err != nil {
		return [sha256.Size]byte{}, false
	}

	var props api.VMwareProperties
	err = json.Unmarshal(src.Properties, &props)
	if err != nil {
		return [sha256.Size]byte{}, false
	}

	raw, err := json.Marshal([]string{props.Endpoint, props.Username, props.Password})
	if err != nil {
		return [sha256.Size]byte{}, false
	}

	return sha256.Sum256(raw), true
}

// newLoginGate returns the gate of a command that the migration manager gates, else nil.
func (w *Worker) newLoginGate(cmd api.WorkerCommand) *loginGate {
	if !cmd.LoginGate {
		return nil
	}

	g := &loginGate{w: w, command: cmd.Command, execution: cmd.ExecutionID}
	if cmd.Command == api.WORKERCOMMAND_FINALIZE_IMPORT || cmd.Command == api.WORKERCOMMAND_POST_IMPORT {
		g.suffix = api.WorkerLoginSourceOffText
	}

	identity, ok := loginIdentity(cmd)
	if !ok || cmd.ExecutionID == "" {
		g.err = importerr.Mark(importerr.StageConnect, importerr.Terminal, &logingate.HeldError{Message: api.WorkerLoginDeniedText + g.suffix})
		return g
	}

	g.identity = identity
	for _, latch := range w.loginLatch(identity) {
		if latch.grant != "" {
			g.startReport(latch.grant)
		}
	}

	return g
}

// Err returns the error that ends the command, or nil.
func (g *loginGate) Err() error {
	g.mu.Lock()
	defer g.mu.Unlock()

	return g.err
}

// hold ends the logins of the command. The caller holds g.mu.
func (g *loginGate) hold(text string) error {
	if g.err == nil {
		g.err = importerr.Mark(importerr.StageConnect, importerr.Terminal, &logingate.HeldError{Message: text + g.suffix})
	}

	return g.err
}

// Before asks the migration manager for the permission of one login. Every answer is obeyed. With no answer within
// loginGateBudget, the worker logs in once without a grant, unless a refusal of these credentials is known here.
func (g *loginGate) Before(ctx context.Context) (func(), error) {
	err := g.Err()
	if err != nil {
		return nil, err
	}

	req := api.WorkerLoginRequest{Action: api.WorkerLoginAuthorize, Command: g.command, ExecutionID: g.execution}
	answer, answered, err := g.ask(ctx, req)
	if err != nil {
		return nil, err
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	if answer.Result == api.WorkerLoginHeld {
		g.w.setHeldLatch(g.identity, answer)
	}

	if g.err != nil {
		return nil, g.err
	}

	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}

	free := g.w.releaseLoginLatch(g.identity, answer)
	switch {
	case !answered && !free:
		return nil, g.hold(g.w.latchText(g.identity))
	case !answered:
		// No answer in the budget and no refusal known here: one login without a grant. Its refusal latches at once.
		slog.Warn("The migration manager did not answer the login request in time, the worker logs in without its permission")
		answer = api.WorkerLoginAnswer{Result: api.WorkerLoginAllowUnbound}
	case !free && (answer.Result == api.WorkerLoginAllow || answer.Result == api.WorkerLoginAllowUnbound):
		return nil, g.hold(g.w.latchText(g.identity))
	}

	switch answer.Result {
	case api.WorkerLoginAllow, api.WorkerLoginAllowUnbound:
	case api.WorkerLoginHeld:
		return nil, g.hold(api.WorkerLoginHeldText)
	case api.WorkerLoginChanged:
		return nil, g.hold(api.WorkerLoginChangedText)
	default:
		return nil, g.hold(api.WorkerLoginDeniedText)
	}

	var once sync.Once
	return func() { once.Do(func() { g.loginRefused(answer) }) }, nil
}

// ask sends an authorization request until an answer comes or loginGateBudget ends; answered is false when the budget
// ended with no answer. Only a cancelled ctx is an error.
func (g *loginGate) ask(ctx context.Context, req api.WorkerLoginRequest) (api.WorkerLoginAnswer, bool, error) {
	deadline := time.Now().Add(loginGateBudget)
	wait := loginGateWait
	for {
		reqCtx, cancel := context.WithDeadline(ctx, deadline)
		answer, err := g.w.loginRequest(reqCtx, req)
		cancel()
		if err == nil {
			return answer, true, nil
		}

		// A rejected request is a decision, not a missing answer.
		if errors.Is(err, errLoginRejected) {
			return api.WorkerLoginAnswer{Result: api.WorkerLoginDenied}, true, nil
		}

		if ctx.Err() != nil {
			return api.WorkerLoginAnswer{}, false, context.Cause(ctx)
		}

		slog.Warn("The migration manager did not answer a login request")
		left := time.Until(deadline)
		if left <= 0 {
			return api.WorkerLoginAnswer{}, false, nil
		}

		t := time.NewTimer(min(wait, left))
		select {
		case <-ctx.Done():
			t.Stop()
			return api.WorkerLoginAnswer{}, false, context.Cause(ctx)
		case <-t.C:
		}

		wait = min(wait*2, loginGateMaxWait)
	}
}

// loginRefused stops every later login of the command and of the worker process with these credentials at once, then
// reports the refusal in the background.
func (g *loginGate) loginRefused(answer api.WorkerLoginAnswer) {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.err = importerr.Mark(importerr.StageConnect, importerr.Terminal, &logingate.RefusedError{Message: api.WorkerLoginRefusedText + g.suffix})

	g.w.setLoginLatch(g.identity, answer)
	if answer.GrantID == "" {
		return
	}

	g.startReport(answer.GrantID)
}

// Called during construction or with g.mu held.
func (g *loginGate) startReport(id string) {
	done := make(chan struct{})
	g.reports = append(g.reports, done)
	go func() {
		defer close(done)
		g.report(context.Background(), id)
	}()
}

// report delivers the refusal of one grant, with a bounded number of attempts.
func (g *loginGate) report(ctx context.Context, grant string) {
	req := api.WorkerLoginRequest{Action: api.WorkerLoginRefused, GrantID: grant}
	for attempt := range loginReportAttempts {
		if attempt > 0 {
			t := time.NewTimer(loginReportWait)
			select {
			case <-ctx.Done():
				t.Stop()
				return
			case <-t.C:
			}
		}

		answer, err := g.w.loginRequest(ctx, req)
		if err == nil {
			slog.Info("Reported a refused VMware login", slog.String("result", answer.Result))
			return
		}

		slog.Warn("Failed to report a refused VMware login")
	}
}

func (g *loginGate) waitReports() {
	g.mu.Lock()
	reports := slices.Clone(g.reports)
	g.mu.Unlock()

	for _, done := range reports {
		<-done
	}
}

// refusedGrants waits for the reports of the command and returns the refused grants for its failure report, the
// latched grants of the worker process included.
func (g *loginGate) refusedGrants() []string {
	g.waitReports()
	var grants []string
	for _, latch := range g.w.loginLatch(g.identity) {
		if latch.grant != "" && !slices.Contains(grants, latch.grant) {
			grants = append(grants, latch.grant)
		}
	}

	return grants[:min(len(grants), api.WorkerLoginMaxGrants)]
}

// loginLatch returns the latch of an identity, or nil.
func (w *Worker) loginLatch(identity [sha256.Size]byte) []loginLatch {
	w.latchMu.Lock()
	defer w.latchMu.Unlock()

	return slices.Clone(w.latches[identity])
}

// setHeldLatch records a hold that the migration manager answered for an identity.
func (w *Worker) setHeldLatch(identity [sha256.Size]byte, answer api.WorkerLoginAnswer) {
	w.latchMu.Lock()
	defer w.latchMu.Unlock()

	if w.latches == nil {
		w.latches = make(map[[sha256.Size]byte][]loginLatch)
	}

	item := loginLatch{boot: answer.BootID, started: answer.Started, held: true}
	if !slices.Contains(w.latches[identity], item) {
		w.latches[identity] = append(w.latches[identity], item)
	}
}

// latchText is the text of a login that a latch stops: the hold text when only holds of the migration manager latch the
// identity, else the refusal text.
func (w *Worker) latchText(identity [sha256.Size]byte) string {
	w.latchMu.Lock()
	defer w.latchMu.Unlock()

	for _, item := range w.latches[identity] {
		if !item.held {
			return api.WorkerLoginRefusedText
		}
	}

	return api.WorkerLoginHeldText
}

// Keep separate save boundaries for siblings and for a login without a grant.
func (w *Worker) setLoginLatch(identity [sha256.Size]byte, answer api.WorkerLoginAnswer) {
	w.latchMu.Lock()
	defer w.latchMu.Unlock()

	if w.latches == nil {
		w.latches = make(map[[sha256.Size]byte][]loginLatch)
	}

	item := loginLatch{grant: answer.GrantID, boot: answer.BootID, started: answer.Started}
	if !slices.Contains(w.latches[identity], item) {
		w.latches[identity] = append(w.latches[identity], item)
	}
}

// Only a later authorization can release a latch. The first answer after an outage only sets its baseline.
func (w *Worker) releaseLoginLatch(identity [sha256.Size]byte, answer api.WorkerLoginAnswer) bool {
	w.latchMu.Lock()
	defer w.latchMu.Unlock()

	items := w.latches[identity]
	if answer.BootID == "" || len(items) == 0 {
		return len(items) == 0
	}

	keep := items[:0]
	for _, item := range items {
		if item.boot == "" {
			item.boot, item.started = answer.BootID, answer.Started
		} else if (answer.Result == api.WorkerLoginAllow || answer.Result == api.WorkerLoginAllowUnbound) && item.released(answer) {
			continue
		}

		keep = append(keep, item)
	}

	if len(keep) > 0 {
		w.latches[identity] = keep
		return false
	}

	delete(w.latches, identity)
	return true
}

// loginRequest sends one login request to the migration manager. Any failure, a missing answer included, is an error.
func (w *Worker) loginRequest(ctx context.Context, req api.WorkerLoginRequest) (api.WorkerLoginAnswer, error) {
	content, err := json.Marshal(req)
	if err != nil {
		return api.WorkerLoginAnswer{}, err
	}

	timeout := requestTimeout
	if req.Action == api.WorkerLoginRefused {
		timeout = statusSendTimeout
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	httpReq, err := w.newRequest(ctx, "/internal/worker/"+w.uuid+"/:login", http.MethodPost, "", bytes.NewReader(content))
	if err != nil {
		return api.WorkerLoginAnswer{}, err
	}

	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := w.send(httpReq)
	if err != nil {
		return api.WorkerLoginAnswer{}, w.redact(err)
	}

	defer closeBody(resp)
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return api.WorkerLoginAnswer{}, errLoginRejected
	}

	if resp.StatusCode != http.StatusOK {
		return api.WorkerLoginAnswer{}, fmt.Errorf("Received HTTP status %d from the login endpoint", resp.StatusCode)
	}

	var response incusAPI.Response
	dec := json.NewDecoder(resp.Body)
	if dec.Decode(&response) != nil || dec.Decode(new(any)) != io.EOF || ctx.Err() != nil ||
		response.Type != incusAPI.SyncResponse || response.StatusCode != http.StatusOK || response.Code != 0 || response.Error != "" {
		return api.WorkerLoginAnswer{}, errors.New("Invalid login response")
	}

	var answer api.WorkerLoginAnswer
	invalid := errors.New("Invalid login decision")
	if responseToStruct(&response, &answer) != nil || answer.Result == "" {
		return api.WorkerLoginAnswer{}, invalid
	}

	if req.Action == api.WorkerLoginRefused {
		switch answer.Result {
		case api.WorkerLoginPublished, api.WorkerLoginStale, api.WorkerLoginDuplicate, api.WorkerLoginUnbound:
			return answer, nil
		default:
			return api.WorkerLoginAnswer{}, invalid
		}
	}

	allow := answer.Result == api.WorkerLoginAllow || answer.Result == api.WorkerLoginAllowUnbound
	if allow || answer.BootID != "" {
		var counts struct {
			Started   *uint64 `json:"started"`
			Committed *uint64 `json:"committed"`
		}

		boot, bootErr := uuid.Parse(answer.BootID)
		if bootErr != nil || boot == uuid.Nil || responseToStruct(&response, &counts) != nil ||
			counts.Started == nil || counts.Committed == nil || answer.Committed > answer.Started {
			if !allow {
				return api.WorkerLoginAnswer{Result: answer.Result}, nil
			}

			return api.WorkerLoginAnswer{}, invalid
		}

		answer.BootID = boot.String()
	}

	if allow {
		grant, grantErr := uuid.Parse(answer.GrantID)
		if grantErr != nil || grant == uuid.Nil {
			return api.WorkerLoginAnswer{}, invalid
		}

		answer.GrantID = grant.String()
	} else {
		answer.GrantID = ""
	}

	return answer, nil
}
