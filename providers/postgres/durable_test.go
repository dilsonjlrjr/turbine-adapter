package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/YakirOren/turbine"

	"github.com/turbine-adapter/turbinedb"
	"github.com/turbine-adapter/turbinedb/providers/postgres"
)

// A "process death" is a Shutdown of the first runtime (the force-cancel that
// follows the drain leaves a waiting workflow PENDING) and a Launch of a new
// runtime, with a new connection pool, on the same PostgreSQL schema.

const parkTimeout = 10 * time.Second

func sleepWF(ctx turbine.Context, d time.Duration) (string, error) {
	if err := turbine.Sleep(ctx, d); err != nil {
		return "", err
	}
	return "done", nil
}

func recvTimeoutWF(ctx turbine.Context, d time.Duration) (string, error) {
	_, ok, err := turbine.Recv[string](ctx, "never", d)
	if err != nil {
		return "", err
	}
	if ok {
		return "received", nil
	}
	return "timed out", nil
}

func recvTwiceWF(ctx turbine.Context, _ string) (string, error) {
	first, ok, err := turbine.Recv[string](ctx, "t", time.Hour)
	if err != nil || !ok {
		return "", err
	}
	_, again, err := turbine.Recv[string](ctx, "t", 2*time.Second)
	if err != nil {
		return "", err
	}
	if again {
		return first + "+duplicate", nil
	}
	return first, nil
}

func recvForeverWF(ctx turbine.Context, _ string) (string, error) {
	msg, _, err := turbine.Recv[string](ctx, "go", time.Hour)
	return msg, err
}

// launchNode starts a standalone runtime on a fresh connection pool of schema.
func launchNode[P, R any](t *testing.T, schema string, wf turbine.Workflow[P, R], opts ...turbine.WorkflowRegistrationOption) *turbinedb.Standalone {
	t.Helper()
	tcfg := quietTurbine()
	tcfg.ShutdownTimeout = 200 * time.Millisecond
	tcfg.SystemDatabase = openSchema(t, schema, nil)
	s, err := turbinedb.NewStandalone(turbinedb.Config{DataDir: t.TempDir(), Turbine: tcfg})
	if err != nil {
		t.Fatalf("NewStandalone: %v", err)
	}
	t.Cleanup(s.Shutdown)
	turbine.Register(s.Runtime, wf, opts...)
	if err := s.Launch(); err != nil {
		t.Fatalf("Launch: %v", err)
	}
	return s
}

// inspector opens an extra connection pool for reading state between runtimes.
func inspector(t *testing.T, schema string) *postgres.DB {
	t.Helper()
	db := openSchema(t, schema, nil)
	t.Cleanup(func() { db.Shutdown(context.Background(), 5*time.Second) })
	return db
}

// waitParked blocks until step stepName exists for the workflow.
func waitParked(t *testing.T, db *postgres.DB, id, stepName string) {
	t.Helper()
	deadline := time.Now().Add(parkTimeout)
	for time.Now().Before(deadline) {
		steps, err := db.GetWorkflowSteps(context.Background(), turbine.GetWorkflowStepsInput{WorkflowID: id})
		if err != nil {
			t.Fatal(err)
		}
		for _, st := range steps {
			if st.FunctionName == stepName {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("workflow %s never reached step %s", id, stepName)
}

func recoveryAttempts(t *testing.T, schema, id string) (status string, attempts int) {
	t.Helper()
	err := adminConn(t).QueryRow(context.Background(),
		`SELECT status, recovery_attempts FROM "`+schema+`".workflow_status WHERE id = $1`, id).Scan(&status, &attempts)
	if err != nil {
		t.Fatal(err)
	}
	return status, attempts
}

func between(t *testing.T, what string, got, lo, hi time.Duration) {
	t.Helper()
	t.Logf("%s: %v (want %v..%v)", what, got.Round(10*time.Millisecond), lo, hi)
	if got < lo || got > hi {
		t.Errorf("%s = %v, want between %v and %v", what, got, lo, hi)
	}
}

func TestDurableSleepResumesWithRemainingTime(t *testing.T) {
	schema := randomSchema()
	t.Cleanup(func() { dropSchema(t, schema) })
	insp := inspector(t, schema)
	const id = "durable-sleep"

	begin := time.Now()
	n1 := launchNode(t, schema, sleepWF)
	if _, err := turbine.Run(n1.Runtime, sleepWF, 10*time.Second, turbine.WithID(id)); err != nil {
		t.Fatal(err)
	}
	waitParked(t, insp, id, "pt.sleep")
	time.Sleep(3*time.Second - time.Since(begin))
	n1.Shutdown()
	if st, _ := recoveryAttempts(t, schema, id); st != string(turbine.StatusPending) {
		t.Fatalf("status after shutdown = %s, want PENDING", st)
	}

	resume := time.Now()
	n2 := launchNode(t, schema, sleepWF)
	got, err := turbine.Retrieve[string](n2.Runtime, id).GetResult()
	if err != nil || got != "done" {
		t.Fatalf("result = %q, %v", got, err)
	}
	between(t, "sleep after resume", time.Since(resume), 5500*time.Millisecond, 8500*time.Millisecond)
	between(t, "total wall time", time.Since(begin), 9500*time.Millisecond, 11500*time.Millisecond)
}

func TestDurableRecvTimeoutResumes(t *testing.T) {
	schema := randomSchema()
	t.Cleanup(func() { dropSchema(t, schema) })
	insp := inspector(t, schema)
	const id = "durable-recv-timeout"

	begin := time.Now()
	n1 := launchNode(t, schema, recvTimeoutWF)
	if _, err := turbine.Run(n1.Runtime, recvTimeoutWF, 10*time.Second, turbine.WithID(id)); err != nil {
		t.Fatal(err)
	}
	waitParked(t, insp, id, "pt.recv")
	time.Sleep(3*time.Second - time.Since(begin))
	n1.Shutdown()

	resume := time.Now()
	n2 := launchNode(t, schema, recvTimeoutWF)
	got, err := turbine.Retrieve[string](n2.Runtime, id).GetResult()
	if err != nil || got != "timed out" {
		t.Fatalf("result = %q, %v; want a timeout (ok == false)", got, err)
	}
	between(t, "recv timeout after resume", time.Since(resume), 5500*time.Millisecond, 8500*time.Millisecond)
	between(t, "total wall time", time.Since(begin), 9500*time.Millisecond, 11500*time.Millisecond)
}

func TestDurableRecvDeliversDowntimeMessageOnce(t *testing.T) {
	schema := randomSchema()
	t.Cleanup(func() { dropSchema(t, schema) })
	insp := inspector(t, schema)
	const id = "durable-recv-msg"

	n1 := launchNode(t, schema, recvTwiceWF)
	if _, err := turbine.Run(n1.Runtime, recvTwiceWF, "", turbine.WithID(id)); err != nil {
		t.Fatal(err)
	}
	waitParked(t, insp, id, "pt.recv")
	n1.Shutdown()

	// Sent while no runtime is alive.
	msg := `"hello"`
	if err := insp.Send(context.Background(), turbine.SendInput{DestinationUUID: id, Topic: "t", Message: &msg}); err != nil {
		t.Fatal(err)
	}

	n2 := launchNode(t, schema, recvTwiceWF)
	got, err := turbine.Retrieve[string](n2.Runtime, id).GetResult()
	if err != nil || got != "hello" {
		t.Fatalf("result = %q, %v; want hello exactly once (second Recv must time out)", got, err)
	}
	var consumed int
	if err := adminConn(t).QueryRow(context.Background(),
		`SELECT count(*) FROM "`+schema+`".notifications WHERE destination_id = $1 AND consumed`, id).Scan(&consumed); err != nil {
		t.Fatal(err)
	}
	if consumed != 1 {
		t.Fatalf("consumed notifications = %d, want 1", consumed)
	}
}

func TestRestartsDoNotExhaustRecoveryAttempts(t *testing.T) {
	schema := randomSchema()
	t.Cleanup(func() { dropSchema(t, schema) })
	insp := inspector(t, schema)
	const id = "durable-recv-restarts"
	const restarts = 5
	maxRetries := turbine.WithMaxRetries(2)

	n := launchNode(t, schema, recvForeverWF, maxRetries)
	if _, err := turbine.Run(n.Runtime, recvForeverWF, "", turbine.WithID(id)); err != nil {
		t.Fatal(err)
	}
	waitParked(t, insp, id, "pt.recv")
	n.Shutdown()

	for i := range restarts {
		n = launchNode(t, schema, recvForeverWF, maxRetries)
		waitParked(t, insp, id, "pt.recv")
		n.Shutdown()
		st, attempts := recoveryAttempts(t, schema, id)
		t.Logf("restart %d: status=%s recovery_attempts=%d", i+1, st, attempts)
		if st != string(turbine.StatusPending) {
			t.Fatalf("restart %d: status = %s, want PENDING (attempts=%d)", i+1, st, attempts)
		}
	}

	n = launchNode(t, schema, recvForeverWF, maxRetries)
	if err := n.Runtime.SendToWorkflow(id, "finally", "go"); err != nil {
		t.Fatal(err)
	}
	got, err := turbine.Retrieve[string](n.Runtime, id).GetResult()
	if err != nil || got != "finally" {
		t.Fatalf("result = %q, %v", got, err)
	}
}
