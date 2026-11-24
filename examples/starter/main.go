// Command starter is the smallest complete Tenacity program: one workflow,
// two activities, a worker and a client. Copy it to begin your own agent.
//
//	tenacity dev -no-worker            # terminal 1: a local server
//	go run ./examples/starter worker   # terminal 2: hosts the code below
//	go run ./examples/starter start Ada
//
// Kill the worker while a run is in its "slow" step and start it again: the
// run resumes where it stopped, and the finished step is not repeated.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"time"

	"github.com/kaushik-3009/tenacity/sdk/activity"
	"github.com/kaushik-3009/tenacity/sdk/client"
	"github.com/kaushik-3009/tenacity/sdk/worker"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

// Welcome is a workflow: ordinary Go that must be deterministic. Everything
// that touches the outside world runs in an activity.
func Welcome(ctx workflow.Context, name string) (string, error) {
	// The worker heartbeats while an activity runs; if it dies, the step is
	// retried on another worker after HeartbeatTimeout, not after a minute.
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
		HeartbeatTimeout:    3 * time.Second,
	})
	var profile string
	if err := workflow.ExecuteActivity(ctx, "LookUp", name).Get(ctx, &profile); err != nil {
		return "", err
	}
	var msg string
	if err := workflow.ExecuteActivity(ctx, "Compose", profile).Get(ctx, &msg); err != nil {
		return "", err
	}
	return msg, nil
}

// LookUp stands in for a database or API call.
func LookUp(ctx context.Context, name string) (string, error) {
	return name + " (member since 2024)", nil
}

// Compose stands in for a slow model call. The idempotency key is the same
// on every retry: pass it to APIs that charge or send.
func Compose(ctx context.Context, profile string) (string, error) {
	info := activity.GetInfo(ctx)
	log.Printf("composing for %s, attempt %d, key %s", profile, info.Attempt, info.IdempotencyKey)
	select {
	case <-time.After(5 * time.Second):
	case <-ctx.Done():
		return "", ctx.Err()
	}
	return "Welcome, " + profile + "!", nil
}

func register(w *worker.Worker) {
	worker.RegisterWorkflow(w, "Welcome", Welcome)
	worker.RegisterActivity(w, "LookUp", LookUp)
	worker.RegisterActivity(w, "Compose", Compose)
}

func main() {
	server := os.Getenv("TENACITY_SERVER") // API key: $TENACITY_API_KEY
	if server == "" {
		server = "http://127.0.0.1:7233"
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: starter worker | starter start NAME")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "worker":
		log.Printf("worker polling %s, queue starter", server)
		err = worker.NewGroup(server, worker.Options{TaskQueue: "starter"}, register).Run(ctx)
	case "start":
		name := "world"
		if len(os.Args) > 2 {
			name = os.Args[2]
		}
		c := client.New(server)
		id := fmt.Sprintf("welcome-%d", time.Now().UnixNano())
		if _, err = c.StartWorkflow(ctx, id, "Welcome", "starter", name); err == nil {
			fmt.Println("started", id)
			info, werr := c.WaitForClose(ctx, id, 200*time.Millisecond)
			if err = werr; err == nil {
				fmt.Printf("%s: %s\n", info.Status, info.Result)
			}
		}
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}
