package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/kaushik-3009/tenacity/sdk/agent"
	"github.com/kaushik-3009/tenacity/sdk/client"
	"github.com/kaushik-3009/tenacity/sdk/tracing"
)

// runTrace builds a run's OpenTelemetry trace from its history (ADR-0018):
// prints it as a tree, writes OTLP JSON, or exports it to a collector.
func runTrace(args []string) error {
	fs := flag.NewFlagSet("trace", flag.ExitOnError)
	srv := fs.String("server", defaultServer(), "server URL")
	otlp := fs.String("otlp", "", "export to this OTLP/HTTP traces endpoint (e.g. http://localhost:4318/v1/traces)")
	asJSON := fs.Bool("json", false, "print the OTLP JSON payload instead of a tree")
	service := fs.String("service", "tenacity", "service.name resource attribute")
	id, err := oneArg(fs, args)
	if err != nil {
		return err
	}
	ctx := context.Background()
	c := client.New(*srv)
	h, err := c.History(ctx, id)
	if err != nil {
		return err
	}
	t, err := tracing.FromHistory(tracing.Info{WorkflowID: id, RunID: h.RunID}, h.Events, time.Now(), agent.TraceEnricher)
	if err != nil {
		return err
	}
	payload, err := tracing.OTLP(*service, t)
	if err != nil {
		return err
	}
	switch {
	case *otlp != "":
		if err := tracing.Export(ctx, *otlp, payload); err != nil {
			return err
		}
		fmt.Printf("exported %d spans of %s (trace %s) to %s\n", len(t.Spans), id, t.Spans[0].TraceID, *otlp)
	case *asJSON:
		_, err = os.Stdout.Write(append(payload, '\n'))
		return err
	default:
		tracing.Tree(os.Stdout, t)
	}
	return nil
}
