package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"text/tabwriter"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/sdk/client"
)

const scheduleUsage = `usage: tenacity schedule <create|list|describe|pause|unpause|trigger|delete> [flags]

  create   -id ID -type TYPE (-cron "M H DOM MON DOW" | -every DURATION)
           [-input JSON] [-queue Q] [-overlap skip|allow] [-paused]
  list     list schedules
  describe ID
  pause ID / unpause ID
  trigger ID   fire now (the overlap policy applies)
  delete ID    delete the schedule (runs it started are not touched)

Cron expressions are in UTC. Each fire starts the workflow ID
<schedule ID>-<fire time, e.g. 20261125T090000Z>.
`

// runSchedule manages schedules (ADR-0030).
func runSchedule(args []string) error {
	if len(args) == 0 {
		fmt.Fprint(os.Stderr, scheduleUsage)
		return errors.New("missing subcommand")
	}
	sub, args := args[0], args[1:]
	fs := flag.NewFlagSet("schedule "+sub, flag.ExitOnError)
	srv := fs.String("server", defaultServer(), "server URL")
	ctx := context.Background()
	switch sub {
	case "create":
		id := fs.String("id", "", "schedule ID (required)")
		typ := fs.String("type", "", "workflow type (required)")
		cron := fs.String("cron", "", `five-field cron expression in UTC, e.g. "0 9 * * 1-5"`)
		every := fs.Duration("every", 0, "fixed interval, e.g. 10m")
		input := fs.String("input", "null", "workflow input as JSON")
		queue := fs.String("queue", "default", "task queue")
		overlap := fs.String("overlap", "skip", "when the previous run is still open: skip or allow")
		paused := fs.Bool("paused", false, "create paused")
		_ = fs.Parse(args)
		if *id == "" || *typ == "" {
			return errors.New("-id and -type are required")
		}
		if !json.Valid([]byte(*input)) {
			return fmt.Errorf("-input is not valid JSON: %s", *input)
		}
		sc, err := client.New(*srv).CreateSchedule(ctx, api.Schedule{ScheduleID: *id, WorkflowType: *typ, TaskQueue: *queue,
			Spec: api.ScheduleSpec{Cron: *cron, Every: *every}, Input: json.RawMessage(*input),
			Overlap: api.OverlapPolicy(*overlap), Paused: *paused})
		if err != nil {
			return err
		}
		fmt.Printf("created schedule %s; next fire %s\n", sc.ScheduleID, fireTime(sc))
		return nil
	case "list":
		_ = fs.Parse(args)
		l, err := client.New(*srv).ListSchedules(ctx)
		if err != nil {
			return err
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "ID\tSPEC\tTYPE\tNEXT FIRE\tFIRES\tSKIPS\tLAST WORKFLOW")
		for _, sc := range l {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d\t%d\t%s\n", sc.ScheduleID, specText(sc.Spec), sc.WorkflowType, fireTime(sc), sc.Fires, sc.Skips, sc.LastWorkflowID)
		}
		return tw.Flush()
	case "describe", "pause", "unpause", "trigger", "delete":
		id, err := oneArg(fs, args)
		if err != nil {
			return err
		}
		c := client.New(*srv)
		switch sub {
		case "describe":
			sc, err := c.GetSchedule(ctx, id)
			if err != nil {
				return err
			}
			return printJSON(sc)
		case "pause", "unpause":
			if err := c.PauseSchedule(ctx, id, sub == "pause"); err != nil {
				return err
			}
			fmt.Printf("%sd schedule %s\n", sub, id)
		case "trigger":
			wf, err := c.TriggerSchedule(ctx, id)
			if err != nil {
				return err
			}
			fmt.Printf("triggered schedule %s: workflow_id=%s\n", id, wf)
		case "delete":
			if err := c.DeleteSchedule(ctx, id); err != nil {
				return err
			}
			fmt.Printf("deleted schedule %s\n", id)
		}
		return nil
	}
	fmt.Fprint(os.Stderr, scheduleUsage)
	return fmt.Errorf("unknown schedule subcommand %q", sub)
}

func specText(s api.ScheduleSpec) string {
	if s.Cron != "" {
		return "cron " + s.Cron
	}
	return "every " + s.Every.String()
}

func fireTime(sc api.Schedule) string {
	switch {
	case sc.Paused:
		return "paused"
	case sc.NextFireAt == nil:
		return "-"
	}
	return sc.NextFireAt.UTC().Format(time.RFC3339)
}
