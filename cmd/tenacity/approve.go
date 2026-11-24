package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/user"
	"text/tabwriter"
	"time"

	"github.com/kaushik-3009/tenacity/sdk/agent"
	"github.com/kaushik-3009/tenacity/sdk/client"
)

// runApprovals lists a run's pending approval requests (ADR-0017).
func runApprovals(args []string) error {
	fs := flag.NewFlagSet("approvals", flag.ExitOnError)
	srv := fs.String("server", defaultServer(), "server URL")
	id, err := oneArg(fs, args)
	if err != nil {
		return err
	}
	h, err := client.New(*srv).History(context.Background(), id)
	if err != nil {
		return err
	}
	pending := agent.PendingApprovals(h.Events, time.Now())
	if len(pending) == 0 {
		fmt.Println("no pending approvals")
		return nil
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tREQUESTED\tEXPIRES\tSUMMARY")
	for _, p := range pending {
		exp := "never"
		if p.Timeout > 0 {
			exp = p.RequestedAt.Add(p.Timeout).Local().Format(time.DateTime)
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", p.ID, p.RequestedAt.Local().Format(time.DateTime), exp, p.Summary)
	}
	return tw.Flush()
}

// runApprove answers an approval request with a signal.
func runApprove(args []string) error {
	fs := flag.NewFlagSet("approve", flag.ExitOnError)
	srv := fs.String("server", defaultServer(), "server URL")
	reqID := fs.String("id", "", "approval request ID (required; see `tenacity approvals WORKFLOW`)")
	reject := fs.Bool("reject", false, "reject instead of approve")
	by := fs.String("by", "", "who decided (default: OS user name)")
	note := fs.String("note", "", "free-text note for the workflow")
	id, err := oneArg(fs, args)
	if err != nil {
		return err
	}
	if *reqID == "" {
		return errors.New("-id is required")
	}
	if *by == "" {
		if u, err := user.Current(); err == nil {
			*by = u.Username
		}
	}
	d := agent.Decision{Approved: !*reject, By: *by, Note: *note}
	if err := client.New(*srv).SignalWorkflow(context.Background(), id, agent.ApprovalSignalPrefix+*reqID, d); err != nil {
		return err
	}
	verb := "approved"
	if *reject {
		verb = "rejected"
	}
	fmt.Printf("%s %s/%s\n", verb, id, *reqID)
	return nil
}
