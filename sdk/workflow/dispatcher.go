package workflow

import (
	"fmt"
	"runtime/debug"
)

// The dispatcher runs workflow coroutines one at a time. Each coroutine is a
// goroutine, but control is passed explicitly over channels, so exactly one
// is running at any moment and the interleaving is a pure function of the
// order in which futures become ready (ADR-0004).

type exitSignal struct{}

type coroutine struct {
	name     string
	resume   chan bool // true = run, false = exit
	yielded  chan struct{}
	cond     func() bool // nil = runnable
	started  bool
	finished bool
	panicVal any
	stack    []byte
}

type dispatcher struct {
	cos     []*coroutine
	current *coroutine
}

// PanicError is returned when workflow code panics.
type PanicError struct {
	Coroutine string
	Value     any
	Stack     string
}

func (e *PanicError) Error() string {
	return fmt.Sprintf("workflow coroutine %q panicked: %v", e.Coroutine, e.Value)
}

func (d *dispatcher) spawn(name string, fn func()) {
	co := &coroutine{name: name, resume: make(chan bool), yielded: make(chan struct{})}
	d.cos = append(d.cos, co)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(exitSignal); !ok {
					co.panicVal, co.stack = r, debug.Stack()
				}
			}
			co.finished = true
			co.yielded <- struct{}{}
		}()
		if !<-co.resume {
			return
		}
		fn()
	}()
}

// block parks the current coroutine until cond() is true. Must be called
// from inside a coroutine.
func (d *dispatcher) block(cond func() bool) {
	co := d.current
	if co == nil {
		panic("workflow: blocking call outside of a workflow coroutine")
	}
	for !cond() {
		co.cond = cond
		co.yielded <- struct{}{}
		if !<-co.resume {
			panic(exitSignal{})
		}
	}
	co.cond = nil
}

// runUntilBlocked resumes runnable coroutines in creation order until none
// can make progress.
func (d *dispatcher) runUntilBlocked() error {
	for {
		progressed := false
		for i := 0; i < len(d.cos); i++ { // len re-read: spawned coroutines run this pass
			co := d.cos[i]
			if co.finished || (co.cond != nil && !co.cond()) {
				continue
			}
			co.started = true
			d.current = co
			co.resume <- true
			<-co.yielded
			d.current = nil
			progressed = true
			if co.panicVal != nil {
				return &PanicError{Coroutine: co.name, Value: co.panicVal, Stack: string(co.stack)}
			}
		}
		if !progressed {
			return nil
		}
	}
}

// close terminates every live coroutine so no goroutines leak.
func (d *dispatcher) close() {
	for _, co := range d.cos {
		if co.finished {
			continue
		}
		co.resume <- false
		<-co.yielded
	}
}

// Unwrap exposes an error panic value, such as a *VersionError from
// GetVersion, to errors.As.
func (e *PanicError) Unwrap() error {
	err, _ := e.Value.(error)
	return err
}
