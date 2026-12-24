# secondwind

[![Tests](https://github.com/victorFaust/secondwind/actions/workflows/tests.yml/badge.svg)](https://github.com/victorFaust/secondwind/actions/workflows/tests.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/victorFaust/secondwind.svg)](https://pkg.go.dev/github.com/victorFaust/secondwind)

Multi-step jobs that pick up where they stopped after a crash.

An order has three steps: charge the card, reserve the stock, book the courier. If the
program dies after the charge, running the whole thing again charges the customer
twice. secondwind saves each finished step to a file, so a restart skips what is done
and carries on with the rest.

![The demo page after the worker was killed part-way through an order](docs/demo.png)

**Status: early.** One process and one journal file. The API may change.

## Install

```shell
go get github.com/victorFaust/secondwind@latest
```

Requires Go 1.24 or later. It has no dependencies outside the standard library.

## Use it

```go
engine, err := secondwind.Open("orders.journal")

secondwind.Register(engine, "order", func(c *secondwind.Context, item string) (Receipt, error) {
    var r Receipt
    var err error
    if r.Payment, err = secondwind.Step(c, "charge", func() (string, error) {
        return payments.Charge(c.Key("charge"), item)
    }); err != nil {
        return r, err
    }
    if r.Tracking, err = secondwind.Step(c, "ship", func() (string, error) {
        return courier.Book(c.Key("ship"), item)
    }); err != nil {
        return r, err
    }
    return r, nil
})

engine.Start("order-1", "order", "book") // saved, so it survives a crash
engine.Recover()                         // runs everything unfinished
```

Call `Recover` when your program starts. Workflows that were cut short run again from
the top, and every step that already finished returns its saved result without running.

## Retries

A step fails the workflow as soon as it returns an error, unless you let it try again:

```go
secondwind.Step(c, "charge", charge, secondwind.Retry(5, time.Second))
```

That allows 5 attempts in total, waiting 1s, 2s, 4s and 8s between them. Waits double
each time, up to one minute. For an error that trying again cannot fix, return
`secondwind.Permanent(err)` and the step stops at once.

The attempt count is kept in memory, so a crash in the middle starts it again from one.

## Undo

If the courier cannot be booked, the customer should not stay charged. Give a step an
undo, and it runs when a later step fails the workflow:

```go
payment, err := secondwind.Step(c, "charge", charge,
    secondwind.Undo(func(payment string) error { return payments.Refund(payment) }))
```

Undos run newest first, and each one gets the result its step returned. The step that
failed is not undone. The decision to undo and every finished undo are saved, so a
crash in the middle carries on with the undos that are left, and a workflow that has
started undoing never goes forward again.

An undo that returns an error leaves the workflow unfinished, and the next `Recover`
tries it again.

## Timers

A workflow can wait, for a minute or for a month:

```go
secondwind.Step(c, "welcome", sendWelcome)
secondwind.Sleep(c, "trial-period", 14*24*time.Hour)
secondwind.Step(c, "invoice", sendInvoice)
```

The time the wait ends is saved before the wait begins. If the program dies on day 3
and comes back on day 5, the workflow waits the 9 days that are left. If it comes back
after day 14, it carries on at once.

`Run` does not return while its workflow sleeps, and `Recover` runs workflows one
after another. To let long waits overlap, call `Run` for each workflow in its own
goroutine. `Inspect` reports when a sleeping workflow will wake, as `WakeAt`.

## What it guarantees

- **A finished step never runs again.** Its result is on disk before the workflow moves on.
- **The step that was running during the crash runs again.** Nothing can tell whether it
  took effect, so steps must be safe to repeat. `c.Key("charge")` is the same on every
  run, so pass it to the other system as an idempotency key.
- **A finished undo never runs again.** The undo that was running during a crash does,
  so undos must be safe to repeat too.
- **A wait is never started again.** Its end time is on disk before it begins.
- **A half-written journal line is dropped.** Each line carries a checksum. Damage
  anywhere other than the last line is reported as an error and nothing is thrown away.

The code between steps must do the same thing on every run. Anything that can change,
such as the time, a random number or a network call, belongs inside a step.

## How it is tested

`crash_test.go` runs an order in a real process and kills it at every point where the
journal is written: just before the write, half-way through it, and just after it is on
disk. That is 15 crashes. After each one it restarts the process and checks that:

- the order finished with the right receipt;
- the journal has no duplicate records;
- the only step that ran twice is the one in flight, and only when the crash came
  before its result was saved.

`undo_crash_test.go` does the same for an order whose last step fails: 21 crashes,
including ones in the middle of the undos. Each time, both earlier steps must end up
undone, in the right order, with at most the one in-flight call repeated.

`sleep_crash_test.go` does it for an order that waits between two steps: 15 crashes.
The wait must keep the end time it had before the crash, and the step after it must
not run early.

This simulates the process dying. It does not simulate power loss, where the operating
system can lose data it had not yet flushed.

## Try it

### In a browser

    go run ./examples/demo

Open http://127.0.0.1:8080, place an order, and press **Kill the worker** while it
runs. The page is served by one process and the orders run in another. The button
stops that second process dead, the way a crash would. A new one starts two seconds
later and carries on from the journal.

Each step shows how many times it really ran, so you can see that saved steps are
skipped and only the interrupted step runs twice.

### In a terminal

    go run ./examples/order

Stop it with Ctrl+C part-way and run it again. It carries on from the step it was on:

    Charging the card...
      done
    Reserving stock...
    ^C

    Reserving stock...
      done
    Booking the courier...
      done
    Order finished: {Payment:paid for book Reservation:1 book reserved Tracking:TRACK-1}

## See progress from outside

`secondwind.Inspect(path)` reads a journal without changing it and lists each
workflow with its finished steps. It is safe to call while another process is running
the workflows. The demo page uses it.

## Run the tests

Requires Go 1.24 or later.

    go test ./...

## Roadmap

- [x] Journal file with checksums and torn-write recovery
- [x] Steps that are skipped on replay
- [x] Crash test at every journal write
- [x] Retries with increasing waits for failing steps
- [x] Undo steps when a later step fails
- [ ] Attempt counts that survive a crash
- [x] Timers that survive a crash
- [ ] Waiting for outside events
- [ ] Several workers sharing one store
- [x] Web page showing each workflow's steps live, with a kill button

## License

[MIT](LICENSE)
