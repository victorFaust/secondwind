// Command order shows a workflow surviving a crash. Run it, stop it part-way with
// Ctrl+C, and run it again: it carries on from the step it was on.
package main

import (
	"fmt"
	"log"
	"time"

	"github.com/victorFaust/secondwind"
)

type receipt struct {
	Payment, Reservation, Tracking string
}

func main() {
	engine, err := secondwind.Open("order.journal")
	if err != nil {
		log.Fatal(err)
	}
	defer engine.Close()

	secondwind.Register(engine, "order", func(c *secondwind.Context, item string) (receipt, error) {
		var r receipt
		var err error
		if r.Payment, err = secondwind.Step(c, "charge", slow("Charging the card", "paid for "+item)); err != nil {
			return r, err
		}
		if r.Reservation, err = secondwind.Step(c, "reserve", slow("Reserving stock", "1 "+item+" reserved")); err != nil {
			return r, err
		}
		if r.Tracking, err = secondwind.Step(c, "ship", slow("Booking the courier", "TRACK-1")); err != nil {
			return r, err
		}
		return r, nil
	})

	if err := engine.Start("order-1", "order", "book"); err != nil {
		log.Fatal(err)
	}
	resumed, err := engine.Recover()
	if err != nil {
		log.Fatal(err)
	}
	r, _, err := secondwind.Result[receipt](engine, "order-1")
	if err != nil {
		log.Fatal(err)
	}
	if len(resumed) == 0 {
		fmt.Println("The order had already finished. Delete order.journal to start a new one.")
	}
	fmt.Printf("Order finished: %+v\n", r)
}

// slow stands in for a call to another system that takes a while.
func slow(doing, result string) func() (string, error) {
	return func() (string, error) {
		fmt.Printf("%s...\n", doing)
		time.Sleep(3 * time.Second)
		fmt.Println("  done")
		return result, nil
	}
}
