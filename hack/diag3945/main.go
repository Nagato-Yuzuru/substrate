// Command diag3945 makes DeleteActor overlap other actor operations and
// prints one CSV row per RPC.
package main

import (
	"context"
	"encoding/csv"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"strconv"
	"sync"
	"time"

	ateapi "go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/ateclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	atespace  = flag.String("atespace", "ate-demo-counter", "")
	template  = flag.String("template", "counter", "")
	actors    = flag.Int("actors", 4, "concurrent actors")
	rounds    = flag.Int("rounds", 10, "rounds per actor")
	scenario  = flag.String("scenario", "suspend", "suspend or retry")
	maxDelay  = flag.Duration("max-delay", 500*time.Millisecond, "suspend: max delay from suspend to delete")
	shortWait = flag.Duration("short-deadline", 300*time.Millisecond, "retry: deadline of the first delete")
	endpoint  = flag.String("endpoint", "", "")
	mode      = flag.String("mode", "sync", "suspend: sync or async")
)

type recorder struct {
	mu sync.Mutex
	w  *csv.Writer
}

func (r *recorder) rec(actor string, round int, op string, start time.Time, err error) {
	code, msg := codes.OK, ""
	if err != nil {
		s, _ := status.FromError(err)
		code, msg = s.Code(), s.Message()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	_ = r.w.Write([]string{start.UTC().Format(time.RFC3339Nano), actor, strconv.Itoa(round), op, code.String(),
		strconv.FormatInt(time.Since(start).Milliseconds(), 10), msg})
	r.w.Flush()
}

func main() {
	flag.Parse()
	ctx := context.Background()
	cli, err := ateclient.NewClient(ctx, "", "", *endpoint, "", false)
	if err != nil {
		log.Fatal(err)
	}
	defer cli.Close()

	r := &recorder{w: csv.NewWriter(os.Stdout)}
	_ = r.w.Write([]string{"start", "actor", "round", "op", "code", "ms", "msg"})

	var wg sync.WaitGroup
	for i := range *actors {
		name := fmt.Sprintf("diag-%d", i)
		wg.Go(func() {
			for round := range *rounds {
				if err := runRound(ctx, cli, r, name, round); err != nil {
					log.Printf("%s round %d: %v", name, round, err)
				}
			}
		})
	}
	wg.Wait()
}

func ref(name string) *ateapi.ObjectRef {
	return &ateapi.ObjectRef{Atespace: *atespace, Name: name}
}

func call(ctx context.Context, r *recorder, name string, round int, op string, timeout time.Duration, f func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	start := time.Now()
	err := f(ctx)
	r.rec(name, round, op, start, err)
	return err
}

func runRound(ctx context.Context, cli *ateclient.Client, r *recorder, name string, round int) error {
	err := call(ctx, r, name, round, "create", time.Minute, func(ctx context.Context) error {
		_, err := cli.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: *atespace, Name: name},
			ActorTemplate: ref(*template),
		}})
		return err
	})
	if err != nil && status.Code(err) != codes.AlreadyExists {
		return err
	}
	if err := call(ctx, r, name, round, "resume", 2*time.Minute, func(ctx context.Context) error {
		_, err := cli.ResumeActor(ctx, &ateapi.ResumeActorRequest{Actor: ref(name)})
		return err
	}); err != nil {
		return err
	}

	del := func(ctx context.Context) error {
		_, err := cli.DeleteActor(ctx, &ateapi.DeleteActorRequest{Actor: ref(name)})
		return err
	}

	switch *scenario {
	case "suspend":
		var wg sync.WaitGroup
		wg.Go(func() {
			_ = call(ctx, r, name, round, "suspend", 2*time.Minute, func(ctx context.Context) error {
				_, err := cli.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: ref(name), Options: &ateapi.SuspendOptions{Mode: durability()}})
				return err
			})
		})
		time.Sleep(rand.N(*maxDelay + 1))
		err := call(ctx, r, name, round, "delete", 2*time.Minute, del)
		wg.Wait()
		if err != nil {
			return cleanup(ctx, r, name, round, del)
		}
	case "retry":
		if err := call(ctx, r, name, round, "delete-short", *shortWait, del); err == nil {
			return nil
		}
		if err := call(ctx, r, name, round, "delete-retry", 2*time.Minute, del); err != nil {
			return cleanup(ctx, r, name, round, del)
		}
	default:
		return errors.New("unknown scenario")
	}
	return nil
}

func cleanup(ctx context.Context, r *recorder, name string, round int, del func(context.Context) error) error {
	for range 30 {
		err := call(ctx, r, name, round, "delete-cleanup", 2*time.Minute, del)
		if err == nil || status.Code(err) == codes.NotFound {
			return nil
		}
		time.Sleep(time.Second)
	}
	return errors.New("cleanup delete kept failing")
}

func durability() ateapi.DurabilityMode {
	if *mode == "async" {
		return ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS
	}
	return ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS
}
