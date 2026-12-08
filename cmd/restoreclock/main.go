package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"path/filepath"
	"time"

	"restoreclock/evidence"
	"restoreclock/planner"
	"restoreclock/readback"
	"restoreclock/restore"
	"restoreclock/service"
	"restoreclock/source"
	"restoreclock/verify"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:8080", "HTTP listen address")
	root := flag.String("data", "./var", "state root")
	flag.Parse()
	journal := restore.NewJournal(filepath.Join(*root, "runs"))
	engine := restore.New(journal, nil, nil)
	o := &service.Orchestrator{Registry: source.NewStore(filepath.Join(*root, "registry.json")), Evidence: evidence.NewStore(filepath.Join(*root, "evidence")), Plans: planner.Store{Root: filepath.Join(*root, "plans")}, Planner: planner.New(nil), Runs: engine, Reader: readback.New(nil), Verifier: verify.New(nil), Reports: verify.Store{Root: filepath.Join(*root, "reports")}, Receipts: &service.Receipts{Root: filepath.Join(*root, "receipts")}}
	// Deterministic recovery of verification state after a restart: fold
	// any reports/ledgers left between publication and state advancement
	// into the run contracts before serving traffic.
	recoverCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	recovered, recoverErr := o.RecoverAll(recoverCtx)
	cancel()
	if recoverErr != nil {
		log.Printf("warning: verification recovery reported errors: %v", recoverErr)
	}
	for _, run := range recovered {
		log.Printf("recovered run %s status=%s verification=%s attempts=%d", run.ID, run.Status, run.Verification.State, run.Verification.AttemptCount)
	}
	s := &http.Server{Addr: *listen, Handler: (&service.HTTP{O: o}).Handler(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second}
	log.Printf("RestoreClock listening on %s", *listen)
	log.Fatal(s.ListenAndServe())
}
