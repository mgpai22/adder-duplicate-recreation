// Copyright 2025 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package indexer

import (
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"

	"github.com/blinklabs-io/adder/event"
	filter_event "github.com/blinklabs-io/adder/filter/event"
	input_chainsync "github.com/blinklabs-io/adder/input/chainsync"
	output_embedded "github.com/blinklabs-io/adder/output/embedded"
	"github.com/blinklabs-io/adder/pipeline"
	"github.com/blinklabs-io/buidler-fest-2024-workshop/internal/config"
	"github.com/blinklabs-io/gouroboros/protocol/common"
)

type Indexer struct {
	pipeline *pipeline.Pipeline

	block uint64
}

// Singleton indexer instance
var globalIndexer = &Indexer{}

func (i *Indexer) Start() error {
	cfg := config.GetConfig()
	// Create pipeline
	i.pipeline = pipeline.New()
	hashBytes, err := hex.DecodeString("367a13653a1f4e3dc4937f0ef6ba4aec37aab5e89400c90bd23036a44f9ca589")
	if err != nil {
		return fmt.Errorf("failed to decode hash: %w", err)
	}
	// Configure pipeline input
	inputOpts := []input_chainsync.ChainSyncOptionFunc{
		input_chainsync.WithIntersectPoints(
			[]common.Point{{Hash: hashBytes, Slot: 89284956}},
		),
		input_chainsync.WithAutoReconnect(true),
		input_chainsync.WithNetwork(cfg.Network),
		input_chainsync.WithBulkMode(true),
	}
	if cfg.Indexer.Address != "" {
		inputOpts = append(
			inputOpts,
			input_chainsync.WithAddress(cfg.Indexer.Address),
		)
	}
	if cfg.Indexer.SocketPath != "" {
		inputOpts = append(
			inputOpts,
			input_chainsync.WithSocketPath(cfg.Indexer.SocketPath),
		)
	}
	input := input_chainsync.New(
		inputOpts...,
	)
	i.pipeline.AddInput(input)
	// Configure pipeline filters
	// We only care about transaction events
	filterEvent := filter_event.New(
		filter_event.WithTypes(
			[]string{
				"chainsync.rollback",
				"chainsync.block",
				"chainsync.transaction",
			},
		),
	)
	i.pipeline.AddFilter(filterEvent)
	// Configure pipeline output
	output := output_embedded.New(
		output_embedded.WithCallbackFunc(i.handleEvent),
	)
	i.pipeline.AddOutput(output)
	// Start pipeline
	if err := i.pipeline.Start(); err != nil {
		return fmt.Errorf("failed to start pipeline: %w", err)
	}
	// Start error handler
	go func() {
		err, ok := <-i.pipeline.ErrorChan()
		if ok {
			slog.Error(
				fmt.Sprintf("pipeline failed: %s", err),
			)
			os.Exit(1)
		}
	}()
	return nil
}

func (i *Indexer) handleEvent(evt event.Event) error {
	switch evt.Payload.(type) {
	case input_chainsync.RollbackEvent:
		rollbackEvent := evt.Payload.(input_chainsync.RollbackEvent)
		slog.Info(fmt.Sprintf("Initiating rollback to slot %d (block %s)",
			rollbackEvent.SlotNumber, rollbackEvent.BlockHash))
		return nil
	case input_chainsync.TransactionEvent:
		// slog.Info("TX EVENT")
		return nil
	case input_chainsync.BlockEvent:
		blockNumber := evt.Payload.(input_chainsync.BlockEvent).Block.BlockNumber()
		slog.Info(fmt.Sprintf("NEW BLOCK: %d with %d transactions", blockNumber, len(evt.Payload.(input_chainsync.BlockEvent).Block.Transactions())))
		// if blockNumber <= i.block {
		// 	slog.Info("DUPLICATE BLOCK", "block", blockNumber)
		// 	os.Exit(1)
		// }
		i.block = blockNumber
	default:
		slog.Warn("unknown event payload type", "type", fmt.Sprintf("%T", evt.Payload))
	}
	return nil
}

// GetIndexer returns the global indexer instance
func GetIndexer() *Indexer {
	return globalIndexer
}
