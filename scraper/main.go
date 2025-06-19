package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"

	rpchttp "github.com/cometbft/cometbft/rpc/client/http"
	tmtypes "github.com/cometbft/cometbft/types"
	"github.com/cosmos/cosmos-sdk/types/tx"
	authtypes "github.com/cosmos/cosmos-sdk/x/auth/types"

	sdkcodec "github.com/cosmos/cosmos-sdk/codec"
	codectypes "github.com/cosmos/cosmos-sdk/codec/types"
	crypto "github.com/cosmos/cosmos-sdk/crypto/types"
	authtx "github.com/cosmos/cosmos-sdk/x/auth/tx"
	banktypes "github.com/cosmos/cosmos-sdk/x/bank/types"
	disttypes "github.com/cosmos/cosmos-sdk/x/distribution/types"
	stakingtypes "github.com/cosmos/cosmos-sdk/x/staking/types"

	"github.com/neutron-org/neutron/v6/app"
)

func main() {
	// Handle Ctrl+C shutdown
	interrupt := make(chan os.Signal, 1)
	signal.Notify(interrupt, os.Interrupt)

	// Connect to CometBFT WebSocket
	client, err := rpchttp.New("tcp://localhost:26657", "/websocket")
	if err != nil {
		log.Fatalf("RPC client error: %v", err)
	}
	if err := client.Start(); err != nil {
		log.Fatalf("RPC start error: %v", err)
	}
	defer client.Stop()

	// Subscribe to new blocks
	sub := "neutron-listener"
	query := "tm.event='NewBlock'"
	eventCh, err := client.Subscribe(context.Background(), sub, query)
	if err != nil {
		log.Fatalf("Subscription error: %v", err)
	}
	defer client.UnsubscribeAll(context.Background(), sub)

	// Set up Neutron-aware decoder
	ir := codectypes.NewInterfaceRegistry()
	tx.RegisterInterfaces(ir)
	authtypes.RegisterInterfaces(ir)

	disttypes.RegisterInterfaces(ir)
	banktypes.RegisterInterfaces(ir)
	stakingtypes.RegisterInterfaces(ir)

	app.ModuleBasics.RegisterInterfaces(ir)

	txConfig := authtx.NewTxConfig(sdkcodec.NewProtoCodec(ir), authtx.DefaultSignModes)

	// Main loop
	for {
		select {
		case <-interrupt:
			fmt.Println("Interrupt received. Shutting down.")
			return
		case evt := <-eventCh:
			blkEvt, ok := evt.Data.(tmtypes.EventDataNewBlock)
			if !ok {
				continue
			}

			block := blkEvt.Block
			fmt.Printf("Block #%d (%d txs)\n", block.Height, len(block.Txs))

			for i, rawTx := range block.Txs {
				fmt.Printf("Tx %d len: %d, prefix: %x\n", i, len(rawTx), rawTx[:5])
				tx, err := txConfig.TxDecoder()(rawTx)
				if err != nil {
					log.Printf("Failed to decode tx %d: %v", i, err)
					continue
				}

				fmt.Printf("Tx %d:\n", i)
				for j, msg := range tx.GetMsgs() {
					fmt.Printf("  Msg %d: %s (%T)\n", j, msg.String(), msg)
				}
			}
		}
	}
}
