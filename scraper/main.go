package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"

	"github.com/DataDog/zstd"
	abci "github.com/cometbft/cometbft/abci/types"
	rpchttp "github.com/cometbft/cometbft/rpc/client/http"
	tmtypes "github.com/cometbft/cometbft/types"
	"github.com/cosmos/cosmos-sdk/codec"
	codectypes "github.com/cosmos/cosmos-sdk/codec/types"
	"github.com/cosmos/cosmos-sdk/std"
	txtypes "github.com/cosmos/cosmos-sdk/types/tx"
	authtypes "github.com/cosmos/cosmos-sdk/x/auth/types"
	banktypes "github.com/cosmos/cosmos-sdk/x/bank/types"
	disttypes "github.com/cosmos/cosmos-sdk/x/distribution/types"
	stakingtypes "github.com/cosmos/cosmos-sdk/x/staking/types"
)

func main() {
	// Handle Ctrl+C shutdown
	interrupt := make(chan os.Signal, 1)
	signal.Notify(interrupt, os.Interrupt)

	// Connect to CometBFT WebSocket
	client, err := rpchttp.New("http://localhost:26657", "/websocket")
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

	ir := codectypes.NewInterfaceRegistry()
	std.RegisterLegacyAminoCodec(codec.NewLegacyAmino())
	std.RegisterInterfaces(ir)
	txtypes.RegisterInterfaces(ir)
	authtypes.RegisterInterfaces(ir)

	disttypes.RegisterInterfaces(ir)
	banktypes.RegisterInterfaces(ir)
	stakingtypes.RegisterInterfaces(ir)

	// Set up Neutron-aware decoder
	// as-is this will just leave the txs as 'any', so you can decode them later
	//app.ModuleBasics.RegisterInterfaces(ir)
	//txConfig := authtx.NewTxConfig(sdkcodec.NewProtoCodec(ir), authtx.DefaultSignModes)

	marshaler := codec.NewProtoCodec(ir)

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

			for i, rawTx := range block.Txs {
				/*

					tx, err := txConfig.TxDecoder()(rawTx)
					if err != nil {
						log.Printf("Failed to decode tx %d: %v", i, err)
						//					continue
					}
				*/
				var raw txtypes.TxRaw
				err = marshaler.Unmarshal(rawTx, &raw)
				if err != nil {
					if i == 0 {
						zw, err := zstd.Decompress(nil, rawTx)
						if err != nil {
							log.Printf("Block #%d: zstd err %v", block.Height, err)
							continue
						}

						var extCommit abci.ExtendedCommitInfo
						err = extCommit.Unmarshal(zw)

						if err != nil {
							log.Printf("Block #%d: Failed to decode voteinfo (marshall) %d: %v", block.Height, i, err)
							continue
						}

						fmt.Printf("Block* #%d (%d txs) - votes (%d)\n", block.Height, len(block.Txs)-1, len(extCommit.Votes))
						continue

					}
					log.Printf("Block #%d Failed to decode tx (marshall) %d: %v", block.Height, i, err)
					continue
				}
				fmt.Printf("Block  #%d (%d txs)\n", block.Height, len(block.Txs))

				var body txtypes.TxBody
				err = body.Unmarshal(raw.GetBodyBytes())
				if err != nil {
					log.Printf("Failed to decode body (marshall) %d: %v", i, err)
					continue
				}
				fmt.Printf("Tx %d - %d:%s\n", i, len(body.Messages), body.Memo)
				for j, msg := range body.Messages {
					fmt.Printf("  Msg %d: %s (%T)\n", j, msg.TypeUrl, msg)
				}
				/*
					for j, msg := range tx.GetMsgs() {
						fmt.Printf("  Msg %d: %s (%T)\n", j, body.Messages[j].TypeUrl, msg)
					}
				*/
			}
			if len(block.Txs) == 0 {
				fmt.Printf("Block  #%d\n", block.Height)
			}
		}
	}
}
