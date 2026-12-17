/*
 * RFQ Market Maker Main Flow (gRPC, v2 EIP-712 signing)
 *
 * Uses native gRPC MakerStream (bidirectional) instead of WebSocket.
 *
 * Wire payloads MUST carry `sign_mode: "v2"` — empty values are rejected by
 * signing-mode validation. The full spec lives in PYTHON_BUILDING_GUIDE.md
 * and rfq.inj.so/onboarding.html#sign.
 *
 * Flow:
 * 0. MM has already granted permissions to RFQ contract (see setup/setup.go)
 * 1. MM connects to gRPC MakerStream with maker metadata, including
 *    accept_request_batch so the server may deliver several requests at once
 * 2. MM receives RFQ requests from the stream: one per request message, or
 *    several in a request_batch message when the challenge advertised
 *    max_request_batch
 * 3. MM builds and signs quotes (v2 EIP-712 — see signQuoteV2 below)
 * 4. MM sends quotes back via the same stream with sign_mode="v2": all the
 *    quotes for a request in one quote_batch message when the challenge
 *    advertised max_quote_batch, one quote message per quote otherwise
 * 5. MM receives quote_ack / quote_ack_batch, quote_update, settlement_update
 *    events
 *
 * Prerequisites:
 *   Generate Go proto code first — see go-mm/proto/generate.sh
 */
package main

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"log"
	"math/big"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/joho/godotenv"

	sdk "github.com/cosmos/cosmos-sdk/types"
	"github.com/cosmos/cosmos-sdk/types/bech32"
	"github.com/ethereum/go-ethereum/common/hexutil"
	ethcrypto "github.com/ethereum/go-ethereum/crypto"

	ethsecp256k1 "github.com/InjectiveLabs/sdk-go/chain/crypto/ethsecp256k1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"mm-scripts-go/chainsettlement"
	pb "mm-scripts-go/proto/injective_rfq_rpc"
	"mm-scripts-go/queue"
)

const PING_INTERVAL = 10 * time.Second

func mustEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		log.Fatalf("%s is not set", key)
	}
	return v
}

func trim0x(s string) string {
	if len(s) > 2 && s[:2] == "0x" {
		return s[2:]
	}
	return s
}

func isLoopbackTarget(target string) bool {
	host := target

	if strings.Contains(target, "://") {
		if parts := strings.SplitN(target, "://", 2); len(parts) == 2 {
			host = parts[1]
		}
	}
	if strings.HasPrefix(host, "dns:///") {
		host = strings.TrimPrefix(host, "dns:///")
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}

	host = strings.Trim(host, "[]")
	if host == "localhost" {
		return true
	}

	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// --- EIP-712 v2 signing ----------------------------------------------------
// Mirrors the indexer reference byte-for-byte.

const eip712DomainType = "EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)"
const streamAuthChallengeType = "StreamAuthChallenge(uint64 evmChainId,address maker,bytes32 nonce,uint64 expiresAt)"

const signQuoteType = "SignQuote(uint64 evmChainId,string marketId,uint64 rfqId,address taker,uint8 takerDirection," +
	"string takerMargin,string takerQuantity,address maker,uint32 makerSubaccountNonce," +
	"string makerQuantity,string makerMargin,string price,uint8 expiryKind," +
	"uint64 expiryValue,string minFillQuantity,uint8 bindingKind)"

const eip712DomainName = "RFQ"
const eip712DomainVersion = "1"

func bech32ToEvm(addr string) ([20]byte, error) {
	hrp, raw, err := bech32.DecodeAndConvert(addr)
	if err != nil {
		return [20]byte{}, fmt.Errorf("decode bech32 %q: %w", addr, err)
	}
	if hrp != "inj" {
		return [20]byte{}, fmt.Errorf("expected hrp 'inj', got %q", hrp)
	}
	if len(raw) != 20 {
		return [20]byte{}, fmt.Errorf("expected 20 bytes, got %d", len(raw))
	}
	var out [20]byte
	copy(out[:], raw)
	return out, nil
}

func encU8(v uint8) []byte      { b := make([]byte, 32); b[31] = v; return b }
func encU32(v uint32) []byte    { b := make([]byte, 32); binary.BigEndian.PutUint32(b[28:], v); return b }
func encU64(v uint64) []byte    { b := make([]byte, 32); binary.BigEndian.PutUint64(b[24:], v); return b }
func encAddr(a [20]byte) []byte { b := make([]byte, 32); copy(b[12:], a[:]); return b }
func encString(s string) []byte { return ethcrypto.Keccak256([]byte(s)) }

func chainIDWord(evmChainID uint64) []byte {
	out := make([]byte, 32)
	new(big.Int).SetUint64(evmChainID).FillBytes(out)
	return out
}

func domainSeparator(evmChainID uint64, contractBech32 string) ([]byte, error) {
	addr20, err := bech32ToEvm(contractBech32)
	if err != nil {
		return nil, err
	}
	buf := make([]byte, 0, 32*5)
	buf = append(buf, ethcrypto.Keccak256([]byte(eip712DomainType))...)
	buf = append(buf, encString(eip712DomainName)...)
	buf = append(buf, encString(eip712DomainVersion)...)
	buf = append(buf, chainIDWord(evmChainID)...)
	buf = append(buf, encAddr(addr20)...)
	return ethcrypto.Keccak256(buf), nil
}

type signQuoteInput struct {
	PrivateKey           string
	EvmChainID           uint64
	ContractAddress      string // bech32
	MarketID             string
	RfqID                uint64
	Taker                string // bech32
	Direction            string // "long" or "short"
	TakerMargin          string
	TakerQuantity        string
	Maker                string // bech32
	MakerSubaccountNonce uint32
	MakerQuantity        string
	MakerMargin          string
	Price                string
	ExpiryKind           uint8 // 0 = timestamp_ms, 1 = block_height
	ExpiryValue          uint64
	MinFillQuantity      string // pass "" or "0" when absent
}

func signQuoteV2(in signQuoteInput) (string, error) {
	takerAddr, err := bech32ToEvm(in.Taker)
	if err != nil {
		return "", fmt.Errorf("taker: %w", err)
	}
	makerAddr, err := bech32ToEvm(in.Maker)
	if err != nil {
		return "", fmt.Errorf("maker: %w", err)
	}
	var directionByte uint8
	switch in.Direction {
	case "long":
		directionByte = 0
	case "short":
		directionByte = 1
	default:
		return "", fmt.Errorf("invalid direction %q", in.Direction)
	}
	mfq := in.MinFillQuantity
	if mfq == "" {
		mfq = "0"
	}

	buf := make([]byte, 0, 32*17)
	buf = append(buf, ethcrypto.Keccak256([]byte(signQuoteType))...)
	buf = append(buf, encU64(in.EvmChainID)...)
	buf = append(buf, encString(in.MarketID)...)
	buf = append(buf, encU64(in.RfqID)...)
	buf = append(buf, encAddr(takerAddr)...)
	buf = append(buf, encU8(directionByte)...)
	buf = append(buf, encString(in.TakerMargin)...)
	buf = append(buf, encString(in.TakerQuantity)...)
	buf = append(buf, encAddr(makerAddr)...)
	buf = append(buf, encU32(in.MakerSubaccountNonce)...)
	buf = append(buf, encString(in.MakerQuantity)...)
	buf = append(buf, encString(in.MakerMargin)...)
	buf = append(buf, encString(in.Price)...)
	buf = append(buf, encU8(in.ExpiryKind)...)
	buf = append(buf, encU64(in.ExpiryValue)...)
	buf = append(buf, encString(mfq)...)
	buf = append(buf, encU8(1)...) // bindingKind = 1 (taker-specific)

	msgHash := ethcrypto.Keccak256(buf)
	domain, err := domainSeparator(in.EvmChainID, in.ContractAddress)
	if err != nil {
		return "", err
	}
	prefixed := append([]byte{0x19, 0x01}, append(domain, msgHash...)...)
	digest := ethcrypto.Keccak256(prefixed)

	privKey, err := ethcrypto.HexToECDSA(trim0x(in.PrivateKey))
	if err != nil {
		return "", err
	}
	sig, err := ethcrypto.Sign(digest, privKey)
	if err != nil {
		return "", err
	}
	return hexutil.Encode(sig), nil
}

type signMakerChallengeInput struct {
	PrivateKey      string
	EvmChainID      uint64
	ContractAddress string // bech32
	Maker           string // bech32
	NonceHex        string // hex-encoded 32 bytes
	ExpiresAt       uint64
}

func signMakerChallengeV2(in signMakerChallengeInput) (string, error) {
	makerAddr, err := bech32ToEvm(in.Maker)
	if err != nil {
		return "", fmt.Errorf("maker: %w", err)
	}

	nonce, err := hex.DecodeString(trim0x(in.NonceHex))
	if err != nil {
		return "", fmt.Errorf("decode nonce: %w", err)
	}
	if len(nonce) != 32 {
		return "", fmt.Errorf("expected 32-byte nonce, got %d bytes", len(nonce))
	}

	buf := make([]byte, 0, 32*5)
	buf = append(buf, ethcrypto.Keccak256([]byte(streamAuthChallengeType))...)
	buf = append(buf, encU64(in.EvmChainID)...)
	buf = append(buf, encAddr(makerAddr)...)
	buf = append(buf, nonce...)
	buf = append(buf, encU64(in.ExpiresAt)...)

	msgHash := ethcrypto.Keccak256(buf)
	domain, err := domainSeparator(in.EvmChainID, in.ContractAddress)
	if err != nil {
		return "", err
	}
	prefixed := append([]byte{0x19, 0x01}, append(domain, msgHash...)...)
	digest := ethcrypto.Keccak256(prefixed)

	privKey, err := ethcrypto.HexToECDSA(trim0x(in.PrivateKey))
	if err != nil {
		return "", err
	}
	sig, err := ethcrypto.Sign(digest, privKey)
	if err != nil {
		return "", err
	}
	return hexutil.Encode(sig), nil
}

func buildQuote(
	req *pb.RFQRequestType,
	price float64,
	makerAddr string,
	mmPK string,
	chainID string,
	contractAddr string,
	evmChainID uint64,
) (*pb.RFQQuoteType, error) {
	expiryMs := uint64(time.Now().Add(20 * time.Second).UnixMilli())
	priceStr := fmt.Sprintf("%.1f", price)

	sig, err := signQuoteV2(signQuoteInput{
		PrivateKey:           mmPK,
		EvmChainID:           evmChainID,
		ContractAddress:      contractAddr,
		MarketID:             req.MarketId,
		RfqID:                req.RfqId,
		Taker:                req.RequestAddress,
		Direction:            req.Direction,
		TakerMargin:          req.Margin,
		TakerQuantity:        req.Quantity,
		Maker:                makerAddr,
		MakerSubaccountNonce: 0,
		MakerQuantity:        req.Quantity,
		MakerMargin:          req.Margin,
		Price:                priceStr,
		ExpiryKind:           0, // timestamp
		ExpiryValue:          expiryMs,
		MinFillQuantity:      "",
	})
	if err != nil {
		return nil, fmt.Errorf("sign error: %w", err)
	}

	return &pb.RFQQuoteType{
		ChainId:         chainID,
		ContractAddress: contractAddr,
		RfqId:           req.RfqId,
		MarketId:        req.MarketId,
		TakerDirection:  req.Direction,
		Margin:          req.Margin,
		Quantity:        req.Quantity,
		Price:           priceStr,
		Expiry:          &pb.RFQExpiryType{Timestamp: expiryMs},
		Maker:           makerAddr,
		Taker:           req.RequestAddress,
		Signature:       sig,
		SignMode:        "v2", // required by indexer
		EvmChainId:      evmChainID,
	}, nil
}

// sendQuotes sends the quotes in quote_batch messages of up to maxQuoteBatch
// quotes each. maxQuoteBatch comes from the auth challenge: 0 means the server
// did not enable batching for this maker, so every quote goes in its own quote
// message. Each quote is signed on its own either way.
func sendQuotes(
	sendMu *sync.Mutex,
	stream pb.InjectiveRfqRPC_MakerStreamClient,
	quotes []*pb.RFQQuoteType,
	maxQuoteBatch int,
) error {
	sendMu.Lock()
	defer sendMu.Unlock()

	if maxQuoteBatch == 0 || len(quotes) < 2 {
		for _, quote := range quotes {
			fmt.Printf("\n📤 Sending quote (price=%s)\n", quote.Price)
			if err := stream.Send(&pb.MakerStreamStreamingRequest{MessageType: "quote", Quote: quote}); err != nil {
				return fmt.Errorf("send quote: %w", err)
			}
		}
		return nil
	}

	for batch := range slices.Chunk(quotes, maxQuoteBatch) {
		fmt.Printf("\n📤 Sending quote batch (%d quotes)\n", len(batch))
		if err := stream.Send(&pb.MakerStreamStreamingRequest{MessageType: "quote_batch", Quotes: batch}); err != nil {
			return fmt.Errorf("send quote batch: %w", err)
		}
	}
	return nil
}

func main() {
	_ = godotenv.Load()

	grpcEndpoint := mustEnv("GRPC_ENDPOINT")
	cometBFTEndpoint := os.Getenv("CHAIN_COMETBFT_ENDPOINT")
	mmPK := mustEnv("MM_PRIVATE_KEY")
	contractAddr := mustEnv("CONTRACT_ADDRESS")
	chainID := mustEnv("CHAIN_ID")
	// CHAIN_ID is the Cosmos chain ID ("injective-888" / "injective-1").
	// EVM_CHAIN_ID is the numeric EIP-712 v2 domain chainId (1439 / 1776).
	evmChainID := uint64(1439)
	if v := os.Getenv("EVM_CHAIN_ID"); v != "" {
		parsed, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			log.Fatalf("EVM_CHAIN_ID must be a uint64: %v", err)
		}
		evmChainID = parsed
	}

	// Derive maker address (Injective bech32)
	mmPkDecoded, err := hex.DecodeString(trim0x(mmPK))
	if err != nil {
		log.Fatal(err)
	}

	pk := ethsecp256k1.PrivKey{Key: mmPkDecoded}
	sdk.GetConfig().SetBech32PrefixForAccount("inj", "inj")
	makerAddr := sdk.AccAddress(pk.PubKey().Address().Bytes()).String()

	fmt.Println("🔌 Connecting to gRPC MakerStream...")
	fmt.Println("   Endpoint:", grpcEndpoint)
	fmt.Println("   Maker:   ", makerAddr)

	// Dial gRPC
	var dialOpts []grpc.DialOption
	if isLoopbackTarget(grpcEndpoint) {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	} else {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(nil)))
	}

	conn, err := grpc.NewClient(grpcEndpoint, dialOpts...)
	if err != nil {
		log.Fatalf("grpc dial: %v", err)
	}
	defer conn.Close()

	if cometBFTEndpoint != "" {
		fmt.Println("🔌 Subscribing to cometBFT chain...")
		fmt.Println("   Endpoint:", cometBFTEndpoint)
	}

	client := pb.NewInjectiveRfqRPCClient(conn)

	baseCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Set maker metadata
	ctx := metadata.NewOutgoingContext(baseCtx, metadata.Pairs(
		"maker_address", makerAddr,
		"subscribe_to_quotes_updates", "true",
		"subscribe_to_settlement_updates", "true",
		"accept_request_batch", "true",
	))

	stream, err := client.MakerStream(ctx)
	if err != nil {
		log.Fatalf("MakerStream: %v", err)
	}
	var sendMu sync.Mutex

	// Send initial ping (first message carries data alongside HEADERS frame)
	sendMu.Lock()
	if err := stream.Send(&pb.MakerStreamStreamingRequest{MessageType: "ping"}); err != nil {
		sendMu.Unlock()
		log.Fatalf("initial ping: %v", err)
	}
	sendMu.Unlock()

	// Background ping loop
	go func() {
		ticker := time.NewTicker(PING_INTERVAL)
		defer ticker.Stop()
		for {
			select {
			case <-baseCtx.Done():
				return
			case <-ticker.C:
				sendMu.Lock()
				if err := stream.Send(&pb.MakerStreamStreamingRequest{MessageType: "ping"}); err != nil {
					sendMu.Unlock()
					log.Printf("ping error: %v", err)
					return
				}
				sendMu.Unlock()
			}
		}
	}()

	respCh := make(chan *pb.MakerStreamResponse, 100)
	errCh := make(chan error, 2)

	go func() {
		for {
			resp, err := stream.Recv()
			if err != nil {
				errCh <- fmt.Errorf("MakerStream recv: %w", err)
				return
			}
			respCh <- resp
		}
	}()

	if cometBFTEndpoint != "" {
		go func() {
			settlementCh := make(chan *pb.RFQSettlementMakerUpdate, 100)
			go func() {
				for settlement := range settlementCh {
					respCh <- &pb.MakerStreamResponse{
						MessageType: "settlement_update_chain",
						Settlement:  settlement,
					}
				}
			}()
			if err := chainsettlement.StreamMakerSettlements(baseCtx, cometBFTEndpoint, contractAddr, makerAddr, settlementCh); err != nil {
				errCh <- err
			}
		}()
	}

	fmt.Println("📡 MM connected — listening for RFQ requests...")
	fmt.Println()

	settlementSeen := queue.NewFIFOSet(5000)
	maxQuoteBatch := 0

	// Read loop
	for {
		var resp *pb.MakerStreamResponse
		select {
		case err := <-errCh:
			log.Fatal(err)
		case resp = <-respCh:
		}

		fromChain := false
		switch resp.MessageType {
		case "pong":
			// keep-alive ack

		case "challenge":
			cha := resp.Challenge
			fmt.Printf("\n🔒 RFQ auth challenge nonce: %s\n", cha.GetNonce())
			fmt.Printf("🔒 RFQ auth challenge expires at: %d\n", cha.GetExpiresAt())
			fmt.Printf("🔒 RFQ auth challenge chain ID: %d\n", cha.GetEvmChainId())
			maxQuoteBatch = int(cha.GetMaxQuoteBatch())
			fmt.Printf("📦 Max quotes per quote_batch: %d (0 = batching not enabled)\n", maxQuoteBatch)
			fmt.Printf("📦 Max requests per request_batch: %d (0 = request batching not enabled)\n", cha.GetMaxRequestBatch())
			fmt.Println("🔐 Signing and sending auth response...")

			sig, err := signMakerChallengeV2(signMakerChallengeInput{
				PrivateKey:      mmPK,
				EvmChainID:      cha.GetEvmChainId(),
				ContractAddress: contractAddr,
				Maker:           makerAddr,
				NonceHex:        cha.GetNonce(),
				ExpiresAt:       uint64(cha.GetExpiresAt()),
			})
			if err != nil {
				log.Fatalf("sign auth challenge: %v", err)
			}

			sendMu.Lock()
			if err := stream.Send(&pb.MakerStreamStreamingRequest{
				MessageType: "auth",
				Auth: &pb.MakerAuth{
					EvmChainId: cha.GetEvmChainId(),
					Signature:  sig,
				},
			}); err != nil {
				sendMu.Unlock()
				log.Fatalf("send auth: %v", err)
			}
			sendMu.Unlock()

		case "request", "request_batch":
			// A request_batch carries several requests. Each one is independent
			// and is quoted exactly like a single request.
			requests := resp.Requests
			if resp.MessageType == "request" {
				requests = []*pb.RFQRequestType{resp.Request}
			}
			for _, req := range requests {
				fmt.Printf("\n📩 RFQ request: RFQ#%d market=%s\n", req.RfqId, req.MarketId)
				fmt.Printf("   direction=%s margin=%s qty=%s\n", req.Direction, req.Margin, req.Quantity)

				// Demo pricing ladder
				quotes := make([]*pb.RFQQuoteType, 0, 3)
				for _, p := range []float64{1.3, 1.4, 1.5} {
					quote, err := buildQuote(req, p, makerAddr, mmPK, chainID, contractAddr, evmChainID)
					if err != nil {
						log.Printf("buildQuote error: %v", err)
						continue
					}
					quotes = append(quotes, quote)
				}
				if err := sendQuotes(&sendMu, stream, quotes, maxQuoteBatch); err != nil {
					log.Printf("sendQuotes error: %v", err)
				}
			}

		case "quote_ack":
			ack := resp.QuoteAck
			fmt.Printf("📬 Quote ACK: rfq_id=%d status=%s\n", ack.RfqId, ack.Status)

		case "quote_ack_batch":
			// One result per quote, in the order sent. Quotes pass or fail on their own.
			for _, result := range resp.QuoteResults {
				if result.GetStatus() != "success" {
					fmt.Printf("❌ Quote batch result: rfq_id=%d status=%s %s: %s\n",
						result.GetRfqId(), result.GetStatus(), result.GetError().GetCode(), result.GetError().GetMessage_())
					continue
				}
				fmt.Printf("📬 Quote batch result: rfq_id=%d status=%s\n", result.GetRfqId(), result.GetStatus())
			}

		case "quote_update":
			qu := resp.ProcessedQuote
			fmt.Printf("📊 Quote update: rfq_id=%d status=%s\n", qu.RfqId, qu.Status)

		case "settlement_update_chain":
			fromChain = true
			fallthrough
		case "settlement_update":
			s := resp.Settlement
			settlementID := fmt.Sprintf("%s:%d", s.Taker, s.RfqId)
			if !settlementSeen.Add(settlementID) {
				continue
			}
			log.Printf("⚖️  Settlement: rfq_id=%d cid=%s (from chain: %v)\n", s.RfqId, s.Cid, fromChain)
			for _, q := range s.Quotes {
				fmt.Printf("   quote: maker=%s price=%s status=%s\n", q.Maker, q.Price, q.Status)
			}

		case "error":
			e := resp.Error
			log.Printf("❌ Stream error: %s: %s", e.Code, e.Message_)

		default:
			fmt.Printf("Unknown message type: %s\n", resp.MessageType)
		}
	}
}
