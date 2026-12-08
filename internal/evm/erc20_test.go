package evm_test

import (
	"encoding/json"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"

	"github.com/kiven/chain/vault/internal/evm"
)

// testdata 里的每个文件都是【真实收据】，
// 从区块浏览器的 JSON-RPC eth_getTransactionReceipt 原样拷下来的，
// 链上可复核（文件里的 explorer 字段就是对应交易的浏览器链接）。
//
// 每个文件的结构是：
//
//	{
//	  "description": "...",
//	  "chain": "mainnet" | "sepolia",
//	  "token": {"symbol": "USDT", "decimals": 6, "address": "0x..."},
//	  "explorer": "https://.../tx/0x...",
//	  "receipt": { ...eth_getTransactionReceipt 的原始返回... }
//	}
//
// 期望值（from / to / value）不是从链上程序化算出来的，
// 而是【人眼从区块浏览器界面上抄下来的】，
// 或者说这些值已与 Blockscout 浏览器 API 的 token-transfers 返回逐条比对过。
// 这样测试才有意义：如果实现的解码规则错了，
// 期望值不会跟着实现一起错。

// receiptFile 是 testdata 中的一个收据文件。
type receiptFile struct {
	Description string `json:"description"`
	Chain       string `json:"chain"`
	Token       struct {
		Symbol   string `json:"symbol"`
		Decimals uint8  `json:"decimals"`
		Address  string `json:"address"`
	} `json:"token"`
	Explorer string        `json:"explorer"`
	Receipt  types.Receipt `json:"receipt"`
}

// loadReceipt 读取 testdata 下的收据文件并解析。
func loadReceipt(t *testing.T, name string) receiptFile {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatalf("read testdata/%s: %v", name, err)
	}
	var f receiptFile
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatalf("parse testdata/%s: %v", name, err)
	}
	if len(f.Receipt.Logs) == 0 {
		t.Fatalf("testdata/%s: receipt has no logs", name)
	}
	return f
}

// transferCase 是一条 Transfer 事件的期望值。
type transferCase struct {
	// File 是 testdata 下的文件名。
	File string
	// LogIndex 是该 Transfer 在 receipt.Logs 中的下标。
	LogIndex int
	// From 是期望的转出地址（浏览器上显示的地址）。
	From string
	// To 是期望的转入地址。
	To string
	// RawValue 是期望的最小单位整数（十进制字符串，避免在源码里写 1e18 这种浮点字面量）。
	RawValue string
	// Decimals 是该代币的 decimals。
	Decimals uint8
	// HumanValue 是期望的人类可读金额（浏览器上显示的金额）。
	HumanValue string
}

// TestDecodeTransferRealReceipts 是核心验收：表驱动地跑真实收据，
// 校验 from / to / value 与区块浏览器显示完全一致。
//
// 覆盖 USDT(6 位)、USDC(6 位)、WETH(18 位)、DAI(18 位)、sBZZ(16 位)，
// 同时覆盖"最小单位整数 → 人类可读金额"的精度换算。
func TestDecodeTransferRealReceipts(t *testing.T) {
	cases := []transferCase{
		{
			// 主网 USDT：305.311000 USDT
			File:       "usdt_transfer_mainnet.json",
			LogIndex:   0,
			From:       "0x3d5dc8D8Ef62348E8E2E1abe4aa6d1153B48f232",
			To:         "0x5F960634eaA4048f5465740FB81E65a1bCC2e94C",
			RawValue:   "305311000",
			Decimals:   6,
			HumanValue: "305.311000",
		},
		{
			// 主网 USDC：250 USDC
			File:       "usdc_transfer_mainnet.json",
			LogIndex:   0,
			From:       "0x2744dfD9898f0bAbbC570cC594Bbbc84b487a22b",
			To:         "0x099d1F552F20752fC69CF831eAa4822522021404",
			RawValue:   "250000000",
			Decimals:   6,
			HumanValue: "250.000000",
		},
		{
			// 主网 WETH：199.5 WETH（同一笔交易里还有第二笔 0.5 WETH）
			File:       "weth_transfer_mainnet.json",
			LogIndex:   2,
			From:       "0xFA7093CDD9EE6932B4eb2c9e1cde7CE00B1FA4b9",
			To:         "0xFC943785b24667Ca42a669b4e4377966AA6a8A11",
			RawValue:   "199500000000000000000",
			Decimals:   18,
			HumanValue: "199.500000000000000000",
		},
		{
			// 主网 DAI：4388.047104592490031 DAI
			File:       "dai_transfer_mainnet.json",
			LogIndex:   0,
			From:       "0xb8b7a319279Be2Bf447188cBB2c77b49C82d8079",
			To:         "0x0D88a401C35a57D5Cb9943a1217c05DB1DeB96F2",
			RawValue:   "4388047104592490031000",
			Decimals:   18,
			HumanValue: "4388.047104592490031000",
		},
		{
			// Sepolia sBZZ（decimals=16）：0.0000759447683072 sBZZ
			File:       "sbzz_transfer_sepolia.json",
			LogIndex:   1,
			From:       "0xD3B282e9880cDcB1142830731cD83f7ac0e1043f",
			To:         "0xe491308994aF391a32191A8c380ca818dad332A4",
			RawValue:   "759447683072",
			Decimals:   16,
			HumanValue: "0.0000759447683072",
		},
	}

	for _, tc := range cases {
		t.Run(tc.File, func(t *testing.T) {
			f := loadReceipt(t, tc.File)

			if got := f.Token.Decimals; got != tc.Decimals {
				t.Fatalf("testdata decimals = %d, want %d", got, tc.Decimals)
			}

			log := f.Receipt.Logs[tc.LogIndex]

			from, to, value, err := evm.DecodeTransfer(*log)
			if err != nil {
				t.Fatalf("DecodeTransfer error = %v", err)
			}

			wantFrom := common.HexToAddress(tc.From)
			wantTo := common.HexToAddress(tc.To)
			wantValue, ok := new(big.Int).SetString(tc.RawValue, 10)
			if !ok {
				t.Fatalf("bad expected raw value %q", tc.RawValue)
			}

			if from != wantFrom {
				t.Errorf("from = %s, want %s", from.Hex(), wantFrom.Hex())
			}
			if to != wantTo {
				t.Errorf("to = %s, want %s", to.Hex(), wantTo.Hex())
			}
			if value.Cmp(wantValue) != 0 {
				t.Errorf("value = %s, want %s", value.String(), wantValue.String())
			}

			// 精度换算：最小单位整数 → 人类可读金额。
			got := evm.FormatAmount(value, tc.Decimals)
			if got != tc.HumanValue {
				t.Errorf("FormatAmount = %q, want %q", got, tc.HumanValue)
			}

			// 逆运算必须能还原出同一个最小单位整数。
			back, err := evm.ParseAmount(got, tc.Decimals)
			if err != nil {
				t.Fatalf("ParseAmount(%q) error = %v", got, err)
			}
			if back.Cmp(wantValue) != 0 {
				t.Errorf("ParseAmount round-trip = %s, want %s", back.String(), wantValue.String())
			}
		})
	}
}

// TestDecodeTransfersRealReceipts 校验批量解码：
// 一笔交易里的多条 Transfer 都要被正确挑出来，顺序保持。
func TestDecodeTransfersRealReceipts(t *testing.T) {
	f := loadReceipt(t, "sbzz_transfer_sepolia.json")

	transfers, err := evm.DecodeTransfers(f.Receipt.Logs)
	if err != nil {
		t.Fatalf("DecodeTransfers error = %v", err)
	}
	if len(transfers) != 16 {
		t.Fatalf("transfers count = %d, want 16", len(transfers))
	}

	// 第一条与最后一条的期望值（浏览器上核对过）。
	first := transfers[0]
	if first.From != common.HexToAddress("0xD3B282e9880cDcB1142830731cD83f7ac0e1043f") {
		t.Errorf("transfers[0].From = %s", first.From.Hex())
	}
	if first.To != common.HexToAddress("0xe491308994aF391a32191A8c380ca818dad332A4") {
		t.Errorf("transfers[0].To = %s", first.To.Hex())
	}
	if first.Value.String() != "759447683072" {
		t.Errorf("transfers[0].Value = %s", first.Value.String())
	}
	if first.Token != common.HexToAddress("0x543ddb01ba47acb11de34891cd86b675f04840db") {
		t.Errorf("transfers[0].Token = %s", first.Token.Hex())
	}

	// 顺序必须与日志出现顺序一致（第一条来自 logIndex 0x2f，介于其间的
	// 非 Transfer 日志被过滤掉，但 Transfer 之间的相对顺序不能变）。
	if transfers[1].Value.String() != "759447683072" {
		t.Errorf("transfers[1].Value = %s", transfers[1].Value.String())
	}
	if transfers[2].Value.String() != "738922070016" {
		t.Errorf("transfers[2].Value = %s", transfers[2].Value.String())
	}
}

// TestDecodeTransfersMixedReceipts 覆盖"一笔交易里夹 3 个 Log，只有 2 个是 Transfer"。
//
// 两个真实样本：
//
//	mixed_transfer_approval_mainnet.json
//	  log0 = Transfer(BONE)
//	  log1 = Approval(BONE)   ← 混进来的非 Transfer 事件
//	  log2 = Transfer(BONE)
//
//	mixed_transfer_approval_mainnet_2.json
//	  log0 = Transfer(RSR, 铸造, from=0x0)
//	  log1 = Transfer(RSR)
//	  log2 = Approval(RSR)     ← 混进来的非 Transfer 事件
//
// 第二个样本特别有价值：Approval 排在【最后】，
// 如果实现按下标取 logs[0]、logs[1] 当 Transfer，倒数第二笔转账会被漏掉；
// 而且 Approval 的 data 是 uint256 额度（ffffffff...），长度同样是 32 字节，
// 如果不按 topics[0] 过滤，它会被当成一笔巨额转账记进账本。
func TestDecodeTransfersMixedReceipts(t *testing.T) {
	cases := []struct {
		file      string
		wantCount int
		// wantFrom / wantTo / wantValue 是挑出来的 Transfer 的期望值（按顺序）。
		wantFrom  []string
		wantTo    []string
		wantValue []string
	}{
		{
			file:      "mixed_transfer_approval_mainnet.json",
			wantCount: 2,
			wantFrom: []string{
				"0xb8F937b7BCfe9dA01Ad616544F149324A9a40a5f",
				"0x0b9b3A56E1b2Cda4B071B62c5aCad9c73926B575",
			},
			wantTo: []string{
				"0x0b9b3A56E1b2Cda4B071B62c5aCad9c73926B575",
				"0xB2e6cF3E1Ff4CE3F4EcB0BaEbBc06E3f351f027e",
			},
			wantValue: []string{
				"253980000000000000000",
				"253980000000000000000",
			},
		},
		{
			file:      "mixed_transfer_approval_mainnet_2.json",
			wantCount: 2,
			wantFrom: []string{
				"0x0000000000000000000000000000000000000000",
				"0x0D343A974B4B29b78746CFaE952665b6147Ebcd8",
			},
			wantTo: []string{
				"0x0D343A974B4B29b78746CFaE952665b6147Ebcd8",
				"0x6DEC009333CCFb520be93fA5750BA228003f68C3",
			},
			wantValue: []string{
				"0",
				"1834000000000000000000",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.file, func(t *testing.T) {
			f := loadReceipt(t, tc.file)

			// 前置检查：这个样本确实是"3 个 log 里只有 2 个是 Transfer"。
			transfers, err := evm.DecodeTransfers(f.Receipt.Logs)
			if err != nil {
				t.Fatalf("DecodeTransfers error = %v", err)
			}
			if len(f.Receipt.Logs) != 3 {
				t.Fatalf("receipt logs = %d, want 3 (fixture changed)", len(f.Receipt.Logs))
			}
			if len(transfers) != tc.wantCount {
				t.Fatalf("transfers count = %d, want %d", len(transfers), tc.wantCount)
			}

			for i, tr := range transfers {
				if tr.From != common.HexToAddress(tc.wantFrom[i]) {
					t.Errorf("transfers[%d].From = %s, want %s", i, tr.From.Hex(), tc.wantFrom[i])
				}
				if tr.To != common.HexToAddress(tc.wantTo[i]) {
					t.Errorf("transfers[%d].To = %s, want %s", i, tr.To.Hex(), tc.wantTo[i])
				}
				if tr.Value.String() != tc.wantValue[i] {
					t.Errorf("transfers[%d].Value = %s, want %s", i, tr.Value.String(), tc.wantValue[i])
				}
			}
		})
	}
}

// TestDecodeTransferRejectsMalformed 覆盖 4 个畸形用例，全部必须返回错误。
//
// 特别注意：畸形用例【不许静默跳过，也不许返回零值】。
// 一个"金额 0 的转账"如果混进账本，比直接报错难查得多。
func TestDecodeTransferRejectsMalformed(t *testing.T) {
	// 一条合法的 Transfer 日志，作为变体构造的基底。
	valid := types.Log{
		Address: common.HexToAddress("0xdac17f958d2ee523a2206206994597c13d831ec7"),
		Topics: []common.Hash{
			evm.TransferEventID(),
			common.HexToHash("0x0000000000000000000000003d5dc8d8ef62348e8e2e1abe4aa6d1153b48f232"),
			common.HexToHash("0x0000000000000000000000005f960634eaa4048f5465740fb81e65a1bcc2e94c"),
		},
		Data: common.FromHex("0x000000000000000000000000000000000000000000000000000000001232ad18"),
	}
	if _, _, _, err := evm.DecodeTransfer(valid); err != nil {
		t.Fatalf("baseline log must decode successfully, got %v", err)
	}

	approvalTopic := evm.ApprovalEventID()

	cases := []struct {
		name    string
		log     types.Log
		wantErr error
	}{
		{
			// 畸形 1：topics 少一个（只有 2 个，缺 to）
			name: "topics 少一个",
			log: types.Log{
				Address: valid.Address,
				Topics: []common.Hash{
					evm.TransferEventID(),
					common.HexToHash("0x0000000000000000000000003d5dc8d8ef62348e8e2e1abe4aa6d1153b48f232"),
				},
				Data: valid.Data,
			},
			wantErr: evm.ErrInvalidTopicCount,
		},
		{
			// 畸形 2：Data 只有 31 字节（被截断）
			name: "data 31 字节",
			log: types.Log{
				Address: valid.Address,
				Topics:  valid.Topics,
				Data:    valid.Data[:31],
			},
			wantErr: evm.ErrInvalidDataLength,
		},
		{
			// 畸形 3：topic0 不匹配（这里是 Approval 事件）
			name: "topic0 不匹配",
			log: types.Log{
				Address: valid.Address,
				Topics: []common.Hash{
					approvalTopic,
					valid.Topics[1],
					valid.Topics[2],
				},
				Data: valid.Data,
			},
			wantErr: evm.ErrNotTransferEvent,
		},
		{
			// 畸形 4：value 溢出（data 33 字节，装不进 uint256）
			name: "value 溢出",
			log: types.Log{
				Address: valid.Address,
				Topics:  valid.Topics,
				Data:    append(append([]byte{}, valid.Data...), 0x01),
			},
			wantErr: evm.ErrValueOverflow,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			from, to, value, err := evm.DecodeTransfer(tc.log)
			if err == nil {
				t.Fatalf("DecodeTransfer must fail, got from=%s to=%s value=%v", from.Hex(), to.Hex(), value)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
			// 失败时必须零值返回，绝不能给出"看起来能用"的半成品。
			if value != nil {
				t.Errorf("value must be nil on error, got %v", value)
			}
			if from != (common.Address{}) || to != (common.Address{}) {
				t.Errorf("addresses must be zero on error, got %s / %s", from.Hex(), to.Hex())
			}
		})
	}
}

// TestDecodeTransfersPropagatesMalformed 确认批量解码不会吞掉畸形 Transfer。
//
// 规则：不是 Transfer 的日志跳过；【是 Transfer 但坏了】必须报错。
func TestDecodeTransfersPropagatesMalformed(t *testing.T) {
	good := types.Log{
		Address: common.HexToAddress("0xdac17f958d2ee523a2206206994597c13d831ec7"),
		Topics: []common.Hash{
			evm.TransferEventID(),
			common.HexToHash("0x0000000000000000000000003d5dc8d8ef62348e8e2e1abe4aa6d1153b48f232"),
			common.HexToHash("0x0000000000000000000000005f960634eaa4048f5465740fb81e65a1bcc2e94c"),
		},
		Data: common.FromHex("0x000000000000000000000000000000000000000000000000000000001232ad18"),
	}
	broken := good
	broken.Data = good.Data[:31]

	_, err := evm.DecodeTransfers([]*types.Log{&good, &broken})
	if err == nil {
		t.Fatal("DecodeTransfers must fail on malformed Transfer log")
	}
	if !errors.Is(err, evm.ErrInvalidDataLength) {
		t.Fatalf("error = %v, want ErrInvalidDataLength", err)
	}
}

// TestTopicIDs 校验两个事件签名哈希的字面值。
//
// 这两个值是全文件的地基：如果 keccak 实现用错（用了 NIST SHA3-256 而不是
// 原始 Keccak-256），或者签名文本写错（多了空格、漏了 indexed 的类型），
// hash 会完全不一样，所有日志过滤都会失效——而且是静默失效。
func TestTopicIDs(t *testing.T) {
	const wantTransfer = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
	const wantApproval = "0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925"

	if got := evm.TransferEventID().Hex(); got != wantTransfer {
		t.Errorf("TransferEventID = %s, want %s", got, wantTransfer)
	}
	if got := evm.ApprovalEventID().Hex(); got != wantApproval {
		t.Errorf("ApprovalEventID = %s, want %s", got, wantApproval)
	}
	if evm.TransferEventID() == evm.ApprovalEventID() {
		t.Error("Transfer and Approval event IDs must differ")
	}
}

// TestDecodeTransferMaxUint256 确认 uint256 上限（32 字节全 F）能正常解码。
//
// 这不是边角料：Approval 事件的额度经常就是 0xFFFF...FF（无限授权）。
// 如果解码器误把"最高位为 1"当成溢出，那么无限授权的 Transfer 日志会被误判为非法，
// 而同一笔交易里恰恰可能带着这样一条 Approval —— 整笔交易都会被丢掉。
func TestDecodeTransferMaxUint256(t *testing.T) {
	log := types.Log{
		Address: common.HexToAddress("0xdac17f958d2ee523a2206206994597c13d831ec7"),
		Topics: []common.Hash{
			evm.TransferEventID(),
			common.HexToHash("0x0000000000000000000000003d5dc8d8ef62348e8e2e1abe4aa6d1153b48f232"),
			common.HexToHash("0x0000000000000000000000005f960634eaa4048f5465740fb81e65a1bcc2e94c"),
		},
		Data: common.FromHex("0xffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"),
	}

	from, to, value, err := evm.DecodeTransfer(log)
	if err != nil {
		t.Fatalf("DecodeTransfer error = %v", err)
	}
	if value.BitLen() != 256 {
		t.Errorf("value bit length = %d, want 256", value.BitLen())
	}
	if value.String() != "115792089237316195423570985008687907853269984665640564039457584007913129639935" {
		t.Errorf("value = %s", value.String())
	}
	if from != common.HexToAddress("0x3d5dc8d8ef62348e8e2e1abe4aa6d1153b48f232") {
		t.Errorf("from = %s", from.Hex())
	}
	if to != common.HexToAddress("0x5f960634eaa4048f5465740fb81e65a1bcc2e94c") {
		t.Errorf("to = %s", to.Hex())
	}
}

// TestFormatAmount 覆盖精度换算的各种边界。
func TestFormatAmount(t *testing.T) {
	cases := []struct {
		name     string
		raw      string
		decimals uint8
		want     string
	}{
		{"USDT 305311000", "305311000", 6, "305.311000"},
		{"USDT 1", "1", 6, "0.000001"},
		{"USDT 0", "0", 6, "0.000000"},
		{"USDT 1 USD", "1000000", 6, "1.000000"},
		{"USDC 250000000", "250000000", 6, "250.000000"},
		{"WETH 1 ETH", "1000000000000000000", 18, "1.000000000000000000"},
		{"WETH 199.5", "199500000000000000000", 18, "199.500000000000000000"},
		{"ETH 1 wei", "1", 18, "0.000000000000000001"},
		{"DAI 4388.0471", "4388047104592490031000", 18, "4388.047104592490031000"},
		{"sBZZ 759447683072 (16 位)", "759447683072", 16, "0.0000759447683072"},
		{"decimals 0", "42", 0, "42"},
		{"negative", "-1500000", 6, "-1.500000"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v, ok := new(big.Int).SetString(tc.raw, 10)
			if !ok {
				t.Fatalf("bad raw %q", tc.raw)
			}
			if got := evm.FormatAmount(v, tc.decimals); got != tc.want {
				t.Errorf("FormatAmount(%s, %d) = %q, want %q", tc.raw, tc.decimals, got, tc.want)
			}
		})
	}
}

// TestFormatAmountDoesNotLosePrecision 确认金额换算不受 float64 精度影响。
//
// 1e18 在 float64 里已经无法精确表示（float64 只有 53 位尾数），
// 用 float 记账会导致大额 ETH 金额凭空少掉几个分。
func TestFormatAmountDoesNotLosePrecision(t *testing.T) {
	// 2^64 wei = 18.446744073709551616 ETH
	v := new(big.Int).Lsh(big.NewInt(1), 64)
	got := evm.FormatAmount(v, 18)
	want := "18.446744073709551616"
	if got != want {
		t.Errorf("FormatAmount(2^64, 18) = %q, want %q", got, want)
	}

	// 整个 uint256 上限
	max := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 256), big.NewInt(1))
	if s := evm.FormatAmount(max, 18); len(s) == 0 {
		t.Error("FormatAmount(max uint256) returned empty")
	}
}
