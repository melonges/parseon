import { createConfig } from "ponder";
import { parseAbi } from "viem";

export default createConfig({
  chains: {
    replay: {
      id: 31337,
      rpc: process.env.REPLAY_RPC!,
      ...(process.env.REPLAY_TUNED === "1" ? { ethGetLogsBlockRange: 1000, pollingInterval: 100 } : {}),
    },
  },
  contracts: {
    Token: {
      chain: "replay",
      address: "0x1111111111111111111111111111111111111111",
      abi: parseAbi(["event Transfer(address indexed from, address indexed to, uint256 value)"]),
      startBlock: 1,
      endBlock: 5000,
    },
  },
});
