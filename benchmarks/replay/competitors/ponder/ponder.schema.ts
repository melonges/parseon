import { onchainTable } from "ponder";

export const transfer = onchainTable("transfer", (p) => ({
  id: p.text().primaryKey(),
  blockNumber: p.bigint().notNull(),
  txHash: p.hex().notNull(),
  logIndex: p.integer().notNull(),
  sender: p.hex().notNull(),
  recipient: p.hex().notNull(),
  value: p.bigint().notNull(),
}));
