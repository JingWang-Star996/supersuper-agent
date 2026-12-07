# Super Super Agent (SS Agent)

A local-first orchestration prototype. SS Agent uses one SQLite ledger for job identity, worker leases, retries and verified receipts. A coordinator restart preserves accepted work. A missed lease only retries the missing shard, and a late receipt cannot overwrite the accepted result.

## Run locally

Requires Python 3.10+ and uses only the standard library. No keys, accounts, network access or cluster required.

```sh
python -B -m unittest -v
python -B ss_agent_lab.py demo-local.sqlite
```

Use a new database name on each run. The demo registers two synthetic sum jobs, simulates a lost worker, reopens the ledger, then accepts the replacement receipt and rejects the original late receipt. Run the commands from the repository root.

## Scope

This is the standalone v0.1 scheduling core, not a remote execution service. The runner is fixed to bounded integer fixtures. It does not execute commands supplied in jobs, authenticate remote nodes, or integrate with GitHub or SSH. Production adapters, logs, database files and configuration are not included. SS Agent is distinct from the DeepSeek Super Agent research prototype; this standalone package does not vendor or require it.

## 核心能力

把派单、租约、失联补跑和回执验收放进同一本台账。重启后只补跑缺失分片，不重跑已验收工作。公开版用模拟节点演示，不连接真实集群。

MIT license.
