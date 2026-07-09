"""Transaction simulator runner.

Drives the live system with a realistic stream so it's demoable without real bank data.

  python -m simulator.simulate --rate 25 --duration 60 --users 50 --anomaly-rate 0.05

It authenticates once (machine-to-machine, like a real caller), then POSTs transactions
at the target rate. ~`anomaly-rate` of decisions inject an anomaly; a "velocity" anomaly
is a rapid burst of transactions for one user (which is what trips the velocity rule).
The API only returns 202 (accepted) — flags appear asynchronously on the dashboard.
"""

import argparse
import asyncio
import random
import time
from collections import Counter
from datetime import datetime, timezone
from uuid import uuid4

import httpx
from faker import Faker

from simulator.generator import build_users, choose_anomaly, make_transaction


async def _get_token(client: httpx.AsyncClient, base: str, cid: str, csec: str) -> str:
    r = await client.post(f"{base}/token", json={"client_id": cid, "client_secret": csec})
    r.raise_for_status()
    return r.json()["access_token"]


async def _post(client: httpx.AsyncClient, base: str, token: str, payload: dict) -> None:
    # Each transaction gets a fresh Idempotency-Key (a genuinely new event). A real
    # client would reuse the key only on a retry.
    await client.post(
        f"{base}/transactions", json=payload,
        headers={"Authorization": f"Bearer {token}", "Idempotency-Key": str(uuid4())},
    )


async def run(args: argparse.Namespace) -> None:
    rng = random.Random(args.seed)
    fake = Faker()
    Faker.seed(args.seed)
    users = build_users(args.users, rng, prefix=args.user_prefix)
    interval = 1.0 / args.rate if args.rate > 0 else 0.0
    stats: Counter = Counter()
    start = time.time()

    async with httpx.AsyncClient(timeout=10.0) as client:
        token = await _get_token(client, args.base_url, args.client_id, args.client_secret)
        print(f"[sim] {args.users} users, {args.rate}/s, anomaly_rate={args.anomaly_rate}, "
              f"duration={args.duration or 'inf'}s -> {args.base_url}")

        while args.duration == 0 or (time.time() - start) < args.duration:
            user = rng.choice(users)
            now_iso = datetime.now(timezone.utc).isoformat()
            anomaly = choose_anomaly(rng, args.anomaly_rate)

            if anomaly == "velocity":
                # A burst of rapid txns for one user -> trips velocity. fixed_location so
                # the burst doesn't ALSO look like impossible travel (same place, fast).
                for _ in range(rng.randint(15, 30)):
                    await _post(client, args.base_url, token,
                                make_transaction(user, fake, rng, None,
                                                 datetime.now(timezone.utc).isoformat(), fixed_location=True))
                    stats["sent"] += 1
                stats["anomaly_velocity"] += 1
            else:
                await _post(client, args.base_url, token,
                            make_transaction(user, fake, rng, anomaly, now_iso))
                stats["sent"] += 1
                stats[f"anomaly_{anomaly}" if anomaly else "normal"] += 1

            if stats["sent"] % 200 == 0:
                rate = stats["sent"] / (time.time() - start)
                print(f"[sim] sent={stats['sent']} ({rate:.0f}/s) anomalies={_anomaly_count(stats)}")
            if interval:
                await asyncio.sleep(interval)

    elapsed = time.time() - start
    print(f"[sim] done: sent={stats['sent']} in {elapsed:.0f}s ({stats['sent']/elapsed:.0f}/s); "
          f"anomalies injected: { {k: v for k, v in stats.items() if k.startswith('anomaly_')} }")


def _anomaly_count(stats: Counter) -> int:
    return sum(v for k, v in stats.items() if k.startswith("anomaly_"))


def main() -> None:
    p = argparse.ArgumentParser(description="Fraud-detection transaction simulator")
    p.add_argument("--base-url", default="http://localhost:8000")
    p.add_argument("--rate", type=float, default=25.0, help="transactions per second (0 = as fast as possible)")
    p.add_argument("--duration", type=int, default=60, help="seconds to run (0 = forever)")
    p.add_argument("--users", type=int, default=50)
    p.add_argument("--user-prefix", default="user-", help="prefix for user ids (use a fresh one per demo run)")
    p.add_argument("--anomaly-rate", type=float, default=0.05)
    p.add_argument("--client-id", default="demo-client")
    p.add_argument("--client-secret", default="demo-secret")
    p.add_argument("--seed", type=int, default=None)
    args = p.parse_args()
    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        print("\n[sim] stopped")


if __name__ == "__main__":
    main()
