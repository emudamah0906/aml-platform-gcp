"""Publish LIVE market trades from the Coinbase public API to Pub/Sub.

Polls Coinbase's public ticker endpoint (no API key needed) every ~1s for a few
products and publishes each tick to Pub/Sub — a real, live external data source
feeding the streaming pipeline.

Usage: python publish_market.py --project PROJECT --topic market-trades --seconds 90
"""
import argparse
import json
import ssl
import time
import urllib.request
from datetime import datetime, timezone

import certifi
from google.cloud import pubsub_v1

PRODUCTS = ["BTC-USD", "ETH-USD", "SOL-USD"]
URL = "https://api.exchange.coinbase.com/products/{}/ticker"
_CTX = ssl.create_default_context(cafile=certifi.where())


def fetch(product):
    req = urllib.request.Request(URL.format(product), headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=5, context=_CTX) as r:
        d = json.loads(r.read().decode())
    return {
        "product": product,
        "price": float(d["price"]),
        "size": float(d["size"]),
        "bid": float(d["bid"]),
        "ask": float(d["ask"]),
        "event_time": datetime.now(timezone.utc).isoformat(),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--project", required=True)
    ap.add_argument("--topic", default="market-trades")
    ap.add_argument("--seconds", type=int, default=90)
    args = ap.parse_args()

    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(args.project, args.topic)

    end = time.time() + args.seconds
    sent = 0
    while time.time() < end:
        for p in PRODUCTS:
            try:
                rec = fetch(p)
                publisher.publish(topic_path, json.dumps(rec).encode("utf-8"))
                sent += 1
            except Exception as e:
                print("skip", p, e)
        time.sleep(1)
    print(f"Published {sent} live market ticks to {topic_path}")


if __name__ == "__main__":
    main()
