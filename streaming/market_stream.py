"""Streaming pipeline: live market trades (Pub/Sub) -> Dataflow -> BigQuery.

Reads the live Coinbase ticks, windows them into 30-second buckets, and computes
per-product trade count + average price, writing the metrics to BigQuery.
Demonstrates real-time ingestion from a real external API on managed Dataflow.

Usage:
  python market_stream.py --runner DataflowRunner --project PROJECT --region us-central1 \
    --temp_location gs://BUCKET/tmp --staging_location gs://BUCKET/staging \
    --subscription projects/PROJECT/subscriptions/market-trades-sub \
    --output_table PROJECT:aml_platform.market_metrics
"""
import argparse
import json
import logging

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.transforms.window import FixedWindows


def parse(msg_bytes):
    try:
        d = json.loads(msg_bytes.decode("utf-8"))
        yield (d["product"], d["price"])
    except Exception:
        return


class CountAvg(beam.CombineFn):
    def create_accumulator(self):
        return (0, 0.0)

    def add_input(self, acc, price):
        c, s = acc
        return (c + 1, s + price)

    def merge_accumulators(self, accs):
        return (sum(a[0] for a in accs), sum(a[1] for a in accs))

    def extract_output(self, acc):
        c, s = acc
        return (c, round(s / c, 2) if c else 0.0)


class ToRow(beam.DoFn):
    def process(self, element, window=beam.DoFn.WindowParam):
        product, (count, avg_price) = element
        yield {
            "window_start": window.start.to_utc_datetime().isoformat(),
            "product": product,
            "trade_count": count,
            "avg_price": avg_price,
        }


def run():
    ap = argparse.ArgumentParser()
    ap.add_argument("--subscription", required=True)
    ap.add_argument("--output_table", required=True)
    args, beam_args = ap.parse_known_args()

    options = PipelineOptions(beam_args, save_main_session=True)
    options.view_as(StandardOptions).streaming = True
    schema = "window_start:TIMESTAMP,product:STRING,trade_count:INTEGER,avg_price:FLOAT"

    with beam.Pipeline(options=options) as p:
        (
            p
            | "ReadPubSub" >> beam.io.ReadFromPubSub(subscription=args.subscription)
            | "Parse" >> beam.FlatMap(parse)
            | "Window30s" >> beam.WindowInto(FixedWindows(30))
            | "CountAvgPerProduct" >> beam.CombinePerKey(CountAvg())
            | "ToRow" >> beam.ParDo(ToRow())
            | "WriteBQ" >> beam.io.WriteToBigQuery(
                args.output_table, schema=schema,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
            )
        )


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.WARN)
    run()
