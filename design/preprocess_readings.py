import argparse
import json
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions


def parse_json(b: bytes) -> dict:
    return json.loads(b.decode("utf-8"))


def is_valid_record(r: dict) -> bool:
    # Filter out records with missing measurements (None)
    return (
        r.get("temperature") is not None
        and r.get("pressure") is not None
        and r.get("humidity") is not None
    )


def convert_units(r: dict) -> dict:
    # Convert pressure kPa -> psi, temperature C -> F
    r["pressure"] = r["pressure"] / 6.895
    r["temperature"] = r["temperature"] * 1.8 + 32
    return r


def to_json_bytes(r: dict) -> bytes:
    return json.dumps(r).encode("utf-8")


def run(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True, help="Input Pub/Sub topic")
    parser.add_argument("--output", required=True, help="Output Pub/Sub topic")

    known_args, pipeline_args = parser.parse_known_args(argv)

    pipeline_options = PipelineOptions(pipeline_args)
    pipeline_options.view_as(StandardOptions).streaming = True

    with beam.Pipeline(options=pipeline_options) as p:
        (
            p
            | "Read from PubSub" >> beam.io.ReadFromPubSub(topic=known_args.input)
            | "Parse JSON" >> beam.Map(parse_json)
            | "Filter" >> beam.Filter(is_valid_record)
            | "Convert" >> beam.Map(convert_units)
            | "To JSON bytes" >> beam.Map(to_json_bytes)
            | "Write to PubSub" >> beam.io.WriteToPubSub(topic=known_args.output)
        )


if __name__ == "__main__":
    run()
