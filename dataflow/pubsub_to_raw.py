import json

import apache_beam as beam

from apache_beam.options.pipeline_options import (
    PipelineOptions,
    StandardOptions
)

# --------------------------------------------------
# CONFIG
# --------------------------------------------------

PROJECT_ID = "active-area-495811-b9"

SUBSCRIPTION = (
    "projects/active-area-495811-b9/"
    "subscriptions/telecom-cdr-sub"
)

OUTPUT_PATH = (
    "gs://telecom-platform-data-joel/"
    "raw/cdr/output"
)

# --------------------------------------------------
# TRANSFORM
# --------------------------------------------------

class DecodeMessage(beam.DoFn):

    def process(self, element):

        yield json.loads(
            element.decode("utf-8")
        )

# --------------------------------------------------
# PIPELINE OPTIONS
# --------------------------------------------------

options = PipelineOptions(

    runner="DataflowRunner",

    streaming=True,

    project=PROJECT_ID,

    region="us-central1",

    worker_zone="us-central1-a",

    temp_location=(
        "gs://telecom-platform-data-joel/temp"
    ),

    staging_location=(
        "gs://telecom-platform-data-joel/staging"
    ),

    job_name="telecom-raw-streaming"
)

options.view_as(
    StandardOptions
).streaming = True

# --------------------------------------------------
# BUILD PIPELINE
# --------------------------------------------------

with beam.Pipeline(options=options) as pipeline:

    (
        pipeline

        | "ReadFromPubSub" >> beam.io.ReadFromPubSub(
            subscription=SUBSCRIPTION
        )

        | "DecodeJSON" >> beam.ParDo(
            DecodeMessage()
        )

        | "ConvertToString" >> beam.Map(
            lambda x: json.dumps(x)
        )

	| "WriteToGCS" >> beam.io.WriteToText(
 	    OUTPUT_PATH,
    	    file_name_suffix=".json",
            shard_name_template="-SSSSS-of-NNNNN",
            triggering_frequency=60
        )
    )
