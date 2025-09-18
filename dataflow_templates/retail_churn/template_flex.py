# template_flex.py
"""
Entrypoint for the Retail Churn Dataflow Flex Template.

Expects the package `retail_churn_package` to be installed in the container
(e.g. via setup.py + pip install ${WORKDIR} in the Dockerfile).
"""

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions

# Import from installed package (we install this package in the container)
from retail_churn_package import ingest, validate, transform, write

class CustomOptions(PipelineOptions):
    @classmethod
    def _add_argparse_args(cls, parser):
        # standard runtime parameters (value providers)
        parser.add_value_provider_argument('--input_file', type=str)
        parser.add_value_provider_argument('--schema_file', type=str)
        parser.add_value_provider_argument('--output_table', type=str)
        # BigQuery write method: STREAMING_INSERTS (default) or FILE_LOADS
        parser.add_value_provider_argument('--bq_method', type=str, default='STREAMING_INSERTS')
        # optional override for temp location (if you want to expose it)
        parser.add_value_provider_argument('--custom_gcs_temp_location', type=str)

def run():
    pipeline_options = PipelineOptions()
    custom_options = pipeline_options.view_as(CustomOptions)

    with beam.Pipeline(options=pipeline_options) as p:
        # Read CSV lines -> ingest.read_input should handle ValueProvider for path
        raw = ingest.read_input(p, custom_options.input_file)

        # validate -> returns dict or None
        validated = raw | "Validate" >> beam.Map(
            validate.validate_record, schema_path=custom_options.schema_file
        )

        # filter out invalid rows
        valid = validated | "FilterInvalid" >> beam.Filter(lambda rec: rec is not None)

        # transform records (e.g. date reformatting)
        transformed = valid | "Transform" >> beam.Map(transform.transform_record)

        # write to BigQuery; write.write_output will resolve ValueProviders and handle method/schema
        write.write_output(
            transformed,
            custom_options.output_table,
            table_schema=custom_options.schema_file,
            method=custom_options.bq_method
        )

if __name__ == '__main__':
    run()
