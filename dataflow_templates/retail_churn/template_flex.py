# template_flex.py (Corrected)

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions

# Removed sys.path.append and using direct imports
import ingest
import validate
import transform
import write

class CustomOptions(PipelineOptions):
    @classmethod
    def _add_argparse_args(cls, parser):
        # Corrected parameter names to match metadata.json
        parser.add_value_provider_argument('--input_file', type=str)
        parser.add_value_provider_argument('--schema_file', type=str)
        parser.add_value_provider_argument('--output_table', type=str)

def run():
    pipeline_options = PipelineOptions()
    custom_options = pipeline_options.view_as(CustomOptions)

    with beam.Pipeline(options=pipeline_options) as p:
        # Pass the correct parameters to the modules
        raw_data = ingest.read_input(p, custom_options.input_file)
        
        validated = raw_data | "Validate" >> beam.Map(
            validate.validate_record, schema_path=custom_options.schema_file
        )

        # Filter out invalid records (which validate_record will return as None)
        valid_records = validated | "FilterInvalid" >> beam.Filter(lambda x: x is not None)

        transformed = valid_records | "Transform" >> beam.Map(transform.transform_record)
        
        write.write_output(transformed, custom_options.output_table)

if __name__ == '__main__':
    run()