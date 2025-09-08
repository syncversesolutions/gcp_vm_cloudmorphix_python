# write.py (Corrected)

import apache_beam as beam

def write_output(data, output_table):
    # Write the dictionary PCollection directly to BigQuery
    return data | "Write to BigQuery" >> beam.io.WriteToBigQuery(
        output_table,
        write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
        create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED
    )