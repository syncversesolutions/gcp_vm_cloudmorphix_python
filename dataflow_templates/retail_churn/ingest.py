import apache_beam as beam

def read_input(pipeline, input_path):
    return pipeline | "Read CSV" >> beam.io.ReadFromText(input_path, skip_header_lines=1)
