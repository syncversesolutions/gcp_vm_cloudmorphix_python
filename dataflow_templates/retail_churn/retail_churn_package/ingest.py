import apache_beam as beam

def read_input(pipeline, input_path):
    # if input_path is a ValueProvider, try to use it directly
    # ReadFromText accepts a value provider/file pattern; keep safe fallback
    return pipeline | "Read CSV" >> beam.io.ReadFromText(input_path, skip_header_lines=1)
