# validate.py (Final Corrected Version)

import json
import csv
from io import StringIO
from apache_beam.io.filesystems import FileSystems

def validate_record(row, schema_path):
    """
    Validates and strictly type-casts a CSV row based on a JSON schema.
    If any row fails validation or type casting, it returns None.
    """
    schema_path_str = schema_path.get() if hasattr(schema_path, 'get') else schema_path

    try:
        with FileSystems.open(schema_path_str) as f:
            schema = json.load(f)

        values = next(csv.reader(StringIO(row)))

        if len(values) != len(schema):
            return None

        record = {}
        for i, field_schema in enumerate(schema):
            name = field_schema['name']
            value_str = values[i]
            field_type = field_schema['type']

            # This block performs all necessary type conversions
            if field_type == 'STRING':
                record[name] = value_str
            elif field_type == 'INTEGER':
                record[name] = int(value_str)
            elif field_type == 'FLOAT':
                record[name] = float(value_str)
            elif field_type == 'BOOLEAN':
                # This line correctly converts '1' or '0' into True or False
                record[name] = bool(int(value_str))
            else:
                record[name] = value_str

        return record

    except (ValueError, TypeError, IndexError):
        # If any error occurs during conversion, discard the row
        return None