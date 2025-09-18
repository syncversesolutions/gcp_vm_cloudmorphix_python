# write.py (ValueProvider-safe)
import apache_beam as beam
from apache_beam.io.filesystems import FileSystems
import json

def _resolve_value(vp):
    """
    Resolve a ValueProvider-like object to its concrete value, if possible.
    If vp has .get() use it; otherwise return vp unchanged.
    """
    try:
        if hasattr(vp, 'get'):
            return vp.get()
    except Exception:
        # If .get() raises because it's not available at construction,
        # fall back to returning the object itself (caller must handle).
        return vp
    return vp

def _load_schema_from_json_path(path):
    try:
        with FileSystems.open(path) as f:
            schema_json = json.load(f)
        parts = []
        for fld in schema_json:
            t = fld.get('type', 'STRING')
            if t == 'INT64':
                t = 'INTEGER'
            parts.append(f"{fld['name']}:{t}")
        return ','.join(parts)
    except Exception:
        return None

def write_output(data, output_table, table_schema=None, method="STREAMING_INSERTS"):
    """
    Write PCollection[dict] to BigQuery.
    output_table, table_schema, method may be ValueProviders.
    This function resolves them before calling WriteToBigQuery.
    """
    resolved_table = _resolve_value(output_table)

    # Resolve schema
    resolved_schema = None
    if table_schema is not None:
        ts = _resolve_value(table_schema)
        if isinstance(ts, str) and ts.lower().endswith('.json'):
            resolved_schema = _load_schema_from_json_path(ts)
        else:
            resolved_schema = ts

    # Resolve method
    resolved_method = _resolve_value(method)
    # If resolved_method is still a ValueProvider-like (unlikely), try .get() again
    if hasattr(resolved_method, 'get'):
        try:
            resolved_method = resolved_method.get()
        except Exception:
            resolved_method = None

    write_kwargs = dict(
        table=resolved_table,
        write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
        create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED
    )

    if resolved_schema:
        write_kwargs['schema'] = resolved_schema

    # Only pass method if it's a valid string value
    if isinstance(resolved_method, str) and resolved_method:
        # Validate allowed values for safety
        if resolved_method not in ("STREAMING_INSERTS", "FILE_LOADS"):
            raise ValueError(f"Unsupported BigQuery write method: {resolved_method}")
        write_kwargs['method'] = resolved_method

    return data | "Write to BigQuery" >> beam.io.WriteToBigQuery(**write_kwargs)
