# validate.py (replace your current file with this)
import json
import csv
import logging
from io import StringIO
from datetime import datetime
from apache_beam.io.filesystems import FileSystems

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# helper to parse/normalize dates into YYYY-MM-DD or None
def _parse_date(value_str):
    if value_str is None:
        return None
    s = value_str.strip()
    if s == '' or s.lower() in ('null', 'none', 'nan'):
        return None

    # try multiple common incoming formats
    candidates = ['%Y-%m-%d', '%d-%m-%Y', '%d/%m/%Y', '%m/%d/%Y']
    for fmt in candidates:
        try:
            d = datetime.strptime(s, fmt).date()
            return d.strftime('%Y-%m-%d')
        except ValueError:
            continue
    # if nothing matches, return None (could also log)
    logger.debug(f"Unable to parse date '{value_str}'")
    return None

def validate_record(row, schema_path):
    """
    Validates and strictly type-casts a CSV row based on a JSON schema.
    Returns dict record or None if row is invalid.
    """
    schema_path_str = schema_path.get() if hasattr(schema_path, 'get') else schema_path

    try:
        with FileSystems.open(schema_path_str) as f:
            schema = json.load(f)

        values = next(csv.reader(StringIO(row)))
        if len(values) != len(schema):
            logger.warning(f"Column count mismatch: expected {len(schema)}, got {len(values)} | row: {row}")
            return None

        record = {}
        for i, field_schema in enumerate(schema):
            name = field_schema['name']
            value_str = values[i].strip() if values[i] is not None else ''
            field_type = field_schema.get('type', 'STRING').upper()

            # treat empty strings as None for non-string types
            if value_str == '' and field_type not in ('STRING',):
                record[name] = None
                continue

            try:
                if field_type in ('STRING', 'STRING_TYPE', 'STRING(1024)'):
                    record[name] = value_str
                elif field_type in ('INTEGER', 'INT', 'INT64'):
                    # empty strings already handled; convert safely
                    record[name] = int(value_str)
                elif field_type in ('FLOAT', 'FLOAT64', 'NUMERIC', 'DECIMAL'):
                    record[name] = float(value_str)
                elif field_type in ('BOOLEAN', 'BOOL'):
                    vs = value_str.lower()
                    if vs in ('1', 'true', 't', 'yes', 'y'):
                        record[name] = True
                    elif vs in ('0', 'false', 'f', 'no', 'n'):
                        record[name] = False
                    else:
                        # fall back to numeric cast if possible
                        try:
                            record[name] = bool(int(value_str))
                        except Exception:
                            record[name] = None
                elif field_type == 'DATE':
                    # parse many formats, empty -> None
                    parsed = _parse_date(value_str)
                    record[name] = parsed
                else:
                    # default fallback
                    record[name] = value_str
            except (ValueError, TypeError) as e:
                logger.warning(f"Type conversion failed for field '{name}': {e} | value: '{value_str}' | row: {row}")
                return None

        return record

    except StopIteration:
        logger.warning(f"Empty CSV row encountered: {row}")
        return None
    except Exception as e:
        logger.exception(f"Unexpected error validating row: {e} | row: {row}")
        return None
